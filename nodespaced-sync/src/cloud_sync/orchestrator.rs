//! Orchestrator loop: builds the [`SupabaseSyncService`] on the current JWT, runs
//! it until it exits `Degraded`, and drives the background reconnect catch-up,
//! post-import push-unsynced sweep, and in-session token refresh alongside it.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use anyhow::anyhow;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use futures::StreamExt;
use nodespace_core::{DomainEvent, EventEnvelope, NodeService};
use nodespace_sync::chat_policy::{ChatGate, Judgement, Subject};
use nodespace_sync::conflict::{
    CloudTimeCache, ConflictResolver, NodeVersionInfo, ResolutionOutcome,
};
use nodespace_sync::conflict_handling::{ConflictHandling, LocalAction, Resolution};
use nodespace_sync::conflict_journal::{ConflictCause, ConflictJournal, SupersededEdit};
use nodespace_sync::echo::{cloud_version_for_echo, replicated_apply_service, EchoGuard};
use nodespace_sync::merge::ContentMerge;
use nodespace_sync::migration::push::{
    is_migratable_id, node_row, push_children_edges_limited, push_children_edges_skipping,
    push_node, NodePushOutcome,
};
use nodespace_sync::pull::membership::TerminalState;
use nodespace_sync::pull::realtime::RealtimeConfig;
use nodespace_sync::push::postgrest::{
    CheckViolation, FkViolation, ParentNotInCloud, PostgrestConfig, PostgrestWriter, WriteOutcome,
};
use nodespace_sync::push::supabase::{
    deliver_typed_edge, deliver_typed_removal, settle_structure_outcome, LocalParent, PushNode,
    StructureInput, StructureOutcome, TypedDelivery,
};
use nodespace_sync::push::PUSH_CONCURRENCY;
use nodespace_sync::state::{SignInNext, SyncStateManager, TypedEdgeState};
use nodespace_sync::{SupabaseSyncConfig, SupabaseSyncService, SyncStatus};
use tokio::sync::{broadcast, watch, Mutex, Notify};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::auth::{AuthState, RefreshOutcome, TokenEntry};
use crate::pb::sync_status_event::Reason as PbReason;
use crate::pb::sync_status_event::State as PbState;
use crate::pb::SyncStatusEvent;

#[cfg(test)]
use super::apply::with_task_journal;
use super::apply::{
    record_superseded_edit, set_process_journal, set_process_sync_state, superseded_local_edit,
    DaemonApply, EdgeCache, LiveEdges,
};
use super::bulk_catch_up::{BurstWatch, CountingApply, BURST_CHECK_EVERY, MAX_BULK_FOLLOW_UPS};
use super::catch_up_backoff::{random_jitter, CatchUpBackoff};
use super::conflicts::DaemonLocalResolver;
use super::grpc::sync_status_to_pb;
use super::identity::jwt_email;
use super::reconnect::run_catch_up_cycle;
use super::retained_text::RetainedTextReader;
use super::status::{
    evaluate_gate, park_until_recheck, poll_interval, Gate, StatusWatch, REMOVED_MESSAGE,
    SUSPENDED_MESSAGE,
};
use super::{OrchestratorHandles, SyncConfig, SYNC_TABLES};

/// Nodes/parents processed per concurrent page. Bounds the in-flight future set and
/// gives a cancellation checkpoint between pages on a large sweep.
const PUSH_PAGE_SIZE: usize = 500;

/// Failed attempts after which a parent's edge push stops being retried by the sweep. A
/// later sweep that finds the parent changed, or a change to its edges, queues it again.
const EDGE_RETRY_MAX_ATTEMPTS: u32 = 10;

/// Counts one more failed attempt for `parent`. Returns whether it is still to be retried;
/// at [`EDGE_RETRY_MAX_ATTEMPTS`] the entry is removed instead.
fn note_edge_retry_failure(retrying: &mut HashMap<String, u32>, parent: &str) -> bool {
    let attempts = retrying.entry(parent.to_string()).or_insert(0);
    *attempts += 1;
    if *attempts >= EDGE_RETRY_MAX_ATTEMPTS {
        retrying.remove(parent);
        return false;
    }
    true
}

/// After the last local node-create event, wait this long with no further events
/// before sweeping. A bulk import emits a burst of root NodeCreated events;
/// debouncing coalesces them into a single sweep once the import settles, instead
/// of one sweep per event.
const UNSYNCED_SWEEP_DEBOUNCE: Duration = Duration::from_secs(3);

/// Backoff before a failed realtime-gap catch-up re-arms itself. A failure is not a
/// correctness problem — the node cursor stays held, so the missed window is still
/// reachable — but on a connection that then stays up there would be no further
/// resubscription to retrigger it, so it would sit unreplayed. Long enough that a
/// cloud outage isn't hammered, short enough that the gap doesn't linger.
const GAP_CATCH_UP_RETRY: Duration = Duration::from_secs(30);

/// Ceiling the gap catch-up backoff grows to. A cycle can fail for a reason retrying
/// never fixes — a row the local store rejects halts the replay every time — and each
/// attempt re-fetches the whole window from the held cursor up to the current cloud
/// max, a window that only grows. Doubling up to this cap keeps a transient failure
/// converging in seconds while a permanently poisoned row settles into a cheap
/// heartbeat instead of an unbounded download loop.
const GAP_CATCH_UP_RETRY_CAP: Duration = Duration::from_secs(15 * 60);

/// Floor on the spacing between two realtime-gap catch-up cycles.
///
/// The signal that drives them keeps a single permit, so one raised WHILE a cycle is
/// running is consumed the instant it finishes — and every failed live apply raises
/// one. A steady trickle of failures would otherwise drive back-to-back cycles, each
/// a replay plus a relationship sweep plus a membership RPC, with nothing between
/// them. Short enough that a genuine resubscription is still replayed promptly.
const GAP_CATCH_UP_MIN_SPACING: Duration = Duration::from_secs(5);

/// Ceiling the bulk-change catch-up backoff grows to. The wait starts at one look
/// ([`BURST_CHECK_EVERY`], as a failed cycle was always retried at the next look) and
/// doubles per consecutive failure; a completed cycle puts it back.
const BULK_CATCH_UP_RETRY_CAP: Duration = Duration::from_secs(5 * 60);

/// Publish `event` as this session's status, unless the session was cancelled.
///
/// A status that a cancelled session writes late would overwrite the one that ended it:
/// `SYNCING "catching up with cloud"` landing after a sign-out's `AUTH_REQUIRED` left a
/// signed-out device showing a syncing workspace (#726), and the same late write after a
/// database switch would clobber the new session's pill. The check runs under the watch
/// channel's own lock, and whoever cancels a session sends its own final status after
/// cancelling, so a late write either lands before that status (and is replaced) or sees the
/// cancel and is dropped.
///
/// A live session's status is whatever was published last: the connection bridge's
/// status replaces one other code set (a second workspace's bind failure, a sign-in
/// started from the session), so the connection state is never masked.
pub(super) fn publish_session_status(
    status_tx: &watch::Sender<SyncStatusEvent>,
    cancel: &CancellationToken,
    event: SyncStatusEvent,
) {
    status_tx.send_if_modified(|current| {
        if cancel.is_cancelled() {
            return false;
        }
        *current = event;
        true
    });
}

/// Publish `email` as this session's signed-in address, unless the session was cancelled.
///
/// The rule of [`publish_session_status`], for the email the status stream stamps on every
/// event: whoever cancels a session writes the email it leaves behind after cancelling, so
/// a late write from the cancelled session (the address it connects with, landing after a
/// sign-out) either lands before that write and is replaced, or sees the cancel and is
/// dropped.
pub(super) fn publish_session_email(
    user_email_tx: &watch::Sender<String>,
    cancel: &CancellationToken,
    email: String,
) {
    user_email_tx.send_if_modified(|current| {
        if cancel.is_cancelled() {
            return false;
        }
        *current = email;
        true
    });
}

/// Publish `workspace` as this session's workspace, unless the session was cancelled (the rule of
/// [`publish_session_email`], for the workspace the status stream stamps beside the email).
pub(super) fn publish_session_workspace(
    workspace_tx: &watch::Sender<String>,
    cancel: &CancellationToken,
    workspace: String,
) {
    workspace_tx.send_if_modified(|current| {
        if cancel.is_cancelled() || *current == workspace {
            return false;
        }
        *current = workspace;
        true
    });
}

/// Spawn the Supabase orchestrator loop.
///
/// Each iteration: read the current JWT from [`crate::auth::TokenStore`]
/// (proactively refreshing if a Worker is configured), build a
/// [`SupabaseSyncService`] on it, run until it exits `Degraded`, then back off and
/// loop. Each session also starts a background catch-up (cursor replay, relationship
/// reconciliation and membership reconcile) and the push sweeps; the Realtime client
/// handles socket-level reconnect. The loop never exits on its own; it stops when
/// `cancel` fires.
pub fn spawn_orchestrator(
    handles: OrchestratorHandles,
    node_service: Arc<NodeService>,
    config: SyncConfig,
    status_tx: watch::Sender<SyncStatusEvent>,
    cancel: CancellationToken,
) {
    // A database the daemon closes when idle and reopens on a new `NodeService` would leave
    // a session listening to the old service's events; with a source to ask, the session is
    // supervised and restarted on the service the database is on now.
    let Some(source) = handles.service_source.clone() else {
        spawn_session(handles, node_service, config, status_tx, cancel);
        return;
    };
    let gate = handles.update_gate.clone();
    gate.spawn(super::reattach::supervise(
        source,
        node_service,
        cancel,
        super::reattach::RESOLVE_INTERVAL,
        move |ns, session| {
            spawn_session(
                handles.clone(),
                ns,
                config.clone(),
                status_tx.clone(),
                session,
            )
        },
    ));
}

/// One session on one `NodeService`: runs until `cancel` fires.
fn spawn_session(
    handles: OrchestratorHandles,
    node_service: Arc<NodeService>,
    config: SyncConfig,
    status_tx: watch::Sender<SyncStatusEvent>,
    cancel: CancellationToken,
) {
    // Single-active sync (ADR-053): callers spawn through
    // `CloudSyncSvc::session_registrar().begin(...)`, which cancels the previous
    // session's child token before minting this one — so at most one orchestrator
    // loop runs and it always tracks the active database. The loop below still
    // never exits on its own (on sign-out it parks on `token_store.wait_for_change`);
    // it stops when its child `cancel` fires (a switch, sign-out, or daemon
    // shutdown).

    // The apply-side NodeService: tagged with the Sync client id so the L1 echo gate
    // keeps the resulting domain event from being re-pushed, and carrying the
    // replicated-apply write context so pulled data fires no playbook and runs no
    // invariant rule (it was validated where it was written).
    let sync_service_local: Arc<NodeService> = Arc::new(replicated_apply_service(&node_service));

    // Exclude the sync service's own writes from the push channel the push
    // consumer subscribes to. A cold pull re-applies the whole graph through
    // `sync_service_local`, tagging every event with this origin; without the
    // exclusion that burst fills the push consumer's bounded buffer and evicts
    // concurrent local writes (`Lagged`). The excluded-origin config is a shared
    // `Arc<RwLock<_>>` behind every clone of the service, so setting it through
    // this clone takes effect for the channel `node_service.subscribe_to_events_excluding_origin()`
    // reads from below.
    {
        let mut origin_config = (*node_service).clone();
        origin_config.set_excluded_event_origin(nodespace_sync::echo::SYNC_SERVICE_CLIENT_ID);
    }

    let echo = Arc::new(EchoGuard::new());
    // Lives for the whole orchestrator lifetime (not per-reconnect-iteration), so a
    // reconnect doesn't drop previously-observed commit timestamps right when the
    // conflict path needs them most.
    let cloud_time = Arc::new(CloudTimeCache::new());

    let gate = handles.update_gate.clone();
    gate.spawn(run_orchestrator_loop(OrchestratorContext {
        handles,
        node_service,
        sync_service_local,
        echo,
        cloud_time,
        config,
        status_tx,
        cancel,
    }));
}

/// Tie the sync state to the database it is used with, by a stamp kept on the database's
/// settings node and renewed at every session start. A database that carries another
/// stamp, or none, than the one the state wrote last is not the database the state
/// describes (restored from a backup, rebuilt, overwritten in place: none of which a
/// changed file shows), and the state forgets what it recorded about the old one, so no
/// membership the database lost reads as removed here and deletes the cloud's edge.
///
/// The new stamp is recorded in the state (saved) before it is written to the database,
/// and committed after, so a crash in between leaves a database that carries either
/// stamp recognised. A database that cannot be written leaves the old stamps in place.
/// Best-effort: a failure is logged and sync goes on.
///
/// The stamp is renewed only here, so a copy of the database taken while the daemon ran
/// carries the stamp the state still holds. The write generation catches that copy: it is
/// bumped here and then at [`WRITE_GENERATION_INTERVAL`] while writes happen
/// ([`run_write_generation`]), and a copy carries an older one than the state recorded.
/// A copy taken within one interval of the last bump is still not seen.
async fn tie_state_to_database(
    node_service: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    journal: &ConflictJournal,
) {
    let in_database = match crate::sync_settings::get_db_stamp(node_service).await {
        Ok(stamp) => stamp,
        Err(e) => {
            warn!(error = %e, "sync state: could not read the database stamp — not checked this session");
            return;
        }
    };
    let generation_in_database = match crate::sync_settings::get_db_generation(node_service).await {
        Ok(generation) => generation,
        Err(e) => {
            warn!(error = %e, "sync state: could not read the database write generation — not checked this session");
            return;
        }
    };
    let fresh = uuid::Uuid::new_v4().to_string();
    {
        let mut st = sync_state.lock().await;
        let forgot = st.begin_db_stamp(in_database.as_deref(), &fresh);
        let older = st.check_db_generation(generation_in_database);
        if older {
            warn!(
                "sync state: the database is an earlier copy of the one this state recorded (same stamp, \
                 older write generation) — cursors, the membership base and the owed removals and deletes \
                 forgotten, so no note the copy lacks reads as deleted here"
            );
        }
        if forgot {
            warn!(
                "sync state: the database is not the one this state recorded (restored from a backup, \
                 rebuilt or overwritten) — cursors, the membership base and the owed removals and deletes \
                 forgotten, so the reconnect sweep re-pulls from the start and reads no lost membership \
                 as a removal"
            );
        }
        if let Err(e) = st.save() {
            warn!(error = %e, "sync state: could not save the database stamp check — not renewed this session");
            return;
        }
        // The held removals went with the old database's history (a removal held for it
        // would delete a note the restored one holds again), so nothing waits on the
        // protection of their journaled text any more. After the save: a state that
        // could not be saved still lists them, and their protection must stay. This
        // includes the removals a changed database file dropped when the state was loaded.
        st.release_dropped_held_removals(journal);
    }
    if let Err(e) = crate::sync_settings::set_db_stamp(node_service, &fresh).await {
        error!(error = %e, "sync state: could not write the database stamp — the old one stands, and restore detection for this database is not working");
        return;
    }
    {
        let mut st = sync_state.lock().await;
        st.commit_db_stamp();
        if let Err(e) = st.save() {
            warn!(error = %e, "sync state: could not save the renewed database stamp");
        }
    }
    bump_write_generation(node_service, sync_state).await;
}

/// How often the write generation is bumped while writes happen: the longest a copy of
/// the database can be taken without carrying an older generation than the state
/// recorded after it. A constant, not a setting.
const WRITE_GENERATION_INTERVAL: Duration = Duration::from_secs(10 * 60);

/// Advance the write generation by one: written into the database first, then recorded in
/// the state (saved), so the database never carries a lower generation than the state.
/// The next value is one above the larger of the state's and the database's (a state left
/// behind by an early return in [`tie_state_to_database`] must not take the database's
/// generation down), saturating so a tampered `u64::MAX` cannot overflow.
/// Best-effort: a failed read or write leaves both where they were and returns `false`.
async fn bump_write_generation(
    node_service: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
) -> bool {
    let in_database = match crate::sync_settings::get_db_generation(node_service).await {
        Ok(generation) => generation,
        Err(e) => {
            warn!(error = %e, "sync state: could not read the database write generation — not bumped");
            return false;
        }
    };
    let recorded = sync_state.lock().await.db_generation();
    let next = recorded
        .into_iter()
        .chain(in_database)
        .max()
        .map_or(1, |g| g.saturating_add(1));
    if let Err(e) = crate::sync_settings::set_db_generation(node_service, next).await {
        error!(error = %e, "sync state: could not write the database write generation — the old one stands, and restore detection for this database is not working");
        return false;
    }
    let mut st = sync_state.lock().await;
    st.record_db_generation(next);
    if let Err(e) = st.save() {
        warn!(error = %e, "sync state: could not save the database write generation");
    }
    true
}

/// The longest the final bump on `cancel` may take: shutdown must not wait on the database.
const WRITE_GENERATION_FINAL_BUMP_TIMEOUT: Duration = Duration::from_secs(2);

/// Bump the write generation every `interval` in which the database was written (by a
/// local edit or a pulled change; the settings node's own writes, the bump included, do
/// not count), so an idle daemon writes nothing. Runs until `cancel`, which first gets one
/// bounded best-effort bump when writes are still unrecorded, so a copy taken after the
/// daemon stops (a restore) is older than the state.
async fn run_write_generation(
    node_service: Arc<NodeService>,
    sync_state: Arc<Mutex<SyncStateManager>>,
    mut events: broadcast::Receiver<EventEnvelope>,
    interval: Duration,
    cancel: CancellationToken,
) {
    let mut written = false;
    let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = cancel.cancelled() => {
                if written {
                    let _ = tokio::time::timeout(
                        WRITE_GENERATION_FINAL_BUMP_TIMEOUT,
                        bump_write_generation(&node_service, &sync_state),
                    )
                    .await;
                }
                return;
            }
            _ = tick.tick() => {
                // A failed bump keeps the flag: the next tick retries.
                if written && bump_write_generation(&node_service, &sync_state).await {
                    written = false;
                }
            }
            event = events.recv() => match event {
                Ok(env) => {
                    written |= !nodespace_sync::push::supabase::touches_device_local_state(&env.event);
                }
                // Events missed are writes missed: count them as one.
                Err(broadcast::error::RecvError::Lagged(_)) => written = true,
                Err(broadcast::error::RecvError::Closed) => return,
            }
        }
    }
}

struct OrchestratorContext {
    handles: OrchestratorHandles,
    node_service: Arc<NodeService>,
    sync_service_local: Arc<NodeService>,
    echo: Arc<EchoGuard>,
    cloud_time: Arc<CloudTimeCache>,
    config: SyncConfig,
    status_tx: watch::Sender<SyncStatusEvent>,
    cancel: CancellationToken,
}

async fn run_orchestrator_loop(ctx: OrchestratorContext) {
    let OrchestratorContext {
        handles,
        node_service,
        sync_service_local,
        echo,
        cloud_time,
        config,
        status_tx,
        cancel,
    } = ctx;

    // Local conflict journal for this user, under the same injected state root the
    // sync-state paths resolve under (never `$HOME` directly). Notices go out on the
    // daemon-lifetime channel the `WatchConflicts` stream reads. Installed as the
    // process journal too, for the free-function pull-apply path.
    let journal = Arc::new(ConflictJournal::for_user(
        &handles.state_root,
        &config.user_id,
        handles.conflict_tx.clone(),
    ));
    set_process_journal(journal.clone());
    set_process_sync_state(handles.sync_state.clone());
    let conflicts = ConflictHandling::new(
        journal.clone(),
        Arc::new(DaemonLocalResolver {
            ns: sync_service_local.clone(),
            sync_state: handles.sync_state.clone(),
            token_store: handles.token_store.clone(),
            config: config.clone(),
        }),
    );

    // Before anything reads the sync state's record of what the database holds: is this
    // the database the state describes?
    tie_state_to_database(&node_service, &handles.sync_state, &journal).await;
    tokio::spawn(run_write_generation(
        node_service.clone(),
        handles.sync_state.clone(),
        node_service.subscribe_to_events(),
        WRITE_GENERATION_INTERVAL,
        cancel.clone(),
    ));

    // Sign-out signal (S6): the connected phase selects on this to tear the
    // live connection down when the user signs out.
    let mut signout_rx = handles.signout_rx.clone();

    const BACKOFF_BASE: Duration = Duration::from_secs(2);
    const BACKOFF_CAP: Duration = Duration::from_secs(60);
    const HEALTHY_UPTIME: Duration = Duration::from_secs(30);
    let mut backoff = BACKOFF_BASE;
    // Set while the loop waits in Step 1 for a sign-in, once the wait has been reported:
    // by Step 1 itself, or as an expired session by `end_rejected_session`.
    let mut awaiting_sign_in = false;

    // Permanently-rejected push ids, shared across every reconnect's sweep so a
    // node the cloud will always reject isn't re-pushed each iteration (see
    // PushSweepContext::poisoned). Created once for the whole session.
    let poisoned_pushes: Arc<Mutex<HashMap<String, u64>>> = Arc::new(Mutex::new(HashMap::new()));
    // When the removal reconcile may read the workspace again after failing, and the refused
    // links last found still held: shared across every reconnect's sweep like the above, so a
    // reconnect does not read the workspace again at once (see PushSweepContext).
    let reconcile_backoff: Arc<Mutex<ReconcileBackoff>> = Arc::default();
    let refused_links_checked: Arc<Mutex<Option<RefusedLinkCheck>>> = Arc::default();

    // What the workspace accepts on the wire, shared by every writer of the session.
    // Closed until a probe says otherwise, and probed again on every connect.
    let typed_wire = nodespace_sync::typed_wire::TypedWire::default();

    loop {
        if cancel.is_cancelled() {
            info!("orchestrator loop: cancelled");
            return;
        }

        // --- Step 1 — token or wait ---
        if handles.current_token().await.is_none() {
            // Signed out: nothing read under the old session stands.
            super::chat_sync::begin_session(&handles.sync_state).await;
            if !awaiting_sign_in {
                super::note_sign_in_expiry_ended(&handles.sync_state, super::ExpiryEnd::SignedOut)
                    .await;
            }
            let _ = handles.auth_state_tx.send(AuthState::ReauthRequired {
                reason: crate::auth::ReauthReason::NeverAuthenticated,
            });
            // The wait is reported once, when it begins. A wake finds nothing new, and
            // reporting again would replace what was sent while the loop waits: the
            // "sign in again" of a session that ended expired (reported by
            // `end_rejected_session`), or a sign-in that failed or was refused.
            if !awaiting_sign_in {
                awaiting_sign_in = true;
                // Nobody is signed in any more. The store can be emptied without the
                // session ending here (a refresh rejected outside this loop), and the
                // status stream would stamp the old address on every later event.
                publish_session_email(&handles.user_email_tx, &cancel, String::new());
                publish_session_workspace(&handles.workspace_tx, &cancel, String::new());
                publish_session_status(
                    &status_tx,
                    &cancel,
                    SyncStatusEvent {
                        state: PbState::AuthRequired as i32,
                        detail: "no token — awaiting sign-in".into(),
                        ..Default::default()
                    },
                );
            }
            tokio::select! {
                _ = cancel.cancelled() => continue,
                _ = tokio::time::sleep(backoff) => {},
                _ = handles.token_store.wait_for_change() => {},
            }
            backoff = (backoff * 2).min(BACKOFF_CAP);
            continue;
        }
        // A sign-in ended the wait: its session starts on the base backoff, not on the one
        // the wait's wakes grew.
        if std::mem::take(&mut awaiting_sign_in) {
            backoff = BACKOFF_BASE;
            super::note_sign_in_expiry_ended(&handles.sync_state, super::ExpiryEnd::SignedInAgain)
                .await;
        }

        // --- Step 1.5 — proactive refresh BEFORE using the token (Worker path only) ---
        if let Some(result) = handles.refresh_if_due(&config.user_id).await {
            match result {
                // The rotated refresh token was saved by the refresh itself.
                Ok(RefreshOutcome::Skipped) => {}
                Ok(RefreshOutcome::Refreshed) => {
                    // A refusal seen before this refresh was of the token it replaced.
                    handles.sync_state.lock().await.take_jwt_expired();
                    super::note_sign_in_expiry_ended(
                        &handles.sync_state,
                        super::ExpiryEnd::Refreshed,
                    )
                    .await;
                }
                Ok(RefreshOutcome::ReauthRequired) => {
                    super::note_sign_in_needs_person(&handles.sync_state).await;
                    awaiting_sign_in =
                        end_rejected_session(&handles, &config, &status_tx, &cancel).await;
                    wait_or_cancel(&cancel, backoff).await;
                    backoff = (backoff * 2).min(BACKOFF_CAP);
                    continue;
                }
                Err(e) => {
                    // Transient or debounced: the store and the saved session are kept,
                    // as an outage says nothing about the token. A token that still
                    // authenticates carries the session until the in-session refresh
                    // renews it. One that does not (the entry a resumed session is
                    // seeded with has no access token, and is already expired) would
                    // start the live session unauthenticated and with no email to
                    // report for its whole life, so wait out the refresh gate and try
                    // again instead.
                    if handles
                        .current_token()
                        .await
                        .is_some_and(|t| !authenticates(&t, Utc::now()))
                    {
                        let retry_at = handles.refresh_lock.lock().await.retry_at();
                        let wait = in_session_error_retry_delay(retry_at, Utc::now());
                        debug!(
                            error = %e,
                            wait_secs = wait.as_secs(),
                            "proactive refresh: debounced / transient and no usable token — retrying before the session starts"
                        );
                        tokio::select! {
                            _ = cancel.cancelled() => {}
                            _ = tokio::time::sleep(wait) => {}
                            _ = handles.token_store.wait_for_change() => {}
                        }
                        continue;
                    }
                    debug!(error = %e, "proactive refresh: debounced / transient");
                }
            }
        }
        let Some(token) = handles.current_token().await else {
            continue;
        };

        // --- Step 1.7 — workspace status gate (ADR-096 §7) ---
        // Before building the live sync service, read the person's own row for the
        // bound workspace (`my_tenant_memberships`) and apply it:
        //   - `removed`: the workspace's data is wiped from this device (the
        //     synced-state map plus the never-synced nodes created in it, never the
        //     local-only AI chats), and the state is final until "Sign out and unbind".
        //   - `suspended`: nothing is pushed or pulled and nothing is deleted; the row
        //     is read again every five minutes and sync resumes when it is `active`.
        // A fetch ERROR is an OUTAGE, never a state: it connects normally, except that
        // a suspension already recorded on disk stays in force.
        let gate = evaluate_gate(
            &config,
            &token.access_token,
            &sync_service_local,
            &handles.sync_state,
            &journal,
        )
        .await;
        if gate == Gate::Removed {
            // The workspace is gone for this device: so are the people lists cached from it.
            super::discard_membership_cache_if_removed(
                &handles.state_root,
                &config.user_id,
                &handles.sync_state,
            )
            .await;
        }
        if gate != Gate::Proceed {
            let terminal = match gate {
                Gate::Removed => TerminalState::Removed,
                _ => TerminalState::Suspended,
            };
            let (state, detail, reason) = terminal_pill(terminal);
            let user_email = jwt_email(&token.access_token).unwrap_or_default();
            publish_session_email(&handles.user_email_tx, &cancel, user_email.clone());
            publish_session_workspace(&handles.workspace_tx, &cancel, config.schema.clone());
            publish_session_status(
                &status_tx,
                &cancel,
                SyncStatusEvent {
                    state: state as i32,
                    detail,
                    reason: reason as i32,
                    user_email,
                    ..Default::default()
                },
            );
            warn!(
                ?terminal,
                schema = %config.schema,
                "sync stopped by the workspace status — parking the session"
            );
            // A removal is final until the unbind, so it waits for a new sign-in or
            // cancellation only; a suspension also polls.
            park_until_recheck(
                &cancel,
                handles.token_store.wait_for_change(),
                poll_interval(gate),
            )
            .await;
            continue;
        }

        // The person a sign-out cleared comes back for the account the database is bound
        // for, now that the token names it: a resumed session's token names none until its
        // first refresh, so the switch alone is not enough.
        super::restore_signed_in_person(
            &handles.sync_state,
            &handles.token_store,
            &token.access_token,
        )
        .await;

        // --- Step 1.8 — retire the member's seeded person (same email = same person) ---
        // Before the workspace person is pulled, so the pull creates no duplicate-email
        // collision. The session only starts once the person has confirmed the first
        // sync, so nothing here runs ahead of consent.
        super::seed_adoption::adopt_local_seed_best_effort(
            &sync_service_local,
            &handles.sync_state,
            jwt_email(&token.access_token).as_deref(),
            super::seed_adoption::Phase::SessionStart,
        )
        .await;

        // --- Step 1.9 — a database from the subtype version, then the workspace's type
        //     family ---
        // A device that ran the version with the `sync-person` and `sync-collection`
        // subtypes is moved to core's types before any push of the session (sync#992).
        // Nothing is retyped otherwise: a person and a collection keep their core types.
        if let Err(e) =
            crate::sync_types::prepare_database(&sync_service_local, &handles.sync_state).await
        {
            // Not a warning to carry on past: without the declarations core refuses every
            // pulled row that carries Sync's state, so the session does not start. The pill
            // says why, and the session waits for a new sign-in or the next recheck.
            error!(error = %e, schema = %config.schema, "the database is not ready for Sync: parking the session");
            let user_email = jwt_email(&token.access_token).unwrap_or_default();
            publish_session_status(
                &status_tx,
                &cancel,
                SyncStatusEvent {
                    state: PbState::Error as i32,
                    detail: format!("Sync cannot use this database: {e}"),
                    user_email,
                    ..Default::default()
                },
            );
            park_until_recheck(
                &cancel,
                handles.token_store.wait_for_change(),
                poll_interval(Gate::Suspended),
            )
            .await;
            continue;
        }
        settle_typed_wire(&config, &token.access_token, &typed_wire).await;
        // The wire has one shape. A workspace that has not been upgraded for it (a lower
        // level, no such function) or that cannot be asked is not written to in any other
        // shape: the session parks with a message on the pill and asks again at the next
        // recheck.
        if let Some(detail) = workspace_pause_detail(typed_wire.standing()) {
            warn!(schema = %config.schema, level = typed_wire.level(), "the workspace is not at the level this version of Sync requires: parking the session");
            let user_email = jwt_email(&token.access_token).unwrap_or_default();
            publish_session_status(
                &status_tx,
                &cancel,
                SyncStatusEvent {
                    state: PbState::Error as i32,
                    detail: detail.to_string(),
                    user_email,
                    ..Default::default()
                },
            );
            park_until_recheck(
                &cancel,
                handles.token_store.wait_for_change(),
                poll_interval(Gate::Suspended),
            )
            .await;
            continue;
        }

        // --- Step 2 — start the live service, then run the heavy startup catch-up
        //     (reconnect replay + relationship reconciliation + membership
        //     reconcile) in the BACKGROUND so first paint isn't gated on it. ---
        //
        // The local SQLite store is already fully served by the daemon at this
        // point; the multi-minute catch-up (observed: replayed=24191,
        // reconciliation edges=39179) must not block the UI from reading it. We
        // surface a `Syncing` state on the pill while it runs (see the bridge
        // below), instead of a blocking "Connecting"/"Loading...".
        let iter_start = std::time::Instant::now();
        let jwt = token.access_token;
        // Surface the signed-in identity for the UI ("signed in as <email>",
        // S6). Decoded from the JWT so it's present on the silent-resume path where
        // the frontend never sees an OAuth response.
        let user_email = jwt_email(&jwt).unwrap_or_default();
        publish_session_email(&handles.user_email_tx, &cancel, user_email.clone());
        publish_session_workspace(&handles.workspace_tx, &cancel, config.schema.clone());
        // Cloned for the background startup catch-up task below; `jwt` itself is
        // moved into the live `RealtimeConfig` a few lines down.
        let sweep_jwt = jwt.clone();
        // Flip the pill to SYNCING immediately (carrying the identity) so it reads
        // "Syncing…" the moment we're authenticated, rather than sitting on a stale
        // "Connecting" for the whole background catch-up window.
        publish_session_status(
            &status_tx,
            &cancel,
            SyncStatusEvent {
                state: PbState::Syncing as i32,
                detail: "catching up with cloud".into(),
                user_email: user_email.clone(),
                ..Default::default()
            },
        );
        // The first admin of a collection is granted server-side, atomically with the
        // restriction: the cloud makes the acting user admin when the first registered
        // person's member_of edge appears, or when a collection is stored with a private
        // owner. A client-side INSERT here would also be RLS-rejected for a non-admin
        // (`can_modify_membership`), so there is no daemon-side bootstrap.

        // Live token bus for THIS connection. The in-session refresh task
        // (spawned below) publishes each rotation here; the realtime channel
        // (leave+re-join via `with_token_source`) and the push path read the
        // current JWT from it — so the socket never rides an expired token. Seeded
        // with the JWT we connect with.
        let (token_tx, token_rx) = watch::channel(jwt.clone());
        let realtime = RealtimeConfig::new(
            config.base_url.clone(),
            config.anon_key.clone(),
            jwt,
            config.schema.clone(),
            SYNC_TABLES.iter().map(|s| s.to_string()).collect(),
        );
        let postgrest = PostgrestConfig::new(
            config.base_url.clone(),
            config.anon_key.clone(),
            config.schema.clone(),
        )
        .with_typed_wire(typed_wire.clone());
        // The live push consumer reads the origin-filtered push channel so a
        // cold-pull re-apply flood (all tagged `sync-service`) never occupies its
        // buffer and evicts concurrent local writes. The excluded origin is
        // configured on this service in `spawn_orchestrator`.
        let domain_events = node_service.subscribe_to_events_excluding_origin();
        let fetch = build_fetch(
            node_service.clone(),
            config.collection.clone(),
            Some(handles.sync_state.clone()),
        );
        // The AI-chat gate of this database (ADR-085): off until the person turns chat
        // sync on, and read from the Sync-owned state, never from core. Every request the
        // push paths send and every change the pull paths apply passes it.
        // Whatever an earlier connection (or an earlier identity on this database) read is
        // forgotten: this connection's gates start unread and open only on its own read.
        super::chat_sync::begin_session(&handles.sync_state).await;
        let chat_gate = ChatGate::new(
            handles.sync_state.lock().await.chat_sync_setting(),
            node_service.clone(),
        );
        // The pre-connect window is a pull gap like any other, so open one before the
        // sync service exists.
        //
        // The startup catch-up below and the realtime socket are spawned
        // concurrently. If the catch-up's `sync_seq` probe completes before the
        // socket's first `phx_join` is confirmed — the "small tenant, slow socket"
        // ordering, where the replay short-circuits in a couple of round-trips — rows
        // committed in between are delivered by neither: they are above the replay's
        // snapshot boundary, and Realtime only carries post-join commits. Nothing was
        // LOST here (there was never any coverage to lose), so no interruption opens a
        // gap and the next live change would advance the cursor straight past that
        // window.
        //
        // Opening the gap here holds the live cursor from the very start of the
        // iteration. Which cycle closes it falls out of the generation machinery: a
        // cycle may only release a gap if the subscription was ALREADY covering when
        // it started, so the startup cycle closes this one when the socket joined
        // first (the common case — no extra work), and otherwise leaves it for the
        // first `Subscribed` to drive a second, cheap cycle (the cursor is caught up
        // by then, so it is a probe plus a window or two).
        {
            let generation = handles.sync_state.lock().await.open_pull_gap();
            debug!(
                generation,
                "orchestrator: holding the node cursor until a catch-up runs with the subscription joined"
            );
        }
        // Raised by the pull-apply path each time the realtime subscription is fully
        // restored after an interruption — and for the first join of the session, which
        // is what services the pre-connect gap opened above. Serviced by
        // `gap_catch_up_task` below.
        let gap_catch_up = Arc::new(Notify::new());
        // Persistent — not `EdgeCache::default()` — so a has_child edge id
        // learned in a PRIOR process still resolves a `RelDeleteById` after a
        // daemon restart.
        let order_cache = Arc::new(Mutex::new(
            EdgeCache::persistent(&handles.sync_state)
                .await
                .with_chat_gate(chat_gate.clone())
                .with_retained_text(RetainedTextReader::new(
                    config.base_url.clone(),
                    config.anon_key.clone(),
                    config.schema.clone(),
                    token_rx.clone(),
                )),
        ));
        let apply = DaemonApply {
            ns: sync_service_local.clone(),
            sync_state: handles.sync_state.clone(),
            pending_edges: Arc::new(Mutex::new(Default::default())),
            order_cache,
            gap_catch_up: gap_catch_up.clone(),
        };
        // What the catch-up cycles below share with that live path.
        let live_edges = LiveEdges::new(apply.pending_edges.clone(), apply.order_cache.clone());

        // Rows set aside because this device does not declare a field they carry: tried
        // again now (a session start) and whenever a schema changes, so a row applies as
        // soon as its field is declared.
        // A failure leaves the pass pending: the tick below retries, and until it succeeds a
        // user-defined type whose chain is not resolved is not pushed.
        let _ = super::apply::refresh_local_only_chains(&apply.ns).await;
        let parked_retry = {
            let (a_ns, a_pe, a_oc) = (
                apply.ns.clone(),
                apply.pending_edges.clone(),
                apply.order_cache.clone(),
            );
            let mut events = node_service.subscribe_to_events();
            let retry_cancel = cancel.clone();
            let (pill_tx, pill_state) = (status_tx.clone(), handles.sync_state.clone());
            tokio::spawn(async move {
                // The status pill says what to declare while rows are parked: shown over a
                // healthy (connected) state only, never over a real error, an offline or a
                // syncing state, published only when the text changes, and the connected
                // state it replaced is put back when the last row is released.
                let mut overlay: Option<(String, SyncStatusEvent)> = None;
                super::apply::retry_parked_rows(&a_ns, &a_pe, &a_oc).await;
                parked_pill_tick(&pill_state, &pill_tx, &retry_cancel, &mut overlay).await;
                let mut tick = tokio::time::interval(Duration::from_secs(60));
                tick.tick().await;
                let mut status_rx = pill_tx.subscribe();
                loop {
                    tokio::select! {
                        _ = retry_cancel.cancelled() => return,
                        // The tick retries too (one schema read per parked entry, no write), so a
                        // declaration whose event was missed still lands within a minute.
                        _ = tick.tick() => {
                            if nodespace_sync::local_only::refresh_pending() {
                                let _ = super::apply::refresh_local_only_chains(&a_ns).await;
                            }
                            super::apply::retry_parked_rows_declared_only(&a_ns, &a_pe, &a_oc).await;
                            parked_pill_tick(&pill_state, &pill_tx, &retry_cancel, &mut overlay).await;
                        }
                        // A status published by anyone (the bridge re-emitting Connected on
                        // progress, say) is looked at at once: the notice is put back over it.
                        changed = status_rx.changed() => {
                            if changed.is_err() {
                                return;
                            }
                            parked_pill_tick(&pill_state, &pill_tx, &retry_cancel, &mut overlay).await;
                        }
                        ev = events.recv() => {
                            if should_retry_parked(&ev) {
                                let _ = super::apply::refresh_local_only_chains(&a_ns).await;
                                // A lagged channel retries only what is known to be declared;
                                // a schema event retries everything.
                                if ev.is_ok() {
                                    super::apply::retry_parked_rows(&a_ns, &a_pe, &a_oc).await;
                                } else {
                                    super::apply::retry_parked_rows_declared_only(&a_ns, &a_pe, &a_oc).await;
                                }
                                parked_pill_tick(&pill_state, &pill_tx, &retry_cancel, &mut overlay).await;
                            } else if ev.is_err() && !matches!(ev, Err(tokio::sync::broadcast::error::RecvError::Lagged(_))) {
                                return;
                            }
                        }
                    }
                }
            })
        };

        // Consent gate for the LIVE push consumer. The sweep half of the push
        // path re-checks `get_sync_enabled` on every pass, but the live
        // domain-event consumer runs for the life of the connection — so it reads
        // the flag through this watch channel instead. Seeded with the current
        // value; the task below re-reads the flag on every EnableSync bump so an
        // in-session opt-in propagates without restarting the connection. A read
        // error gates as `false`: the safe direction is to withhold, and the
        // opt-in sweep uploads anything withheld.
        //
        // ASSUMPTION: consent only ever flips false→true mid-session (every
        // `set_sync_enabled` call site writes `true`; there is no revocation
        // path). If a "disable sync" surface is ever added, it MUST also bump
        // this gate (or an equivalent signal) — otherwise the sweep would stop
        // (it re-reads per pass) while the live consumer kept publishing until
        // the next reconnect.
        //
        // Scope note: this gates every push of the person's graph. The only
        // write before consent is the workspace owner's person node and identity
        // row, made by `bind_identity` at bind (`bind.rs`), before this
        // orchestrator exists.
        let sync_enabled_seed = match crate::sync_settings::get_sync_enabled(&node_service).await {
            Ok(v) => v,
            Err(e) => {
                warn!(error = %e, "orchestrator: reading sync_enabled failed — gating live push until EnableSync");
                false
            }
        };
        let (push_gate_tx, push_gate_rx) = watch::channel(sync_enabled_seed);
        let push_gate = {
            let node_service = node_service.clone();
            let mut enable_rx = handles.enable_sync_rx.clone();
            let gate_cancel = cancel.clone();
            tokio::spawn(async move {
                // React only to bumps after this connection started; the seed
                // above already reflects the current state.
                enable_rx.borrow_and_update();
                // Close the seed→spawn race: an EnableSync that landed between
                // the seed read and the mark-seen above would otherwise be
                // swallowed with the gate still closed. One authoritative
                // re-read makes the gate current with everything before this
                // point; from here on, bumps drive it.
                let enabled = crate::sync_settings::get_sync_enabled(&node_service)
                    .await
                    .unwrap_or(false);
                let _ = push_gate_tx.send(enabled);
                loop {
                    tokio::select! {
                        _ = gate_cancel.cancelled() => return,
                        changed = enable_rx.changed() => {
                            if changed.is_err() {
                                return;
                            }
                            let enabled =
                                crate::sync_settings::get_sync_enabled(&node_service).await.unwrap_or(false);
                            let _ = push_gate_tx.send(enabled);
                        }
                    }
                }
            })
        };

        // The AI-chat policy task (ADR-085 §4): reads the member's "Sync AI chats" row
        // when the session connects and every minute after, publishes it to every chat
        // gate (an unreadable row blocks chats), keeps the private collection, and on a
        // change to ON fetches the cloud's chats and kicks the push sweep. It stops with
        // the iteration, like the other per-connection tasks.
        let chat_policy = tokio::spawn(
            super::chat_sync::ChatPolicyTask {
                config: config.clone(),
                sync_state: handles.sync_state.clone(),
                local: sync_service_local.clone(),
                gate: chat_gate.clone(),
                echo: echo.clone(),
                token_rx: token_rx.clone(),
                hub: handles.chat_policy.clone(),
                sweep_kick: handles.enable_sync_tx.clone(),
                cancel: cancel.clone(),
                typed_wire: typed_wire.clone(),
            }
            .run(),
        );

        // Per-iteration cancellation for the Supabase sync service, distinct from
        // the orchestrator-SESSION-wide `cancel` (shared across every iteration —
        // switch/sign-out/daemon-shutdown scoped, not reset here). `svc_cancel` is
        // a child of it, so a switch or shutdown still tears this down too, but it
        // also gives sign-out its own lever: `run_until_signed_out` below cancels
        // exactly this token and awaits `svc.run()` to real completion, so the
        // realtime/apply/push tasks `run()` owns are actually gone — not merely
        // detached — before the next iteration builds a replacement. See
        // `run_until_signed_out` for why racing `svc.run()` against sign-out in a
        // bare `select!` (the previous shape here) leaked them instead.
        let svc_cancel = cancel.child_token();
        // Raised by the live push path when the database refuses a write (row-level
        // security); the status watcher answers it with a status check.
        let rls_rejection = Arc::new(Notify::new());
        // Raised by the live push when a change could not be sent for a reason that may
        // clear, and by the realtime gap catch-up once the channels are re-joined and
        // replayed: the unsynced-push sweep (below) answers both with a retry pass.
        let push_failed = Arc::new(Notify::new());
        let push_recovered = Arc::new(Notify::new());
        // Held while a catch-up cycle or the timed collection reconcile runs, so the
        // three never overlap on the shared sync state.
        let catch_up_lock = Arc::new(Mutex::new(()));
        // One built-in gate for the live push and the sweep, so what one learns the other knows.
        // Primed from the store, so a delete of a withheld node or a seeded root is decided
        // without a lookup; the roots a member's bind held back are shared with the state.
        let unconfirmed_roots = handles.sync_state.lock().await.unconfirmed_roots_handle();
        let built_in_gate =
            nodespace_sync::built_in_policy::BuiltInGate::primed(node_service.clone())
                .await
                .with_unconfirmed_roots(unconfirmed_roots);
        // Counts what the live pull applies, for the burst catch-up task below.
        let (apply, live_applied) = CountingApply::new(apply);
        let svc = SupabaseSyncService::new(SupabaseSyncConfig {
            realtime,
            postgrest,
            echo: echo.clone(),
            cloud_time: cloud_time.clone(),
            domain_events,
            sync_enabled_rx: push_gate_rx,
            fetch,
            apply,
            // The daemon owns refresh (Worker-brokered token_store + refresh_lock),
            // so we drive the service's token bus externally rather than letting it
            // refresh against GoTrue too (which would race two owners on the rotating
            // refresh token). `run_in_session_token_refresh` below publishes each
            // rotation onto `token_tx`; the service consumes `token_rx` for realtime
            // (leave+re-join) and push, keeping the session alive until logout.
            session: None,
            external_token_rx: Some(token_rx.clone()),
            cancel: svc_cancel.clone(),
            // Live-push bookkeeping: mark_synced on each successful push so
            // the connect-heal sweep skips the already-synced graph next reconnect.
            sync_state: Some(handles.sync_state.clone()),
            conflicts: Some(conflicts.clone()),
            rls_rejection: Some(rls_rejection.clone()),
            push_failed: Some(push_failed.clone()),
            chat_gate: chat_gate.clone(),
            built_in_gate: built_in_gate.clone(),
        });

        // Tracks whether the background startup catch-up (below) has finished. The
        // status bridge reads this so the pill shows "Syncing…" (rather than
        // "Synced") until BOTH the live socket is connected AND the catch-up is
        // done — an honest signal that a background sweep is still filling in
        // history. Seeded `false`; the sweep task sets it `true` on
        // completion.
        let (sweep_done_tx, sweep_done_rx) = watch::channel(false);

        // Free-form catch-up progress (e.g. "12,000/24,191 nodes"), published by
        // the replay as it applies rows. The bridge below uses it as the `Syncing`
        // detail so the pill shows a moving counter instead of a static "catching
        // up with cloud" that reads as a hang. Empty until the first batch lands.
        let (progress_tx, progress_rx) = watch::channel(String::new());

        // Bridge svc status → gRPC status, scoped to this iteration. While the
        // background catch-up runs, a live-socket `Connected` is downgraded to
        // `Syncing` so the pill doesn't flip to "Synced" before history has caught
        // up; every other state (Connecting/Error/etc.) passes through unchanged.
        // The bridge also wakes when the catch-up finishes (`sweep_done`), so a
        // socket that is already `Connected` gets re-emitted as the real `Connected`
        // then — otherwise the pill could stay "Syncing…" with no further socket
        // event to trigger a re-evaluation.
        let mut svc_status_rx = svc.subscribe_status();
        let bridge_status_tx = status_tx.clone();
        let bridge_cancel = cancel.clone();
        let mut bridge_sweep_done = sweep_done_rx.clone();
        let mut bridge_progress = progress_rx.clone();
        let bridge_email = user_email.clone();
        let bridge = tokio::spawn(async move {
            // Emit the current svc status, downgrading a premature `Connected` to
            // `Syncing` until the background catch-up is done. The `progress`
            // string (row counts) replaces the static detail while it downgrades,
            // so the pill shows liveness; falls back to the static text before the
            // first batch lands.
            let emit = |bridge_status_tx: &watch::Sender<SyncStatusEvent>,
                        s: &SyncStatus,
                        sweep_done: bool,
                        progress: &str| {
                let mut ev = sync_status_to_pb(s);
                if ev.state == PbState::Connected as i32 && !sweep_done {
                    ev.state = PbState::Syncing as i32;
                    ev.detail = if progress.is_empty() {
                        "catching up with cloud".into()
                    } else {
                        progress.to_string()
                    };
                }
                if ev.user_email.is_empty() {
                    ev.user_email = bridge_email.clone();
                }
                publish_session_status(bridge_status_tx, &bridge_cancel, ev);
            };
            // The `startup_sweep` task solely owns the `sweep_done` sender and drops
            // it the instant the catch-up finishes (minutes into a session that can
            // run for hours). A closed `watch` receiver is permanently ready with an
            // error, so an unbiased `select!` arm that just `continue`s on that error
            // would busy-spin a worker thread for the rest of the session. Once the
            // channel closes we disable the arm instead — the promotion to `Synced`
            // has already been emitted and no further `sweep_done` change can arrive.
            let mut sweep_done_open = true;
            // Emit the CURRENT svc status once before waiting on changes.
            // `watch::changed()` only fires on the next change after this receiver
            // was created, so a bridge that (re)starts against a service already at
            // its terminal state — e.g. an already-`Connected` session after a
            // re-auth that reset the grpc status to `Connecting` — would otherwise
            // never forward that state and the pill would stay "Connecting…" forever.
            // `borrow_and_update` marks the value seen so the loop's first
            // `changed()` waits for a genuinely new transition.
            emit(
                &bridge_status_tx,
                &svc_status_rx.borrow_and_update().clone(),
                *bridge_sweep_done.borrow(),
                &bridge_progress.borrow(),
            );
            loop {
                tokio::select! {
                    _ = bridge_cancel.cancelled() => return,
                    changed = svc_status_rx.changed() => {
                        if changed.is_err() { return; }
                        let s = svc_status_rx.borrow().clone();
                        emit(&bridge_status_tx, &s, *bridge_sweep_done.borrow(), &bridge_progress.borrow());
                    }
                    changed = bridge_progress.changed() => {
                        if changed.is_err() { continue; }
                        // A new count landed — re-emit the current socket status so
                        // the downgraded `Syncing` detail advances. No-op once the
                        // socket is past `Connected` or the sweep is done.
                        let s = svc_status_rx.borrow().clone();
                        emit(&bridge_status_tx, &s, *bridge_sweep_done.borrow(), &bridge_progress.borrow());
                    }
                    changed = bridge_sweep_done.changed(), if sweep_done_open => {
                        // Catch-up finished (Ok) → re-emit so a held-back `Connected`
                        // is promoted `Syncing`→`Synced`. Sender dropped (Err) → emit
                        // the final state once (covers a completion signal that
                        // coalesced with the drop) and disable this arm so the closed
                        // receiver can't spin the select for the rest of the session.
                        if changed.is_err() {
                            sweep_done_open = false;
                        }
                        let s = svc_status_rx.borrow().clone();
                        emit(&bridge_status_tx, &s, *bridge_sweep_done.borrow(), &bridge_progress.borrow());
                    }
                }
            }
        });

        // The identity is bound before this orchestrator exists: the explicit bind
        // step (`bind.rs`) ran at sign-in, and a resumed session needs no re-bind
        // (the identity is keyed by the user id). Nothing here binds or pushes a
        // person node.

        // Reflect connected on the active database's DatabaseSettingsNode. This is the
        // axis-2 signal the Sync UI variant machine reads (`auth_status:
        // "connected"`) to unlock the Collaboration/admin surface. Written once the
        // session is authenticated and the identity is bound, and here — not per
        // sign-in path — because every path (PKCE, auto-signin, resume) spawns this
        // orchestrator. Sign-out reverts it to "local" (see `do_sign_out`).
        // Conditional on this session still being live, under the lock the unbind and the
        // sign-out take to write `local` after cancelling the session: a session that was
        // cancelled while it was starting must not leave `connected` behind them.
        if let Err(e) =
            crate::sync_settings::set_connected_unless_cancelled(&node_service, &cancel).await
        {
            warn!(error = %e, "orchestrator: reflecting auth_status=connected failed");
        }

        // Background startup catch-up: one reconnect
        // catch-up cycle (cursor replay + relationship reconciliation + membership
        // reconcile). It runs concurrently with the live socket rather than before
        // the live service is built, so the daemon serves local reads immediately.
        // The identity is already bound by now (see above), so the membership steps
        // run against a bound identity.
        //
        // Race safety: every step here uses the same idempotent apply path the live
        // pull uses (stale-version gate skips already-applied rows; edge creation is
        // idempotent; cursors are monotonic behind the shared `sync_state` mutex), so
        // concurrent replay + live-pull converge without corruption. Writes stay
        // transactional/atomic exactly as before — nothing is chunked or streamed
        // partially into the UI. On completion we mark `sweep_done` so the pill may
        // flip to "Synced".
        let startup_sweep = {
            let config = config.clone();
            let jwt = sweep_jwt;
            let sync_service_local = sync_service_local.clone();
            let sync_state = handles.sync_state.clone();
            let sweep_cancel = cancel.clone();
            let progress_tx = progress_tx.clone();
            let catch_up_lock = catch_up_lock.clone();
            let live_edges = live_edges.clone();
            let rls_rejection = rls_rejection.clone();
            tokio::spawn(async move {
                tokio::select! {
                    _ = sweep_cancel.cancelled() => {}
                    _ = async {
                        let _cycle = catch_up_lock.lock().await;
                        // One reconnect catch-up cycle — the same one every
                        // resubscription runs (see `gap_catch_up` below), so a session
                        // start and a mid-session reconnect close the pull gap
                        // identically.
                        let completed = run_catch_up_cycle(
                            &config,
                            &jwt,
                            &sync_service_local,
                            &sync_state,
                            &progress_tx,
                            &live_edges,
                        )
                        .await;
                        // A cycle that found the workspace stopped (or failed) asks
                        // the status watcher to look, so the live session does not
                        // keep running until the next timer.
                        if !completed {
                            rls_rejection.notify_one();
                        }
                    } => {
                        let _ = sweep_done_tx.send(true);
                    }
                }
            })
        };

        // Realtime subscription-gap catch-up. `RealtimeClient` self-heals socket
        // drops (reconnect + re-join) and token rotations (leave + re-join) WITHOUT
        // `svc.run()` ever returning, so the startup cycle above runs exactly once
        // per orchestrator iteration and would never see those gaps — yet Realtime
        // only delivers rows committed while a channel is subscribed, so each one
        // silently swallows a window of cloud writes. `DaemonApply` holds the node
        // cursor below that window for its duration and raises `gap_catch_up` once
        // every channel is joined again; this task replays it and releases the hold.
        //
        // Without this a laptop that slept through a peer's edit, or whose hourly JWT
        // rotation left the channels for one round-trip, would apply the peer's NEXT
        // edit live, advance the cursor past the missed row, and never be able to
        // fetch it again — stale content that a later local edit then pushes back
        // over the peer's via LWW.
        let gap_catch_up_task = {
            let config = config.clone();
            let sync_service_local = sync_service_local.clone();
            let sync_state = handles.sync_state.clone();
            let task_cancel = cancel.clone();
            let notify = gap_catch_up.clone();
            let progress_tx = progress_tx.clone();
            let mut sweep_done_rx = sweep_done_rx.clone();
            let catch_up_lock = catch_up_lock.clone();
            let live_edges = live_edges.clone();
            let rls_rejection = rls_rejection.clone();
            let push_recovered = push_recovered.clone();
            // The LIVE token bus, not the seed JWT: a gap caused by a token rotation
            // is reported after the new identity joined, so the seed may already be
            // expired by the time this replays.
            let task_token_rx = token_rx.clone();
            tokio::spawn(async move {
                // The startup cycle drives the same replay/reconcile path against the
                // same `sync_state`, so wait it out rather than running two cycles
                // concurrently. Its sender is dropped when the task ends (including on
                // cancel), so a closed channel means "no longer running" just as much
                // as a `true` does.
                loop {
                    if *sweep_done_rx.borrow() {
                        break;
                    }
                    tokio::select! {
                        _ = task_cancel.cancelled() => return,
                        changed = sweep_done_rx.changed() => {
                            if changed.is_err() {
                                break;
                            }
                        }
                    }
                }
                let mut backoff = CatchUpBackoff::new(
                    GAP_CATCH_UP_RETRY,
                    GAP_CATCH_UP_RETRY_CAP,
                    random_jitter(),
                );
                let mut last_cycle: Option<tokio::time::Instant> = None;
                loop {
                    tokio::select! {
                        _ = task_cancel.cancelled() => return,
                        _ = notify.notified() => {}
                    }
                    // Nothing held ⇒ the startup cycle already closed the pre-connect
                    // gap (it ran with the channels joined, so its replay and the live
                    // stream meet), no interruption has opened another, no live apply
                    // has failed and no tombstone removal is owed. Nothing to replay.
                    // Every hold is checked, not just the gap: a failed apply raises
                    // the same signal and its floor has no other release, and the push
                    // sweep raises it for a held tombstone, which only a cycle retries.
                    // Bound rather than tested inline so the state lock is released
                    // before the replay below.
                    let held = catch_up_owed(&*sync_state.lock().await);
                    if !held {
                        // Nothing is held, so whatever an earlier run of failures
                        // escalated the backoff to no longer describes anything. A
                        // later gap deserves its first retry promptly.
                        backoff.succeeded();
                        // The channels were (re-)joined with nothing to replay, so the
                        // cloud is reachable and the pull side is level: whatever the
                        // push side owes is offered again now (an outage that only
                        // refused writes opens no gap).
                        push_recovered.notify_one();
                        continue;
                    }
                    // Keep two cycles from running back to back. Every failed live
                    // apply raises the signal above, and its single permit is consumed
                    // the moment a running cycle finishes — so a trickle of failures
                    // would otherwise chain full cycles with nothing between them.
                    if let Some(finished) = last_cycle {
                        let since = finished.elapsed();
                        if since < GAP_CATCH_UP_MIN_SPACING {
                            tokio::select! {
                                _ = task_cancel.cancelled() => return,
                                _ = tokio::time::sleep(GAP_CATCH_UP_MIN_SPACING - since) => {}
                            }
                        }
                    }
                    info!(
                        "realtime gap catch-up: replaying the window the live cursor is held below"
                    );
                    let cycle = catch_up_lock.lock().await;
                    // Read after the lock: a long wait on it spans token refreshes.
                    let jwt = task_token_rx.borrow().clone();
                    let completed = run_catch_up_cycle(
                        &config,
                        &jwt,
                        &sync_service_local,
                        &sync_state,
                        &progress_tx,
                        &live_edges,
                    )
                    .await;
                    // Read inside the cycle's lock, so it is this cycle's refusal.
                    let cloud_asked = sync_state
                        .lock()
                        .await
                        .take_cloud_refusal()
                        .and_then(|r| r.retry_after);
                    drop(cycle);
                    last_cycle = Some(tokio::time::Instant::now());
                    if !completed {
                        rls_rejection.notify_one();
                    }
                    if completed {
                        if backoff.succeeded() {
                            info!("realtime gap catch-up: completed, backoff reset");
                        }
                        // Only now: a push pass that ran before the replay would
                        // reconcile this device's stale edits against cloud rows whose
                        // newer content it has not pulled yet, and win the comparison
                        // it should lose.
                        push_recovered.notify_one();
                        continue;
                    }
                    // The cycle did not fully catch up, so the cursor is still held and
                    // nothing is lost — but leaving the retry until the next reconnect
                    // could hold it for hours on a stable connection. Re-arm ourselves
                    // after a backoff instead.
                    //
                    // The backoff GROWS because a cycle can fail for a reason no retry
                    // fixes — a row the local store rejects every time halts the replay
                    // forever. Each attempt re-fetches the whole window from the held
                    // cursor to the current cloud max, which only gets bigger, so a
                    // fixed interval would turn a permanently-poisoned row into an
                    // unbounded download loop for the life of the session. Growing to
                    // the cap keeps a transient failure converging in seconds while a
                    // permanent one settles into a cheap heartbeat. Reset on the first
                    // cycle that completes.
                    let wait = backoff.failed(tokio::time::Instant::now(), cloud_asked);
                    warn!(
                        consecutive_failures = backoff.failures(),
                        next_attempt_in_secs = wait.as_secs(),
                        cloud_retry_after_secs = cloud_asked.map(|d| d.as_secs()),
                        "realtime gap catch-up failed: backing off before the next attempt"
                    );
                    tokio::select! {
                        _ = task_cancel.cancelled() => return,
                        _ = tokio::time::sleep(wait) => {}
                    }
                    notify.notify_one();
                }
            })
        };

        // Bulk-change catch-up. Realtime delivers a burst (a `nodespace import` of a docs
        // folder: thousands of nodes and as many parent links) late, in pieces or not at
        // all, and the live cursor has moved past what it missed, so a device that stayed
        // online would show the documents as empty pages until its next reconnect. After a
        // burst of live changes has eased, the same catch-up cycle a reconnect runs replays the
        // parent links (and the nodes past the cursor) the live pull did not deliver (idempotent).
        let bulk_catch_up_task = {
            let config = config.clone();
            let sync_service_local = sync_service_local.clone();
            let sync_state = handles.sync_state.clone();
            let task_cancel = cancel.clone();
            let progress_tx = progress_tx.clone();
            let mut sweep_done_rx = sweep_done_rx.clone();
            let catch_up_lock = catch_up_lock.clone();
            let live_edges = live_edges.clone();
            let task_token_rx = token_rx.clone();
            let rls_rejection = rls_rejection.clone();
            tokio::spawn(async move {
                // The startup cycle runs the same replay against the same state: wait it out.
                loop {
                    if *sweep_done_rx.borrow() {
                        break;
                    }
                    tokio::select! {
                        _ = task_cancel.cancelled() => return,
                        changed = sweep_done_rx.changed() => {
                            if changed.is_err() {
                                break;
                            }
                        }
                    }
                }
                let mut watch = BurstWatch::default();
                let mut follow_ups = 0u32;
                let mut backoff = CatchUpBackoff::new(
                    BURST_CHECK_EVERY,
                    BULK_CATCH_UP_RETRY_CAP,
                    random_jitter(),
                );
                loop {
                    tokio::select! {
                        _ = task_cancel.cancelled() => return,
                        _ = tokio::time::sleep(BURST_CHECK_EVERY) => {}
                    }
                    if !watch.look_unless_backing_off(
                        live_applied.swap(0, std::sync::atomic::Ordering::Relaxed),
                        &backoff,
                        tokio::time::Instant::now(),
                    ) {
                        continue;
                    }
                    info!(
                        "bulk change catch-up: replaying what the live pull may not have delivered"
                    );
                    let cycle = catch_up_lock.lock().await;
                    // The token is read once the lock is held: a cycle ahead of this one
                    // may have run for a while.
                    let jwt = task_token_rx.borrow().clone();
                    let completed = run_catch_up_cycle(
                        &config,
                        &jwt,
                        &sync_service_local,
                        &sync_state,
                        &progress_tx,
                        &live_edges,
                    )
                    .await;
                    let refusal = sync_state.lock().await.take_cloud_refusal();
                    drop(cycle);
                    let cloud_asked = refusal.and_then(|r| r.retry_after);
                    // A cycle whose relationship sweep or node fetch was refused still
                    // "completes" (the cursor is held and the live stream goes on), but it did
                    // not get what it asked for: it backs off like a failed one.
                    if !completed || refusal.is_some() {
                        // Owed again at the first look after the backoff; and the workspace
                        // being stopped is reported the way the other catch-up tasks report it.
                        let wait = backoff.failed(tokio::time::Instant::now(), cloud_asked);
                        warn!(
                            consecutive_failures = backoff.failures(),
                            next_attempt_in_secs = wait.as_secs(),
                            cloud_retry_after_secs = cloud_asked.map(|d| d.as_secs()),
                            "bulk change catch-up failed: backing off before the next attempt"
                        );
                        watch.retry();
                        if !completed {
                            rls_rejection.notify_one();
                        }
                        continue;
                    }
                    if backoff.succeeded() {
                        info!("bulk change catch-up: completed, backoff reset");
                    }
                    if live_edges.take_pulled() && follow_ups < MAX_BULK_FOLLOW_UPS {
                        // The import is still being written to the cloud (its parent links
                        // are pushed after its notes, and Realtime may be late with them): a
                        // cycle that found something new is followed by another, until one
                        // finds nothing.
                        follow_ups += 1;
                        watch.retry();
                    } else {
                        follow_ups = 0;
                    }
                }
            })
        };

        // Post-import push-unsynced sweep. The bulk-import path
        // (`NodeService::bulk_create_hierarchy_trusted`) used to notify root-only,
        // so the live event-driven push never saw the child content nodes and they
        // stayed local-only; core now emits one `NodeCreated` per inserted node.
        // This independent task stays as the safety net for anything the live
        // push missed (e.g. an import done while the socket was down): a
        // connect-time heal pass plus a
        // debounced pass after each settled burst of local node-create events. It
        // pushes any cloud-missing node via the idempotent atomic node+member_of
        // insert, then the `has_child` edges. Independent and best-effort: every
        // error is logged and never stalls node/edge sync.
        let unsynced_sweep = {
            let writer = PostgrestWriter::new(
                PostgrestConfig::new(
                    config.base_url.clone(),
                    config.anon_key.clone(),
                    config.schema.clone(),
                )
                .with_typed_wire(typed_wire.clone()),
                echo.clone(),
            )
            .with_chat_gate(chat_gate.clone())
            .with_built_in_gate(built_in_gate.clone())
            .with_known_edges(handles.sync_state.clone());
            let sweep_ctx = PushSweepContext {
                writer,
                node_service: node_service.clone(),
                sync_state: handles.sync_state.clone(),
                cloud_time: cloud_time.clone(),
                echo: echo.clone(),
                collection: config.collection.clone(),
                catch_up: gap_catch_up.clone(),
                poisoned: poisoned_pushes.clone(),
                swept_memberships: Default::default(),
                swept_mentions: Default::default(),
                edge_retry: Default::default(),
                settled_at_local_version: Default::default(),
                conflicts: Some(conflicts.clone()),
                chat_gate: chat_gate.clone(),
                reconcile_backoff: reconcile_backoff.clone(),
                refused_links_checked: refused_links_checked.clone(),
            };
            let events = node_service.subscribe_to_events();
            let sweep_cancel = cancel.clone();
            let sweep_token_rx = token_rx.clone();
            let enable_sync_rx = handles.enable_sync_rx.clone();
            let sweep_push_failed = push_failed.clone();
            let sweep_recovered = push_recovered.clone();
            tokio::spawn(async move {
                sweep_ctx
                    .run(
                        sweep_token_rx,
                        events,
                        enable_sync_rx,
                        PushRetrySignals::new(sweep_push_failed, sweep_recovered),
                        sweep_cancel,
                    )
                    .await
            })
        };

        // In-session token refresh: keep THIS connection's JWT fresh for its
        // whole life — not just at orchestrator-iteration boundaries — and publish
        // each rotation onto the live bus so realtime/push switch to the
        // new token before the old one is rejected. Single auth owner (token_store +
        // refresh_lock), so no GoTrue race with the boundary refresh (Step 1.5).
        // A refresh token Supabase Auth rejects stops the live service (`svc_cancel`);
        // the teardown below then ends the session as expired.
        let token_refresh = {
            let handles = handles.clone();
            let user_id = config.user_id.clone();
            let refresh_cancel = cancel.clone();
            let stop_session = svc_cancel.clone();
            tokio::spawn(async move {
                run_in_session_token_refresh(
                    handles,
                    user_id,
                    token_tx,
                    refresh_cancel,
                    stop_session,
                )
                .await
            })
        };

        // Status watcher: re-reads the person's row after every token refresh, on the
        // first refused write and every five minutes; reconciles collection membership
        // only while the row is proven `active`; and stops the live session when the
        // workspace is suspended or the person removed (the loop then applies it).
        let status_watch = tokio::spawn(
            StatusWatch {
                config: config.clone(),
                token_rx: token_rx.clone(),
                rls_rejection: rls_rejection.clone(),
                stop_session: svc_cancel.clone(),
                catch_up_lock: catch_up_lock.clone(),
                ns: sync_service_local.clone(),
                sync_state: handles.sync_state.clone(),
            }
            .run(cancel.clone()),
        );

        let _ = handles.auth_state_tx.send(AuthState::Authenticated);
        // Run until the service exits OR the user signs out (S6). Mark the
        // current sign-out generation seen first, then react only to a NEW bump.
        // On sign-out the token store is already cleared, so returning here falls
        // through the teardown below and the next iteration's Step 1 reports
        // AUTH_REQUIRED.
        //
        // Accepted edge: a SignOut that lands in the connect window — after the
        // token was fetched (Step 2) but before this borrow_and_update, a span that
        // is now short (replay and reconcile run in the cancellable background sweep) — is consumed
        // here, so the current svc.run() keeps running under the already-copied JWT
        // until it exits on its own; the cleared token store then forces the NEXT
        // iteration to re-auth. It's the user's own session, so no data exposure —
        // just not an instant socket teardown in that narrow window.
        signout_rx.borrow_and_update();
        let result = run_until_signed_out(svc.run(), &svc_cancel, &mut signout_rx).await;
        bridge.abort();
        unsynced_sweep.abort();
        token_refresh.abort();
        status_watch.abort();
        startup_sweep.abort();
        gap_catch_up_task.abort();
        bulk_catch_up_task.abort();
        push_gate.abort();
        parked_retry.abort();
        chat_policy.abort();
        // Await the aborted sweep before the next iteration spawns a replacement
        // (C1). `abort` only flags cancellation at the next poll, so a sweep
        // parked mid-HTTP could otherwise complete one more cloud write
        // concurrently with its fresh replacement — double-pushing. Awaiting the
        // handle guarantees the old task is gone first (returns promptly: the
        // dropped future cancels the in-flight request). The startup catch-up and the
        // realtime-gap catch-up are awaited for the same reason — their
        // replay/reconcile applies must not run concurrently with the next
        // iteration's replacement.
        let _ = bridge.await;
        let _ = unsynced_sweep.await;
        // A refresh task that stopped the session did so as its last act, in the poll
        // that returned, so the abort above cannot take its answer away.
        let refresh_end = token_refresh.await;
        let _ = status_watch.await;
        let _ = startup_sweep.await;
        let _ = gap_catch_up_task.await;
        let _ = bulk_catch_up_task.await;
        let _ = push_gate.await;
        let _ = chat_policy.await;
        let uptime = iter_start.elapsed();

        if cancel.is_cancelled() {
            info!("orchestrator loop: cancelled mid-run");
            return;
        }

        // Supabase Auth rejected the refresh token while the session ran: the session
        // ends the way Step 1.5 ends one whose saved sign-in is rejected, unless a
        // sign-in took over meanwhile.
        if refresh_end.ok() == Some(InSessionRefreshEnd::Rejected)
            && end_rejected_session(&handles, &config, &status_tx, &cancel).await
        {
            warn!(
                uptime_secs = uptime.as_secs(),
                "orchestrator loop: the session's refresh token was rejected — sync stopped, awaiting a new sign-in"
            );
            awaiting_sign_in = true;
            wait_or_cancel(&cancel, backoff).await;
            backoff = (backoff * 2).min(BACKOFF_CAP);
            continue;
        }

        match result {
            Ok(()) => warn!(
                uptime_secs = uptime.as_secs(),
                "orchestrator loop: sync service exited — reconnecting"
            ),
            Err(e) => {
                error!(error = %e, uptime_secs = uptime.as_secs(), "orchestrator loop: sync service errored — reconnecting")
            }
        }
        // Reset backoff after a healthy run; otherwise grow it.
        if uptime >= HEALTHY_UPTIME {
            backoff = BACKOFF_BASE;
        } else {
            wait_or_cancel(&cancel, backoff).await;
            backoff = (backoff * 2).min(BACKOFF_CAP);
        }
    }
}

/// Drive `run` (a live `SupabaseSyncService::run()` call) to completion, tearing
/// it down early if `signout_rx` fires first (S6).
///
/// This is deliberately NOT `tokio::select! { r = run => r, _ = signout_rx.changed() => Ok(()) }`.
/// That shape looks equivalent but is not: taking the sign-out arm of a bare
/// `select!` DROPS the `run` future while it is still suspended mid-poll (inside
/// `run()`'s own `select_all` over its realtime/apply/push tasks). Dropping it
/// drops the `JoinHandle`s `run()` holds for those tasks — but a dropped
/// `JoinHandle` does not abort what it names, it only detaches from being able to
/// observe or join it (`tokio::spawn` runs independently of the handle). `run()`
/// never reaches its own teardown (`cancel.cancel()` + joining the survivors),
/// because that code lives AFTER the very await point the drop interrupted. The
/// realtime socket, the pull-apply loop, and the push consumer all keep running,
/// unjoinable, holding whatever `Arc`-shared state they were built with — for the
/// pull-apply loop that includes the session's `sync_state` (cursor-freeze state),
/// which the NEXT orchestrator iteration or session assumes is exclusively its
/// own from this point on.
///
/// Cancelling `svc_cancel` and then continuing to poll the SAME pinned future
/// (rather than a fresh call to `run`) instead lets `run()` run its own graceful
/// shutdown to completion: its sub-tasks observe the cancellation, `run()` joins
/// them, and only THEN does this function return — so by the time the caller
/// moves on, every task `run()` ever spawned is provably gone, not merely
/// unreachable.
async fn run_until_signed_out<Fut>(
    run: Fut,
    svc_cancel: &CancellationToken,
    signout_rx: &mut watch::Receiver<u64>,
) -> anyhow::Result<()>
where
    Fut: Future<Output = anyhow::Result<()>>,
{
    let mut run = Box::pin(run);
    tokio::select! {
        r = &mut run => r,
        _ = signout_rx.changed() => {
            info!("orchestrator loop: sign-out requested — cancelling and joining the live connection");
            svc_cancel.cancel();
            run.await
        }
    }
}

/// The status after the saved sign-in was rejected: the app offers "Sign in again".
/// The text is for display; the app acts on the reason.
fn session_expired_event() -> SyncStatusEvent {
    SyncStatusEvent {
        state: PbState::AuthRequired as i32,
        detail: "refresh failed — awaiting re-sign-in".into(),
        reason: PbReason::SessionExpired as i32,
        ..Default::default()
    }
}

/// Reports the rejected sign-in. The session's email is cleared first: nobody is signed in
/// any more, and the status stream stamps this email on every later event, so a failed
/// sign-in after the expiry would otherwise look like a failure on a live session.
fn announce_session_expired(
    user_email_tx: &tokio::sync::watch::Sender<String>,
    status_tx: &tokio::sync::watch::Sender<SyncStatusEvent>,
    cancel: &CancellationToken,
) {
    publish_session_email(user_email_tx, cancel, String::new());
    publish_session_status(status_tx, cancel, session_expired_event());
}

/// End a session whose refresh token Supabase Auth rejected, at its start or while it
/// ran (the refresh has already emptied the token store): drop the saved sign-in, so no
/// restart retries it, and ask the person to sign in again. Returns whether it did.
///
/// It does not when a sign-in or a sign-out took over after the rejection: the session
/// was cancelled, or the store holds a token again (a refresh reports the rejection even
/// when a sign-in set a newer token during its round-trip). That sign-in's keychain item,
/// email and status stand. The check and the ending run under the transition lock, which
/// completing a sign-in, signing out and switching the database hold for their whole
/// change, so a sign-in finishes either before the check (and is seen) or after the
/// ending (and writes its item, email and status last).
///
/// A failed delete only costs a wasted retry at the next start (the token is already
/// dead at the IdP), so it is logged.
async fn end_rejected_session(
    handles: &OrchestratorHandles,
    config: &SyncConfig,
    status_tx: &watch::Sender<SyncStatusEvent>,
    cancel: &CancellationToken,
) -> bool {
    let _transition = handles.transition_lock.lock().await;
    if cancel.is_cancelled() || handles.current_token().await.is_some() {
        info!("the rejected session was taken over by a sign-in or a sign-out — it is not reported expired");
        return false;
    }
    if let Err(e) =
        crate::auth::session::clear(&*handles.secrets.store_for(&config.schema), &config.user_id)
    {
        warn!(error = %e, tenant = %config.schema, "could not drop the dead persisted session");
    }
    publish_session_workspace(&handles.workspace_tx, cancel, String::new());
    announce_session_expired(&handles.user_email_tx, status_tx, cancel);
    true
}

/// One evaluation of the parked-rows notice: read the summary, and publish what
/// [`parked_pill_step`] says, if anything.
async fn parked_pill_tick(
    state: &Arc<Mutex<nodespace_sync::state::SyncStateManager>>,
    tx: &watch::Sender<SyncStatusEvent>,
    cancel: &CancellationToken,
    overlay: &mut Option<(String, SyncStatusEvent)>,
) {
    let summary = state.lock().await.status_notice();
    let current = tx.borrow().clone();
    if let Some(event) = parked_pill_step(&current, summary.as_deref(), overlay) {
        publish_if_unchanged(tx, cancel, &current, event);
    }
}

/// Publish `event` only if the status showing is still `expected` (the one the decision was made
/// from) and the session is not cancelled: a status published in between is not overwritten, the
/// next evaluation looks at it. Returns whether it published.
fn publish_if_unchanged(
    tx: &watch::Sender<SyncStatusEvent>,
    cancel: &CancellationToken,
    expected: &SyncStatusEvent,
    event: SyncStatusEvent,
) -> bool {
    tx.send_if_modified(|now| {
        if cancel.is_cancelled() || *now != *expected {
            return false;
        }
        *now = event;
        true
    })
}

/// Does this event from the domain-event channel mean a parked row may be able to apply now: a
/// schema node created or updated (a field declared), or events missed (the channel lagged, so a
/// declaration may have been one of them)?
fn should_retry_parked(
    ev: &Result<EventEnvelope, tokio::sync::broadcast::error::RecvError>,
) -> bool {
    match ev {
        Ok(env) => matches!(
            &env.event,
            DomainEvent::NodeUpdated { node_type, .. } | DomainEvent::NodeCreated { node_type, .. }
                if node_type == "schema"
        ),
        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => true,
        Err(_) => false,
    }
}

/// What to publish for the "rows are waiting for fields" notice, given the status now showing,
/// the summary (`None` when nothing is parked) and the overlay this publisher has in place
/// (the text it showed and the status it replaced). Pure: `None` means publish nothing.
///
/// - It replaces only a CONNECTED status that is not already showing this text.
/// - It never replaces another state (an error, an offline or syncing state, a bind failure).
/// - When nothing is parked any more and its own notice is still showing, the status it replaced
///   is restored; if something else has replaced the notice since, nothing is published.
fn parked_pill_step(
    current: &SyncStatusEvent,
    summary: Option<&str>,
    overlay: &mut Option<(String, SyncStatusEvent)>,
) -> Option<SyncStatusEvent> {
    let showing_ours = overlay
        .as_ref()
        .is_some_and(|(text, _)| current.state == PbState::Error as i32 && current.detail == *text);
    match summary {
        Some(text) => {
            if showing_ours && overlay.as_ref().is_some_and(|(shown, _)| shown == text) {
                return None;
            }
            let base = if showing_ours {
                overlay.as_ref().map(|(_, saved)| saved.clone())
            } else if current.state == PbState::Connected as i32 {
                Some(current.clone())
            } else {
                None
            }?;
            let mut event = base.clone();
            event.state = PbState::Error as i32;
            event.detail = text.to_string();
            *overlay = Some((text.to_string(), base));
            Some(event)
        }
        None => {
            let restore = if showing_ours {
                overlay.as_ref().map(|(_, saved)| saved.clone())
            } else {
                None
            };
            *overlay = None;
            restore
        }
    }
}

/// The pill state and copy for a state that stops the session. The app pairs the
/// removed state with its "Sign out and unbind" action.
fn terminal_pill(state: TerminalState) -> (PbState, String, PbReason) {
    match state {
        TerminalState::Removed => (
            PbState::Evicted,
            REMOVED_MESSAGE.to_string(),
            PbReason::Removed,
        ),
        TerminalState::Suspended => (
            PbState::SubscriptionExpired,
            SUSPENDED_MESSAGE.to_string(),
            PbReason::Suspended,
        ),
    }
}

/// Whether a domain event is a *local* (not sync-applied) node CREATE — the only
/// event class that can leave cloud-missing nodes behind under root-only-notify
/// bulk import. Sync-applied events carry the sync-service origin tag (L1) and are
/// ignored so the sweep doesn't re-fire on everything we just pulled down.
fn is_local_node_create(env: &EventEnvelope) -> bool {
    matches!(env.event, DomainEvent::NodeCreated { .. })
        && !EchoGuard::is_own_event(env.metadata.source_client_id.as_deref())
}

/// A node removed here by a change pulled from the cloud (the sync origin tag).
fn is_pulled_node_delete(env: &EventEnvelope) -> bool {
    matches!(env.event, DomainEvent::NodeDeleted { .. })
        && EchoGuard::is_own_event(env.metadata.source_client_id.as_deref())
}

/// The node a `NodeCreated` event names.
fn created_node_id(env: &EventEnvelope) -> Option<String> {
    match &env.event {
        DomainEvent::NodeCreated { node_id, .. } => Some(node_id.clone()),
        _ => None,
    }
}

/// When to retry the children a heal pass deferred: soon, until the attempts run out.
fn next_heal_retry(
    deferred: &HashSet<String>,
    full_pending: bool,
    attempts: u32,
) -> Option<tokio::time::Instant> {
    ((!deferred.is_empty() || full_pending) && attempts < PARENT_EDGE_HEAL_RETRIES)
        .then(|| tokio::time::Instant::now() + PARENT_EDGE_HEAL_RETRY_DELAY)
}

/// Does the pull side owe a catch-up cycle: a gap the live cursor is held below, a live
/// apply that failed, or a tombstone removal that is held (only a cycle retries it).
fn catch_up_owed(st: &SyncStateManager) -> bool {
    st.pull_gap().is_some()
        || st.failed_live_apply_floor().is_some()
        || !st.held_tombstones().is_empty()
}

/// What one [`PushSweepContext::heal_parent_edges`] pass did.
#[derive(Debug, Default)]
struct ParentEdgeHeal {
    /// Links newly written.
    pushed: usize,
    /// Children whose link could not be pushed yet, to try again.
    deferred: HashSet<String>,
}

/// How many times a deferred parent link is retried on a timer before it is left to
/// the next connect-time heal.
const PARENT_EDGE_HEAL_RETRIES: u32 = 20;
/// Pause between those retries.
const PARENT_EDGE_HEAL_RETRY_DELAY: Duration = if cfg!(test) {
    Duration::from_millis(300)
} else {
    Duration::from_secs(15)
};

/// Post-import "push unsynced" sweep state: the writer/node-service/
/// sync-state/collection every pass needs, grouped so `run` and its helper don't
/// thread five params by hand. The bulk-import path
/// (`NodeService::bulk_create_hierarchy_trusted`) once emitted a `NodeCreated`
/// event only for each document ROOT, not the child content nodes, while the Sync
/// push is event-driven — so imported children never pushed and stayed
/// local-only (1477 created, ~129 reached the tenant in the repro). Core now emits
/// one event per inserted node; this independent task remains the safety net:
///
/// 1. a **connect-time heal** pass (catches imports done while the socket was down);
/// 2. a **debounced pass after each settled burst** of local node-create events
///    (catches an in-session import — Michael's case).
struct PushSweepContext {
    writer: PostgrestWriter,
    node_service: Arc<NodeService>,
    sync_state: Arc<Mutex<SyncStateManager>>,
    /// Server commit timestamps observed on the pull stream. The sweep's LWW
    /// tie-break prefers one of these over the row's replicated `modified_at`,
    /// for the same reason the live push conflict path does: the replicated
    /// value is the *writing peer's* wall clock, so a skewed peer would
    /// otherwise win or lose every tie-break against this device.
    cloud_time: Arc<CloudTimeCache>,
    /// The push path's echo cache, shared with the writer and the live consumer.
    /// The reconcile needs it for the same single-writer self-echo guard the live
    /// conflict path applies: `cloud_time` holds server commit timestamps, which
    /// are always newer than the `modified_at` this device sent, so a cloud row
    /// that is our OWN recent write would otherwise win every LWW tie-break.
    echo: Arc<EchoGuard>,
    collection: String,
    /// Asks for a catch-up cycle, which retries the held tombstone removals: the sweep
    /// raises it after holding one for a note whose cloud row is a tombstone.
    catch_up: Arc<Notify>,
    /// Session-scoped set of node ids whose push is permanently rejected by the
    /// cloud (RLS drop or a class-23 CHECK constraint the daemon can never
    /// satisfy — e.g. pushing another user's `person` node). Without this the
    /// sweep re-selects and re-pushes the same ~10k rejected nodes on every
    /// reconnect and never converges, keeping the daemon (and the single shared
    /// DB connection) perpetually busy and starving foreground writes. Shared
    /// across every per-iteration `PushSweepContext` so it survives reconnects;
    /// resets on daemon restart, so a genuine later access-grant still gets one
    /// retry. Each id maps to the LOCAL version it held when it was refused: a new
    /// local edit moves the version past it and the note is offered again (the
    /// refusal can depend on state the edit fixes), exactly like
    /// `settled_at_local_version`.
    poisoned: Arc<Mutex<HashMap<String, u64>>>,
    /// Session-scoped set of `"{collection}:{member}"` keys already replicated by
    /// the membership sweep, so steady-state passes skip them instead of re-issuing
    /// an (idempotent but network-bound) `ensure_member_of` for every secondary
    /// membership on every trigger. Resets on daemon restart — a reconnect re-sweeps
    /// (bounded to multi-membership nodes, all idempotent), which is what makes a
    /// dropped edge eventually converge.
    swept_memberships: Arc<Mutex<HashSet<String>>>,
    /// Session-scoped set of mention edge ids the mention sweep has settled (sent, or
    /// answered with a final refusal), so steady-state passes send nothing. An edge
    /// whose endpoint is not in the cloud yet is not settled and is offered again.
    swept_mentions: Arc<Mutex<HashSet<String>>>,
    /// Parents whose edge push failed for a reason a new try can change (a lock timeout,
    /// an outage), with the number of failed attempts so far. Their children's edges are
    /// sent again on the next pass even though the nodes are synced and so no longer
    /// candidates; a parent leaves the set when its edges land (logged), when the cloud
    /// answers with a final refusal, or after [`EDGE_RETRY_MAX_ATTEMPTS`] failed attempts.
    edge_retry: Arc<Mutex<HashMap<String, u32>>>,
    /// Node ids this connection has already settled, mapped to the LOCAL version
    /// they held at that decision — the reconcile either wrote them, yielded them
    /// to the cloud, or found nothing it could act on.
    ///
    /// `find_unsynced_nodes` compares `last_synced_cloud_version` against the LOCAL
    /// version, and the reconcile records CLOUD versions (or, on a yield, nothing at
    /// all). The two counters are independent, so a settled node routinely reads as
    /// unsynced again on the very next trigger: a yield records a version below the
    /// local one, and even a successful fast-forward writes `cloud + 1`, which for a
    /// device that edited through a long outage is still far below its local
    /// counter. Without this the sweep would re-INSERT, re-probe and re-PATCH the
    /// same node once per trigger, ratcheting the cloud version one step per pass
    /// and broadcasting an identical write to every peer each time.
    ///
    /// Keyed on the local version rather than a bare id so the skip **re-arms**: a
    /// genuine new local edit lifts the version past the recorded one and the node
    /// is swept again. Suppressing it outright would disable the sweep for that
    /// node for the whole connection — and the sweep is the only backstop for
    /// pushes the live event path drops. Not persisted: the pull replay brings
    /// those rows local, and the next reconnect re-decides from current state.
    settled_at_local_version: Arc<Mutex<HashMap<String, u64>>>,
    /// Journal + local resolver for a node the database refuses to INSERT (RLS).
    /// `None` (tests) keeps the old leave-it-unsynced behaviour.
    conflicts: Option<ConflictHandling>,
    /// The AI-chat gate the sweeps filter their candidates with (ADR-085 §3). It is the
    /// same gate the writer holds in production; the writer refuses a chat regardless,
    /// and this keeps a chat out of the retry and bookkeeping before it gets there.
    chat_gate: ChatGate,
    /// When the removal reconcile may read the workspace again after a failure. Shared across
    /// every per-connection context, so neither a pass nor a reconnect reruns a failed full
    /// read at once; resets on success and on daemon restart.
    reconcile_backoff: Arc<Mutex<ReconcileBackoff>>,
    /// The refused links last checked against the workspace and found still held there (or
    /// hidden), and when. Shared across reconnects: the same links are not asked about again
    /// until [`REFUSED_LINK_RECHECK_AFTER`] has passed or the set has changed.
    refused_links_checked: Arc<Mutex<Option<RefusedLinkCheck>>>,
}

/// First wait before a removal reconcile that failed reads the workspace again.
const RECONCILE_RETRY_BASE: Duration = Duration::from_secs(30);
/// Ceiling that wait grows to.
const RECONCILE_RETRY_CAP: Duration = Duration::from_secs(15 * 60);

/// Bounded exponential backoff of the removal reconcile (memberships, typed edges and the
/// refused-link check). The reconcile reads every recorded edge from the workspace; when the
/// database is slow that read times out, and rerunning it on every pass and every reconnect
/// only loads the database further. After a failure the reconcile waits
/// [`RECONCILE_RETRY_BASE`], doubling per failure in a row up to [`RECONCILE_RETRY_CAP`];
/// passes in between skip it (and, as after a failure, the membership sweep it guards). A
/// success clears the wait. Pure apart from the `now` its callers pass, so it is unit-tested.
#[derive(Debug, Default)]
struct ReconcileBackoff {
    failures: u32,
    not_before: Option<tokio::time::Instant>,
}

impl ReconcileBackoff {
    /// May the reconcile read the workspace at `now`?
    fn due(&self, now: tokio::time::Instant) -> bool {
        self.not_before.is_none_or(|at| now >= at)
    }

    /// The reconcile failed at `now`: wait longer before the next try.
    fn failed(&mut self, now: tokio::time::Instant) {
        let wait = RECONCILE_RETRY_BASE
            .saturating_mul(1u32 << self.failures.min(16))
            .min(RECONCILE_RETRY_CAP);
        self.failures = self.failures.saturating_add(1);
        self.not_before = Some(now + wait);
    }

    fn succeeded(&mut self) {
        *self = Self::default();
    }
}

/// How long the answer about a set of refused links stands: within it, the same links are not
/// asked about again at a reconnect.
const REFUSED_LINK_RECHECK_AFTER: Duration = Duration::from_secs(15 * 60);

/// The refused links one check found the workspace still holds (or hides), and when.
#[derive(Debug)]
struct RefusedLinkCheck {
    at: tokio::time::Instant,
    kept: Vec<nodespace_sync::state::TypedEdge>,
}

impl RefusedLinkCheck {
    /// Is this answer about exactly `asked` (the same records) and recent enough at `now`?
    fn answers(
        &self,
        asked: &[nodespace_sync::state::TypedEdge],
        now: tokio::time::Instant,
    ) -> bool {
        now.saturating_duration_since(self.at) < REFUSED_LINK_RECHECK_AFTER
            && self.kept.len() == asked.len()
            && asked.iter().all(|e| self.kept.contains(e))
    }
}

/// First wait before a failed push is offered again.
const PUSH_RETRY_BASE: Duration = Duration::from_secs(2);
/// Ceiling the wait grows to.
const PUSH_RETRY_CAP: Duration = Duration::from_secs(5 * 60);
/// Failed attempts in a row after which the timer stops. A fault that has outlasted
/// this many capped waits is not an outage the next attempt will find over; the next
/// recovery signal, local create, failed live push or a restart starts the schedule
/// again, so nothing is retried forever on a timer.
const PUSH_RETRY_MAX_ATTEMPTS: u32 = 24;
/// Floor on the spacing between a `recovered`-triggered pass and the previous pass.
const PUSH_RETRY_MIN_SPACING: Duration = Duration::from_secs(2);

/// What the live push consumer and the realtime catch-up tell the sweep.
pub(crate) struct PushRetrySignals {
    /// A live push could not send a change (transport fault, 5xx, anything left for the
    /// sweep): arm the retry schedule.
    pub push_failed: Arc<Notify>,
    /// The realtime channels were re-joined and the pull gap replayed: push now.
    pub recovered: Arc<Notify>,
    /// First retry wait ([`PUSH_RETRY_BASE`] in production).
    pub base: Duration,
    /// Floor between a `recovered` pass and the previous one
    /// ([`PUSH_RETRY_MIN_SPACING`] in production).
    pub min_spacing: Duration,
}

impl PushRetrySignals {
    pub(crate) fn new(push_failed: Arc<Notify>, recovered: Arc<Notify>) -> Self {
        Self {
            push_failed,
            recovered,
            base: PUSH_RETRY_BASE,
            min_spacing: PUSH_RETRY_MIN_SPACING,
        }
    }
}

/// Exponential backoff with jitter for re-offering pushes that failed. Pure apart from
/// the clock read in [`Self::next_deadline`], so the schedule is unit-testable.
#[derive(Debug)]
struct PushRetryBackoff {
    attempts: u32,
    base: Duration,
}

impl PushRetryBackoff {
    fn new(base: Duration) -> Self {
        Self { attempts: 0, base }
    }

    /// The wait before attempt number `attempts + 1`: `base * 2^attempts` capped, then
    /// scaled by `jitter_unit` in `[0, 1)` to a factor in `[0.75, 1.25)` so devices that
    /// failed together do not return together. `None` when the attempts are spent.
    fn delay(&self, jitter_unit: f64) -> Option<Duration> {
        if self.attempts >= PUSH_RETRY_MAX_ATTEMPTS {
            return None;
        }
        let exp = self
            .base
            .saturating_mul(1u32 << self.attempts.min(16))
            .min(PUSH_RETRY_CAP);
        let factor = 0.75 + 0.5 * jitter_unit.clamp(0.0, 1.0);
        Some(exp.mul_f64(factor))
    }

    /// Consume one attempt and return the instant the retry is due.
    fn next_deadline(&mut self) -> Option<tokio::time::Instant> {
        let wait = self.delay(rand::random::<f64>())?;
        self.attempts += 1;
        Some(tokio::time::Instant::now() + wait)
    }

    fn exhausted(&self) -> bool {
        self.attempts >= PUSH_RETRY_MAX_ATTEMPTS
    }

    fn reset(&mut self) {
        self.attempts = 0;
    }
}

/// What the sweep decided about a node the cloud already held.
///
/// Only `Pushed` carries a version to record as synced, and it is the version the
/// CLOUD row holds — recording a local version the cloud never received is
/// precisely what let an offline edit vanish.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReconcileOutcome {
    /// The local edit won and now sits in the cloud at this version.
    Pushed(u64),
    /// The cloud row stands and this device must not overwrite it (a newer remote
    /// edit, a tombstone, or a first-contact id collision). Any superseded local
    /// text has been recorded in the conflict journal; the pull replay delivers the
    /// cloud content, and its apply is what records the sync mark.
    ///
    /// Deliberately carries NO version to record. A yield is not an adoption: the
    /// local row still holds its own content, so stamping
    /// `last_synced_cloud_version` at the cloud version would assert a descent this
    /// device does not have — the same false claim that makes a pull-skip mark
    /// dangerous. `settled_at_local_version` (keyed on the local version at the
    /// decision) is what stops the node being re-probed, not the mark.
    CloudWins,
    /// The cloud row already holds exactly this device's content (text, properties,
    /// type, lifecycle), so there is nothing to write and nothing to set aside. Carries
    /// the cloud version the two were found equal at.
    ///
    /// This is the common outcome of a restart: the local version counter of a row that
    /// was pulled from a peer sits above the version it was recorded synced at (a pull
    /// that lands a node, then edge, mention and ordering writes around it), so the row
    /// reads as unsynced although it never changed. Writing it again would bump the
    /// cloud row's sequence number and make every peer apply an identical row.
    Converged {
        /// The cloud row's version at the comparison.
        cloud_version: u64,
    },
    /// Undecidable this pass (probe failed, row unreadable, or the OCC write
    /// raced). The node stays unsynced so the next sweep retries it.
    Deferred,
    /// The probe or the write hit a fault that may clear (a transport error, a 5xx).
    /// Not settled, so the node is offered again by the next attempt; the caller
    /// schedules one.
    Failed,
}

/// The content verdict of `node` against the cloud's own body, from the content this device
/// last synced (`base`). The body is fingerprinted as a cloud row (the retired person status a
/// legacy row still holds is not content). `None` when both sides hold the same content.
fn cloud_content_verdict(
    base: &str,
    node: &nodespace_core::Node,
    body: &nodespace_sync::push::postgrest::CloudNodeBody,
) -> Option<ContentMerge> {
    let cloud_fp = nodespace_sync::merge::fingerprint_of_cloud_columns(
        &body.node_type,
        &body.content,
        &body.properties,
        &body.lifecycle_status,
    );
    let local_fp = nodespace_sync::merge::fingerprint_of_node(node);
    if nodespace_sync::merge::same_content(&cloud_fp, &local_fp) {
        return None;
    }
    Some(nodespace_sync::merge::merge_content(
        Some(base),
        &local_fp,
        &cloud_fp,
    ))
}

/// Does the probed cloud row hold exactly the content `node` would write: text,
/// properties (as pushed, without the machine-bound ones), type and lifecycle? `false`
/// when the probe carried no content columns.
fn cloud_row_matches(
    cloud: &nodespace_sync::push::postgrest::CloudNodeProbe,
    node: &nodespace_core::Node,
) -> bool {
    let Some(body) = &cloud.body else {
        return false;
    };
    let row = nodespace_sync::migration::push::node_row(node);
    row["content"].as_str() == Some(body.content.as_str())
        && row["properties"] == body.properties
        && node.node_type == body.node_type
        && node.lifecycle_status == body.lifecycle_status
}

/// A push that fails with a class-23 CHECK-constraint violation (e.g. 23514
/// "only the creator may grant admin on open collection") will fail identically
/// on every retry — the daemon can never satisfy it. Distinguish it from a
/// transient error (network / 5xx) and from a recoverable FK-missing (23503,
/// which lands once the parent is pushed) so only the genuinely permanent case
/// is poisoned. 23505 (duplicate) never reaches here — it's `AlreadyPresent`.
///
/// The test is on the typed [`CheckViolation`] the writer builds from the parsed
/// SQLSTATE `code` of the PostgREST body, never on the error text: a body can echo
/// row content or ids, so digits in the text say nothing about the code.
fn is_permanent_push_rejection(err: &anyhow::Error) -> bool {
    err.downcast_ref::<CheckViolation>().is_some()
}

impl PushSweepContext {
    /// Is the pull side behind the cloud: a realtime gap whose replay has not run, or a
    /// live apply that failed and is held for replay.
    async fn pull_is_behind(&self) -> bool {
        let st = self.sync_state.lock().await;
        st.pull_gap().is_some() || st.failed_live_apply_floor().is_some()
    }

    /// Run both sweep passes once and report whether anything is worth another attempt
    /// (a transport fault or a 5xx left work undone). An `Err` (the local store was
    /// unreadable) counts as such: it is as likely to clear as a network fault.
    async fn run_pass(
        &self,
        jwt: &str,
        cancel: &CancellationToken,
        what: &str,
        reconcile_pending: &mut bool,
    ) -> bool {
        let mut retry = false;
        // A removal the live push could not send (offline, a 5xx) is owed durably, and
        // the connect heal is the only other place that sends it: on a session that
        // stays connected this pass is what retries it. That is how a root that was
        // taken out of its collection and nested loses its cloud `member_of` edge when
        // the first delete failed.
        if !*reconcile_pending
            && !self
                .sync_state
                .lock()
                .await
                .pending_member_removals()
                .is_empty()
        {
            *reconcile_pending = true;
        }
        match self.push_unsynced_once(jwt, cancel).await {
            Ok(r) => retry |= r,
            Err(e) => {
                retry = true;
                if !super::note_if_jwt_expired(&self.sync_state, &format!("{e:#}")).await {
                    warn!(error = %e, "unsynced push sweep ({what}) errored — node/edge sync unaffected");
                }
            }
        }
        // Removals made while one side was offline, BEFORE the membership sweep below:
        // that sweep re-sends every local membership, so a membership another device
        // removed in the cloud would otherwise be put straight back. Owed from the
        // connect heal until one reconcile could judge; while it could not (cloud
        // unreadable, answer cut short) the membership sweep is skipped, and the retry
        // timer runs the reconcile again instead of waiting for the next connect.
        // A reconcile that failed recently waits out its backoff (`ReconcileBackoff`): it reads
        // every recorded edge, and a slow database must not be read in full again on every pass
        // and every reconnect. Until then it stays pending and the membership sweep waits.
        let now = tokio::time::Instant::now();
        if *reconcile_pending && !self.reconcile_backoff.lock().await.due(now) {
            retry = true;
            debug!("removal reconcile ({what}) failed recently — it reads the workspace again once its wait is over");
        } else if *reconcile_pending {
            let mut failed = false;
            match self.reconcile_member_of_removals(jwt, cancel).await {
                Ok(done) => {
                    *reconcile_pending = false;
                    // A removal that still could not be sent asks for another pass; the
                    // next one finds it owed and reconciles again.
                    retry |= done.still_owed > 0;
                }
                Err(e) => {
                    retry = true;
                    failed = true;
                    if !super::repeats_open_expiry(&e) {
                        warn!(error = %e, "membership removal reconcile ({what}) errored — membership sweep skipped this pass");
                    }
                }
            }
            // The same for the typed edges, before the sweep offers them: a removal made
            // elsewhere while this device was offline must not be sent back as a new edge.
            if let Err(e) = self.reconcile_typed_edge_removals(jwt, cancel).await {
                retry = true;
                failed = true;
                *reconcile_pending = true;
                warn!(error = %e, "typed edge removal reconcile ({what}) errored — retried after a wait");
            }
            // Links refused at apply are checked against the workspace at the same moments,
            // so one it lost while this device could not hear is no longer listed.
            if let Err(e) = self
                .forget_refused_links_the_workspace_lost(jwt, cancel)
                .await
            {
                warn!(error = %e, "refused link check ({what}) errored — checked again at the next reconnect");
            }
            let mut backoff = self.reconcile_backoff.lock().await;
            if failed {
                backoff.failed(now);
            } else {
                backoff.succeeded();
            }
        }
        // Then converge any secondary memberships the live/event path missed.
        if !*reconcile_pending {
            match self.push_unsynced_memberships_once(jwt, cancel).await {
                Ok(r) => retry |= r,
                Err(e) => {
                    retry = true;
                    warn!(error = %e, "unsynced membership sweep ({what}) errored — sync unaffected");
                }
            }
        }
        // Then the mention edges: they name two nodes, so both are written first.
        match self.push_unsynced_mentions_once(jwt, cancel).await {
            Ok(r) => retry |= r,
            Err(e) => {
                retry = true;
                warn!(error = %e, "unsynced mention sweep ({what}) errored — sync unaffected");
            }
        }
        // And every other kind of edge, for the same reason.
        match self.push_unsynced_typed_edges_once(jwt, cancel).await {
            Ok(r) => retry |= r,
            Err(e) => {
                retry = true;
                warn!(error = %e, "typed edge sweep ({what}) errored — sync unaffected");
            }
        }
        retry
    }

    /// Drive both sweep passes until cancelled. `token_rx`/`events`/`cancel` are
    /// per-invocation, not shared state, so they stay as run() args rather than
    /// context fields.
    ///
    /// Passes run on: the connect heal, a debounced local node-create, an EnableSync
    /// bump, `push_failed` (the live push could not send something), `recovered` (the
    /// realtime channels were re-joined and caught up) and the retry timer. The last is
    /// armed whenever a pass leaves work undone and backs off exponentially with jitter
    /// ([`PushRetryBackoff`]); the live-failure signal only ARMS that timer, so a stream
    /// of failing live pushes cannot run passes back to back.
    async fn run(
        &self,
        token_rx: watch::Receiver<String>,
        mut events: broadcast::Receiver<EventEnvelope>,
        mut enable_sync_rx: watch::Receiver<u64>,
        signals: PushRetrySignals,
        cancel: CancellationToken,
    ) {
        let PushRetrySignals {
            push_failed,
            recovered,
            base,
            min_spacing,
        } = signals;
        let mut backoff = PushRetryBackoff::new(base);
        // When the next retry pass of failed pushes is due; `None` while nothing is owed.
        let mut retry_at: Option<tokio::time::Instant> = None;
        // Children whose parent link could not be pushed yet (the child or its parent
        // is not in the cloud), retried a few times on a timer and then left to the
        // next connect-time heal.
        let mut deferred_children: HashSet<String> = HashSet::new();
        let mut deferred_attempts = 0u32;
        // A workspace-wide check that could not finish (the cloud was unreachable),
        // retried on the same timer.
        let mut full_pending = false;
        // When the next timed retry of `deferred_children` is due.
        let mut heal_retry_at: Option<tokio::time::Instant>;
        // The connect heal's removal reconcile has not judged yet (see `run_pass`).
        let mut reconcile_pending = true;
        // Once per connect, before the first pass: never from `run_pass`, which also runs on
        // every retry-timer pass while `reconcile_pending` stays set.
        self.offer_access_refused_edges_again().await;
        // Connect-time heal: push anything imported while the socket was down. Runs
        // even when sync is disabled (`push_unsynced_once` gates on `sync_enabled`
        // internally and no-ops); the enable-sync arm below re-runs it once the user
        // opts in on this already-live connection.
        {
            let jwt = token_rx.borrow().clone();
            if self
                .run_pass(&jwt, &cancel, "connect heal", &mut reconcile_pending)
                .await
            {
                retry_at = backoff.next_deadline();
            }
            // Then every parent link the cloud lacks, workspace-wide: a bulk import
            // announces each node but no link, so a node pushed live is marked synced
            // without its parent and the passes above never look at it again.
            match self.heal_parent_edges(&jwt, &cancel, None).await {
                Ok(h) => deferred_children = h.deferred,
                Err(e) => {
                    warn!(error = %e, "parent link heal (connect heal) errored — retried shortly");
                    full_pending = true;
                }
            }
            heal_retry_at = next_heal_retry(&deferred_children, full_pending, deferred_attempts);
            // And remember which memberships the cloud now holds: the base the next
            // reconcile judges a removal against.
            if let Err(e) = self.record_synced_memberships(&jwt, &cancel).await {
                warn!(error = %e, "membership base record (connect heal) errored — sync unaffected");
            }
        }
        // Mark the current enable-sync generation seen so the first `changed()` waits
        // for a genuine EnableSync bump, not the initial value.
        enable_sync_rx.borrow_and_update();
        let mut last_pass = tokio::time::Instant::now();
        // Notes a pulled delete removed here that had recorded mention edges, and when
        // they are settled.
        let mut pulled_deleted: HashSet<String> = HashSet::new();
        let mut pulled_flush_at: Option<tokio::time::Instant> = None;

        loop {
            // Wait for a trigger: a local node-create that may have left unsynced
            // descendants, or the user opting into sync on this live connection. The
            // enable-sync kick sweeps immediately; a node-create debounces first.
            let mut immediate = false;
            // Nodes this burst created locally: the candidates for the parent link
            // heal below. `heal_all` when events were missed (then every node is one).
            let mut created: HashSet<String> = std::mem::take(&mut deferred_children);
            let mut heal_all = false;
            let mut from_timer = false;
            let mut from_recovered = false;
            let due = retry_at;
            let timer = async move {
                match due {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                res = enable_sync_rx.changed() => {
                    // Sender dropped ⇒ the service is shutting down; end the sweep.
                    if res.is_err() {
                        return;
                    }
                    immediate = true;
                }
                _ = recovered.notified() => {
                    from_recovered = true;
                    // The cloud is reachable again and the pull side has caught up:
                    // whatever the push side owes goes now, spaced
                    // from the previous pass so a flapping socket cannot spin it.
                    immediate = true;
                    // The channels were re-joined after a break, and a hard delete leaves
                    // no row for the replay to return: a removal made elsewhere while this
                    // device was away is found only by the removal reconcile, so it judges
                    // again, as it does at connect (before the pass offers any edge).
                    reconcile_pending = true;
                    // Not a fresh start: while passes keep failing a flapping socket
                    // must not hold the schedule at its first step. A spent schedule
                    // starts over, since this signal is itself the reason to try.
                    if backoff.exhausted() {
                        backoff.reset();
                    }
                    let spacing = min_spacing;
                    let since = last_pass.elapsed();
                    if since < spacing {
                        tokio::select! {
                            _ = cancel.cancelled() => return,
                            _ = tokio::time::sleep(spacing - since) => {}
                        }
                    }
                }
                _ = push_failed.notified() => {
                    // Arm a retry if none is pending; never sooner than the backoff
                    // already scheduled.
                    if retry_at.is_none() {
                        backoff.reset();
                        retry_at = backoff.next_deadline();
                    }
                    deferred_children = created;
                    continue;
                }
                _ = timer => {
                    from_timer = true;
                    immediate = true;
                }
                ev = events.recv() => match ev {
                    Ok(env) if is_local_node_create(&env) => {
                        created.extend(created_node_id(&env));
                        deferred_attempts = 0;
                    }
                    // A note deleted by a change pulled from the cloud: its mention edges
                    // went with it locally, and nothing else sends their delete. Noted
                    // when it had recorded edges; settled in one batch once the burst is
                    // quiet (or at 100 notes).
                    Ok(env) if is_pulled_node_delete(&env) => {
                        if let DomainEvent::NodeDeleted { id, .. } = &env.event {
                            let has_edges = !self
                                .sync_state
                                .lock()
                                .await
                                .recorded_mention_edges_of(id)
                                .is_empty();
                            if has_edges {
                                pulled_deleted.insert(id.clone());
                                pulled_flush_at.get_or_insert_with(|| {
                                    tokio::time::Instant::now() + UNSYNCED_SWEEP_DEBOUNCE
                                });
                            }
                        }
                        deferred_children = created;
                        if pulled_deleted.len() < 100 {
                            continue;
                        }
                        pulled_flush_at = Some(tokio::time::Instant::now());
                        continue;
                    }
                    Ok(_) => {
                        // Not a trigger: put the retry set back and wait again.
                        deferred_children = created;
                        continue;
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => heal_all = true, // missed events — sweep to be safe
                    Err(broadcast::error::RecvError::Closed) => return,
                },
                _ = tokio::time::sleep_until(pulled_flush_at.unwrap_or_else(tokio::time::Instant::now)), if pulled_flush_at.is_some() => {
                    pulled_flush_at = None;
                    let ids: Vec<String> = pulled_deleted.drain().collect();
                    let jwt = token_rx.borrow().clone();
                    if self.retire_mentions_of_deleted_notes(&jwt, &cancel, &ids).await
                        && retry_at.is_none()
                    {
                        backoff.reset();
                        retry_at = backoff.next_deadline();
                    }
                    deferred_children = created;
                    continue;
                }
                _ = tokio::time::sleep_until(heal_retry_at.unwrap_or_else(tokio::time::Instant::now)), if heal_retry_at.is_some() => {
                    deferred_attempts += 1;
                    immediate = true;
                }
            }
            // Debounce: drain the rest of the burst until the stream is quiet for the
            // window, so a 1000-node import sweeps once, not 1000 times. Skipped for the
            // enable-sync kick — a single deliberate opt-in, not a burst.
            if !immediate {
                loop {
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => return,
                        drained = events.recv() => match drained {
                            Ok(env) => {
                                if is_local_node_create(&env) {
                                    created.extend(created_node_id(&env));
                                }
                                continue;
                            }
                            Err(broadcast::error::RecvError::Lagged(_)) => {
                                heal_all = true;
                                continue;
                            }
                            Err(broadcast::error::RecvError::Closed) => break,
                        },
                        _ = tokio::time::sleep(UNSYNCED_SWEEP_DEBOUNCE) => break,
                    }
                }
            }
            // A retry that fires while the pull side is behind (a realtime gap not yet
            // replayed, a failed live apply) would reconcile stale local edits against
            // cloud rows whose newer content has not arrived, and win the comparison it
            // should lose. The replay's completion raises `recovered`, which runs the
            // pass; this just waits another step.
            if (from_timer || from_recovered) && self.pull_is_behind().await {
                debug!(
                    trigger = if from_timer { "timer" } else { "recovered" },
                    "unsynced push sweep: retry deferred until the pull side has caught up"
                );
                // A `recovered` pass needs no timer: the replay that closes the gap
                // raises the signal again.
                if from_timer {
                    retry_at = backoff.next_deadline();
                }
                deferred_children = created;
                continue;
            }
            let jwt = token_rx.borrow().clone();
            let again = self
                .run_pass(&jwt, &cancel, "trigger", &mut reconcile_pending)
                .await;
            last_pass = tokio::time::Instant::now();
            if again {
                // Still owed: back off (a pass that was itself a retry escalates, a
                // fresh trigger starts from the first step). `None` once the attempts
                // are spent; the next signal or restart starts over.
                // A fresh trigger (a create, an opt-in) starts the schedule only when
                // none is running: during an outage each create must not hold the
                // wait at its first step.
                if !from_timer && !from_recovered && retry_at.is_none() {
                    backoff.reset();
                }
                retry_at = backoff.next_deadline();
            } else {
                backoff.reset();
                retry_at = None;
            }
            // The parent links of whatever this burst created (or an earlier pass
            // could not finish). Nothing to do when no node was created.
            let full = heal_all || full_pending;
            if full || !created.is_empty() {
                let only = (!full).then_some(&created);
                match self.heal_parent_edges(&jwt, &cancel, only).await {
                    Ok(h) => {
                        deferred_children = h.deferred;
                        if full {
                            full_pending = false;
                        }
                    }
                    Err(e) => {
                        warn!(error = %e, "parent link heal errored — retried shortly");
                        deferred_children = created;
                        full_pending = full;
                    }
                }
                heal_retry_at =
                    next_heal_retry(&deferred_children, full_pending, deferred_attempts);
            }
        }
    }

    /// Push the `has_child` link of every node whose parent link the cloud lacks.
    ///
    /// Core's bulk paths (`nodespace import`) emit one `NodeCreated` per node and no
    /// `RelationshipCreated`; a child pushed while the workspace had no
    /// `insert_node_with_parent` (or before it existed) went in as a plain row: the
    /// node lands and is marked synced, and nothing ever sends its link. The passes
    /// that do send links only cover nodes they push themselves in the same pass, so a
    /// node already marked synced never gets one — the workspace shows the imported
    /// notes as flat, parentless roots.
    ///
    /// `only` limits the pass to those nodes (a burst of local creates); `None` checks
    /// every local node, which is the connect-time heal and also repairs links lost
    /// before this pass existed. Only parents with at least one child missing its link
    /// are visited; their links are then written as the sweep writes them (the child's
    /// position among its siblings as `order`, idempotent by the deterministic edge id).
    /// A child or parent the cloud does not hold yet is deferred, not pushed (the
    /// foreign key would refuse it, and one refusal would fail the parent's pass).
    async fn heal_parent_edges(
        &self,
        jwt: &str,
        cancel: &CancellationToken,
        only: Option<&HashSet<String>>,
    ) -> anyhow::Result<ParentEdgeHeal> {
        let mut heal = ParentEdgeHeal::default();
        if !crate::sync_settings::get_sync_enabled(&self.node_service)
            .await
            .map_err(|e| anyhow!(e.to_string()))?
        {
            return Ok(heal);
        }
        let candidates: Vec<nodespace_core::Node> = match only {
            None => self
                .node_service
                .query_nodes(nodespace_sync::built_in_policy::every_local_node())
                .await
                .map_err(|e| anyhow!(e.to_string()))?,
            Some(ids) => {
                let mut nodes = Vec::with_capacity(ids.len());
                for id in ids {
                    if let Some(n) = self
                        .node_service
                        .get_node(id)
                        .await
                        .map_err(|e| anyhow!(e.to_string()))?
                    {
                        nodes.push(n);
                    }
                }
                nodes
            }
        };
        if candidates.is_empty() {
            return Ok(heal);
        }
        let seed = self
            .sync_state
            .lock()
            .await
            .local_seed_person_id()
            .map(str::to_string);
        let built_in = super::bind::built_in_node_ids(
            self.writer.built_in_gate(),
            &self.node_service,
            &candidates,
        )
        .await?;
        let mut local_versions: HashMap<String, u64> = candidates
            .iter()
            .map(|n| (n.id.clone(), n.version.max(0) as u64))
            .collect();
        let mut children: Vec<(String, String)> = Vec::new(); // (child, parent)
        for node in &candidates {
            if cancel.is_cancelled() {
                return Ok(heal);
            }
            if !super::bind::is_pushable(&node.id, seed.as_deref())
                || built_in.contains(&node.id)
                || !self.chat_gate.permits_node(node).await
            {
                continue;
            }
            let Some(parent) = self
                .node_service
                .get_parent(&node.id)
                .await
                .map_err(|e| anyhow!(e.to_string()))?
            else {
                continue;
            };
            if !super::bind::is_pushable(&parent.id, seed.as_deref())
                || !self.chat_gate.permits_node(&parent).await
            {
                continue;
            }
            // An admitted chat nested under a clear (shared) parent locally: its edge to
            // that parent never crosses (the chat is filed only in the private
            // collection), so there is no link to heal. Left in, the cloud would be
            // asked about it and its siblings on every pass, forever.
            if self.chat_gate.admits_chat(node).await && !self.chat_gate.admits_chat(&parent).await
            {
                continue;
            }
            local_versions.insert(parent.id.clone(), parent.version.max(0) as u64);
            children.push((node.id.clone(), parent.id));
        }
        if children.is_empty() {
            return Ok(heal);
        }
        // A node the cloud may not hold yet (never pushed, or edited since) cannot take
        // a link: defer it and its children.
        let unsynced: HashSet<String> = self
            .sync_state
            .lock()
            .await
            .find_unsynced_nodes(&local_versions)
            .into_iter()
            .collect();
        let (ready, waiting): (Vec<_>, Vec<_>) = children
            .into_iter()
            .partition(|(c, p)| !unsynced.contains(c) && !unsynced.contains(p));
        heal.deferred.extend(waiting.into_iter().map(|(c, _)| c));
        if ready.is_empty() {
            return Ok(heal);
        }
        let ready_ids: Vec<String> = ready.iter().map(|(c, _)| c.clone()).collect();
        let linked = self
            .writer
            .children_with_parent_edge(jwt, &ready_ids)
            .await?;
        let mut parents: HashSet<String> = HashSet::new();
        for (child, parent) in &ready {
            if !linked.contains(child) {
                parents.insert(parent.clone());
            }
        }
        if parents.is_empty() {
            return Ok(heal);
        }
        let parents: Vec<String> = parents.into_iter().collect();
        // A parent's pass writes the links of ALL its children, so the siblings the
        // cloud does not hold yet are left out too (the candidates above are only part
        // of them).
        let mut unsynced = unsynced;
        let mut sibling_versions: HashMap<String, u64> = HashMap::new();
        for parent in &parents {
            for child in self
                .node_service
                .get_children(parent)
                .await
                .map_err(|e| anyhow!(e.to_string()))?
            {
                sibling_versions.insert(child.id.clone(), child.version.max(0) as u64);
            }
        }
        unsynced.extend(
            self.sync_state
                .lock()
                .await
                .find_unsynced_nodes(&sibling_versions),
        );
        let limiter = std::sync::Arc::new(tokio::sync::Semaphore::new(PUSH_CONCURRENCY));
        let unsynced = std::sync::Arc::new(unsynced);
        let mut failed_parents: HashSet<String> = HashSet::new();
        for page in parents.chunks(PUSH_PAGE_SIZE) {
            if cancel.is_cancelled() {
                break;
            }
            let ns = self.node_service.clone();
            let writer = self.writer.clone();
            let jwt_owned = jwt.to_string();
            let limiter = limiter.clone();
            let unsynced = unsynced.clone();
            let results: Vec<(String, anyhow::Result<usize>)> =
                futures::stream::iter(page.iter().cloned())
                    .map(move |parent| {
                        let ns = ns.clone();
                        let writer = writer.clone();
                        let jwt = jwt_owned.clone();
                        let limiter = limiter.clone();
                        let unsynced = unsynced.clone();
                        async move {
                            let r = push_children_edges_skipping(
                                &ns, &writer, &jwt, &parent, true, &limiter, &unsynced,
                            )
                            .await;
                            (parent, r)
                        }
                    })
                    .buffer_unordered(PUSH_CONCURRENCY)
                    .collect()
                    .await;
            for (parent, r) in results {
                match r {
                    Ok(n) => heal.pushed += n,
                    Err(e) => {
                        if !super::repeats_open_expiry(&e) {
                            warn!(parent = %parent, error = %e, "parent link heal: edge push errored — retried later");
                        }
                        failed_parents.insert(parent);
                    }
                }
            }
        }
        for (child, parent) in &ready {
            if !linked.contains(child) && failed_parents.contains(parent) {
                heal.deferred.insert(child.clone());
            }
        }
        if heal.pushed > 0 || !heal.deferred.is_empty() {
            info!(
                pushed = heal.pushed,
                deferred = heal.deferred.len(),
                "parent link heal: complete"
            );
        }
        Ok(heal)
    }

    /// One sweep pass: find every local node the cloud may be missing
    /// (`local_version > last_synced`), push it via the atomic node+`member_of`
    /// insert, mark it synced at the version the cloud actually holds, then push
    /// the `has_child` edges for the landed set and their parents. Idempotent —
    /// `mark_synced`/`find_unsynced_nodes` bookkeeping keeps steady-state passes
    /// cheap, so an idle session does no network work. Best-effort: every error is
    /// logged and never stalls node/edge sync.
    ///
    /// The insert is a *try-insert-then-reconcile* upsert, not a blind INSERT. A
    /// node selected here is one this device believes the cloud does not have — but
    /// after an outage that belief is routinely wrong: the row exists and a peer has
    /// advanced it while this device edited its own copy offline. Those inserts come
    /// back `AlreadyPresent`, and treating that as a push is what silently destroyed
    /// the offline edits: the sweep marked the node synced at a local version the
    /// cloud row never received, hiding it from every later sweep while the pull
    /// replay overwrote the local content. Each such node is instead reconciled
    /// against the live cloud row — see [`Self::reconcile_already_present`].
    async fn push_unsynced_once(
        &self,
        jwt: &str,
        cancel: &CancellationToken,
    ) -> anyhow::Result<bool> {
        // Defense in depth: never upload this database's graph unless the user opted in.
        // The GUI flips `sync_enabled` via the first-sync consent modal's EnableSync at
        // consent time (after sign-in); `--auto-signin` sets it at boot. If neither ran,
        // the session exists but consent does not — refuse the full-graph sweep rather
        // than route a fresh install's entire graph into the shared public tenant
        // (ADR-037 open RLS).
        if !crate::sync_settings::get_sync_enabled(&self.node_service)
            .await
            .map_err(|e| anyhow!(e.to_string()))?
        {
            return Ok(false);
        }
        // Set when something this pass could not finish is worth another attempt later
        // (a transport fault or a 5xx). A refusal of the person's access is not one: it
        // is an answer, not a fault, and the status watcher decides what it means.
        let mut retry = false;

        // Re-issue deletes the live push could not send (offline, a 5xx). This has to
        // run BEFORE the unsynced-node scan and outside its early return: a deleted
        // node is gone from the local snapshot, so `find_unsynced_nodes` can never
        // surface it and an empty unsynced set says nothing about outstanding deletes.
        let (_, edges_failed) =
            nodespace_sync::push::supabase::retry_pending_deletes_settling_edges(
                &self.writer,
                jwt,
                &self.sync_state,
                self.conflicts.as_ref(),
                &self.cloud_time,
            )
            .await;
        retry |= edges_failed;
        // A delete the cloud still has not taken stays in the outbox; nothing else would
        // ask again, so the retry schedule has to. That includes a comment or reply waiting
        // behind its parent's delete, and a refused delete whose row could not be read to
        // tell why: both are asked again on the backed-off schedule until they settle.
        // Refused and withheld deletes otherwise leave the outbox.
        if !self.sync_state.lock().await.pending_deletes().is_empty() {
            retry = true;
        }

        // Snapshot local nodes. Symbolic/system scaffolding the UUID-keyed cloud can't
        // hold is skipped (same gate the bulk push uses).
        let mut all = self
            .node_service
            .query_nodes(nodespace_sync::built_in_policy::every_local_node())
            .await
            .map_err(|e| anyhow!(e.to_string()))?;
        // A listing of every node leaves out a chat's messages, so they are read by
        // type; the chat gate below decides which of them may go.
        {
            let listed: HashSet<String> = all.iter().map(|n| n.id.clone()).collect();
            all.extend(
                nodespace_sync::chat_sync::chat_family_nodes(&self.node_service)
                    .await?
                    .into_iter()
                    .filter(|n| !listed.contains(&n.id)),
            );
        }
        // The listing leaves comments out too, so they are read through their links: a
        // comment or reply written before Sync was on, or while the device was offline or
        // signed out, is pushed like any other node, and its link by the typed edge sweep.
        let threads =
            nodespace_sync::built_in_policy::comment_threads_on(&self.node_service, &all).await?;
        all.extend(threads);
        // A delete the push consumer never saw (the event broadcast skipped it) leaves the
        // cloud row live, and the note is gone from this snapshot, so nothing above can
        // find it. The record of what the cloud was seen to hold can: an id it lists that
        // the store no longer has is parked in the outbox, which the next drain sends
        // through the same chat, built-in and access checks as any delete. Whether the
        // store holds an id this snapshot lacks is asked of the store itself, as the drain
        // asks it, so a note the listing cannot show is never read as deleted.
        {
            let present: HashSet<String> = all.iter().map(|n| n.id.clone()).collect();
            let lost = nodespace_sync::push::supabase::park_lost_deletes(
                &self.writer,
                &self.sync_state,
                &present,
                std::time::Instant::now(),
            )
            .await;
            if lost.again {
                retry = true;
            }
        }
        // A member's local seeded person is never pushed (the member binds the
        // workspace person node instead), so it is not a candidate either.
        let seed = self
            .sync_state
            .lock()
            .await
            .local_seed_person_id()
            .map(str::to_string);
        // Core's built-in items (seeded schemas, skills, plays, queries, native tools
        // and their text) are identical on every install and stay on the device.
        let built_in =
            super::bind::built_in_node_ids(self.writer.built_in_gate(), &self.node_service, &all)
                .await?;
        let mut local_versions: HashMap<String, u64> = HashMap::new();
        let mut by_id: HashMap<String, nodespace_core::Node> = HashMap::new();
        let gate = &self.chat_gate;
        for n in all {
            if !super::bind::is_pushable(&n.id, seed.as_deref()) || built_in.contains(&n.id) {
                continue;
            }
            local_versions.insert(n.id.clone(), n.version.max(0) as u64);
            by_id.insert(n.id.clone(), n);
        }

        let mut unsynced = self
            .sync_state
            .lock()
            .await
            .find_unsynced_nodes(&local_versions);
        // Hold back AI chats and whatever sits under one (ADR-085 §3), judged for the
        // unsynced candidates only so the ancestry walk is not repeated for the whole
        // snapshot. The writer refuses these too; filtering here keeps them out of the
        // retry, poison and conflict bookkeeping.
        // Judged even with chat sync on: only a chat created in this database and filed
        // for the member's private collection is a candidate (ADR-085 §5).
        {
            let mut permitted = Vec::with_capacity(unsynced.len());
            for id in unsynced {
                match by_id.get(&id) {
                    Some(node) if !gate.permits_node(node).await => {}
                    _ => permitted.push(id),
                }
            }
            unsynced = permitted;
        }
        // Drop ids already known to be permanently rejected this session so the
        // sweep converges instead of re-pushing the same ~10k rejected nodes on
        // every reconnect (which starves foreground writes on the shared DB
        // connection). Filtering here (not inside the loop) makes the count below
        // reflect real work and turns a fully-poisoned set into an empty no-op.
        let poisoned_snapshot: HashMap<String, u64> = self.poisoned.lock().await.clone();
        let before = unsynced.len();
        unsynced.retain(|id| {
            poisoned_snapshot
                .get(id)
                .is_none_or(|refused_at| local_versions.get(id).is_some_and(|v| v > refused_at))
        });
        let skipped_poisoned = before - unsynced.len();
        // Drop ids this connection already settled, but only while their local
        // version has not moved since. The reconcile records CLOUD versions (or, on
        // a yield, nothing), and `find_unsynced` compares against LOCAL ones, so a
        // settled node routinely reads as unsynced again on the very next trigger —
        // without this it would be re-inserted, re-probed and re-PATCHed on every
        // trigger, ratcheting the cloud version one step per pass and re-appending a
        // superseded edit to the conflict journal each time. Comparing versions
        // rather than membership keeps a genuine NEW local edit sweeping: the sweep
        // is the only backstop for pushes the live event path drops.
        let settled: HashMap<String, u64> = self.settled_at_local_version.lock().await.clone();
        // A note with a parent-edge change still owed to the cloud is offered again
        // whatever its version did: the version says nothing about an edge.
        let owed_edge: HashSet<String> = {
            let st = self.sync_state.lock().await;
            unsynced
                .iter()
                .filter(|id| st.has_pending_move(id))
                .cloned()
                .collect()
        };
        let before_settled = unsynced.len();
        unsynced.retain(|id| {
            owed_edge.contains(id)
                || settled
                    .get(id)
                    .is_none_or(|settled_at| local_versions.get(id).is_some_and(|v| v > settled_at))
        });
        let skipped_settled = before_settled - unsynced.len();
        // Edges that failed on an earlier pass still wait to be sent, whatever the nodes say.
        if unsynced.is_empty() && self.edge_retry.lock().await.is_empty() {
            if skipped_poisoned > 0 || skipped_settled > 0 {
                debug!(
                    skipped_poisoned,
                    skipped_settled,
                    "unsynced push sweep: every unsynced node is permanently rejected or already settled this connection — converged, nothing to push"
                );
            }
            return Ok(retry);
        }
        info!(
            count = unsynced.len(),
            skipped_poisoned, skipped_settled, "unsynced push sweep: pushing cloud-missing nodes"
        );

        // Push nodes first so the edges below find their endpoints present.
        //
        // The pushes are independent, network-bound RPC round-trips, so running them
        // SEQUENTIALLY crawled at a few nodes/sec and a large initial sync took hours.
        // Push each page with bounded CONCURRENCY: the round-trips overlap for
        // ~PUSH_CONCURRENCY× the throughput while EVERY per-node semantic (RLS
        // classification, echo, idempotency, member_of) stays unchanged — this only
        // overlaps the waits, it does not merge the writes. Aggregation stays
        // sequential (order-independent counters), and cancellation is checked between
        // pages. (A true multi-row insert is a further optimization.)
        let mut pushed = 0;
        let mut already_present = 0;
        let mut rls_rejected = 0;
        // Ids whose cloud `nodes` row is present after this pass (freshly inserted
        // or already there). Drives the `has_child` edge sweep below, which only
        // needs the endpoints to exist — independent of whose content won.
        let mut landed: Vec<String> = Vec::new();
        // `(id, sweep_mark, local_version, cloud_version)` marks to record. Kept
        // separate from `landed` because the versions to record are the ones the CLOUD
        // row holds, which equal the local version only for a genuine INSERT.
        // `sweep_mark` goes to `mark_synced` (the OCC base, in local version space),
        // `local_version` to `confirm_local` (the local row version holding the cloud's
        // content) and `cloud_version` to `record_synced_content` (the cloud's own
        // counter, never lowered).
        let mut synced: Vec<(String, u64, u64, u64)> = Vec::new();
        // Ids the cloud already held — reconciled against the live cloud row after
        // the insert pass (below) instead of being recorded as pushed.
        let mut to_reconcile: Vec<String> = Vec::new();
        let mut newly_poisoned: Vec<(String, u64)> = Vec::new();
        let mut converged = 0;

        // A node this device synced before and that reads ahead of its mark again (a
        // restart, most often) has almost always not changed: ask the cloud before
        // writing. The insert below is a write attempt even when it fails, and for a
        // root its "already there" answer is followed by a membership request (create-only,
        // so an edge the cloud holds is left alone) that is still a request per node. Only a row the cloud holds
        // with exactly this device's content is settled here; anything else, and any
        // probe that fails, goes through the insert-and-reconcile path unchanged. First
        // contact (no mark) is not probed ahead: a first sync into an empty workspace
        // would pay one extra request per note.
        {
            let known: Vec<String> = {
                let st = self.sync_state.lock().await;
                unsynced
                    .iter()
                    .filter(|id| {
                        st.get_node_state(id)
                            .is_some_and(|n| n.last_synced_cloud_version > 0)
                    })
                    .cloned()
                    .collect()
            };
            let mut settled_here: HashSet<String> = HashSet::new();
            for page in known.chunks(PUSH_PAGE_SIZE) {
                if cancel.is_cancelled() {
                    return Ok(false);
                }
                let owned: Vec<(String, nodespace_core::Node)> = page
                    .iter()
                    .filter_map(|id| by_id.get(id).map(|node| (id.clone(), node.clone())))
                    .collect();
                let found: Vec<(String, Option<u64>)> = futures::stream::iter(owned)
                    .map(|(id, node)| async move {
                        let v = match self.cloud_holds_content(jwt, &node).await {
                            // The text is the same on both sides, so only the place
                            // can differ; a move left half done sends the node through
                            // the insert-and-reconcile path below instead.
                            Some(probe) => self
                                .settle_equal_content(jwt, &node, &probe)
                                .await
                                .then(|| probe.version.max(0) as u64),
                            None => None,
                        };
                        (id, v)
                    })
                    .buffer_unordered(PUSH_CONCURRENCY)
                    .collect()
                    .await;
                for (id, cloud_version) in found {
                    let Some(cloud_version) = cloud_version else {
                        continue;
                    };
                    converged += 1;
                    let local_v = local_versions.get(&id).copied().unwrap_or(0);
                    self.sync_state.lock().await.mark_converged(&id, local_v);
                    self.settled_at_local_version
                        .lock()
                        .await
                        .insert(id.clone(), local_v);
                    synced.push((
                        id.clone(),
                        nodespace_sync::pull::supabase::synced_mark_version(local_v, cloud_version),
                        local_v,
                        cloud_version,
                    ));
                    // Present in the cloud: its edges still sweep below.
                    landed.push(id.clone());
                    settled_here.insert(id);
                }
                self.record_synced(&mut synced, &mut newly_poisoned, &by_id)
                    .await;
            }
            unsynced.retain(|id| !settled_here.contains(id));
        }

        // A node under a parent goes in with its parent link, so it cannot land before its
        // parent: one pushed in the same page as its parent (the pushes of a page run at
        // once) can find the parent missing. Those are pushed again in a further round,
        // as long as the round before landed something; a round that lands nothing leaves
        // the rest to the next sweep (their parents are not here to push).
        let mut round: Vec<(&String, &nodespace_core::Node)> = unsynced
            .iter()
            .filter_map(|id| by_id.get(id).map(|n| (id, n)))
            .collect();
        loop {
            let mut waiting_for_parent: Vec<(&String, &nodespace_core::Node)> = Vec::new();
            let mut awaited_parents: HashSet<String> = HashSet::new();
            let landed_before = landed.len();
            for page in round.chunks(PUSH_PAGE_SIZE) {
                if cancel.is_cancelled() {
                    return Ok(false);
                }
                // Own the shared handles (cheap Arc-backed writer clone, owned jwt /
                // collection) and `move` them into the mapping closure so it captures
                // nothing borrowed from `self` — each task then clones its own copies, so
                // nothing is borrowed across `buffer_unordered`.
                let writer = self.writer.clone();
                let collection = self.collection.clone();
                let jwt_owned = jwt.to_string();
                let ns_owned = self.node_service.clone();
                // Materialise owned (id, node) pairs before streaming so the stream carries
                // no borrowed lifetimes (avoids a higher-ranked-lifetime inference failure).
                let owned: Vec<(String, nodespace_core::Node)> = page
                    .iter()
                    .map(|(id, n)| ((*id).clone(), (*n).clone()))
                    .collect();
                let outcomes: Vec<(String, anyhow::Result<NodePushOutcome>)> =
                    futures::stream::iter(owned)
                        .map(move |(id, node)| {
                            let writer = writer.clone();
                            let collection = collection.clone();
                            let jwt = jwt_owned.clone();
                            let ns = ns_owned.clone();
                            async move {
                                let outcome = match super::apply::ensure_local_only_chain(
                                    &ns,
                                    &node.node_type,
                                )
                                .await
                                {
                                    Ok(()) => {
                                        push_node(&ns, &writer, &jwt, &node, &collection).await
                                    }
                                    Err(e) => {
                                        Err(anyhow!("localOnly chain of {}: {e}", node.node_type))
                                    }
                                };
                                (id, outcome)
                            }
                        })
                        .buffer_unordered(PUSH_CONCURRENCY)
                        .collect()
                        .await;
                for (id, res) in outcomes {
                    match res {
                        Ok(NodePushOutcome::Pushed) => {
                            pushed += 1;
                            if let Some(c) = &self.conflicts {
                                c.rls_insert_cleared(&id).await;
                            }
                            if let Some(&v) = local_versions.get(&id) {
                                synced.push((id.clone(), v, v, v));
                            }
                            landed.push(id.clone());
                        }
                        // The row was already in cloud and this insert wrote NOTHING to
                        // it (23505). The node is present — so its edges still sweep —
                        // but whether the local content or the cloud content wins is
                        // undecided, so it is NOT marked synced here. Reconciled below.
                        Ok(NodePushOutcome::AlreadyPresent) => {
                            already_present += 1;
                            landed.push(id.clone());
                            to_reconcile.push(id.clone());
                        }
                        // RLS rejected the insert — the node did NOT land. Leave it
                        // unsynced (NOT poisoned) so a later sweep retries if access is
                        // granted mid-session (the shared-workspace flow: an admin adds
                        // this user to a collection). Only the genuinely-permanent CHECK
                        // constraint below is poisoned.
                        Ok(NodePushOutcome::RlsRejected) => {
                            rls_rejected += 1;
                            // The database refused this INSERT: drop the local node like
                            // a lost-access subtree and journal it with cause `rls`
                            // (ADR-096 §7). An inactive identity short-circuits inside.
                            //
                            // Only on a REPEATED refusal, at least the membership poll
                            // later: a first one can be membership that has not propagated
                            // yet (an admin just added this person) or a child inserted
                            // ahead of its collection. The node stays unsynced and a later
                            // sweep retries it. The guard is shared with the live push.
                            //
                            // Never a person node: it is the identity (the owner's seeded
                            // person, ADR-037) and is not content the database can refuse.
                            let is_person = by_id.get(&id).is_some_and(|n| {
                                nodespace_sync::node_kinds::is_person(&n.node_type)
                            });
                            let repeated = match &self.conflicts {
                                Some(c) if !is_person => c.rls_insert_may_drop(&id).await,
                                _ => false,
                            };
                            if let (true, Some(conflicts), Some(node)) =
                                (repeated, &self.conflicts, by_id.get(&id))
                            {
                                let edit = SupersededEdit::new(id.clone(), ConflictCause::Rls)
                                    .losing(
                                        Some(node.content.clone()),
                                        Some(node.properties.clone()),
                                        Some(node.modified_at),
                                    );
                                conflicts
                                    .resolve_at_stamped(
                                        edit,
                                        LocalAction::DropLocal,
                                        Some(node.version),
                                        Some(node.created_at),
                                    )
                                    .await;
                            }
                        }
                        // Its parent is not in the workspace yet (pushed in this same page, or
                        // earlier in this round): offered again in the next round.
                        Err(e) if e.downcast_ref::<ParentNotInCloud>().is_some() => {
                            debug!(node = %id, error = %e, "unsynced push sweep: waits for its parent");
                            if let Some(waiting) = e.downcast_ref::<ParentNotInCloud>() {
                                awaited_parents.insert(waiting.parent.clone());
                            }
                            if let Some(pair) = by_id.get_key_value(&id) {
                                waiting_for_parent.push(pair);
                            }
                        }
                        Err(e) if is_permanent_push_rejection(&e) => {
                            warn!(node = %id, error = %e, "unsynced push sweep: permanent rejection — poisoned for this session");
                            newly_poisoned
                                .push((id.clone(), local_versions.get(&id).copied().unwrap_or(0)));
                        }
                        Err(e) => {
                            retry = true;
                            if !super::note_if_jwt_expired(&self.sync_state, &format!("{e:#}"))
                                .await
                            {
                                warn!(node = %id, error = %e, "unsynced push sweep: node push errored — retry next sweep");
                            }
                        }
                    }
                }
                // Persist this page's marks before looking at the cancellation flag
                // again. Holding them to the end of the sweep meant a cancellation threw
                // away the record of writes that had ALREADY landed in the cloud — and
                // the next sweep would then re-probe those rows against a stale base,
                // read this device's own write as a foreign edit, and file the user's
                // current text as superseded.
                self.record_synced(&mut synced, &mut newly_poisoned, &by_id)
                    .await;
            }
            if waiting_for_parent.is_empty() {
                break;
            }
            if landed.len() == landed_before {
                // A parent the cloud permanently refused will not land on a retry, so a
                // child waiting only on such parents does not keep the retry timer
                // running (it is offered again with the next sweep, like the parent).
                let poisoned = self.poisoned.lock().await;
                if awaited_parents.iter().any(|p| !poisoned.contains_key(p)) {
                    retry = true;
                }
                warn!(
                    count = waiting_for_parent.len(),
                    "unsynced push sweep: notes wait for a parent that is not in the workspace — retry next sweep"
                );
                break;
            }
            round = waiting_for_parent;
        }

        // Reconcile every node the cloud already held. Empty on a first sync into a
        // fresh tenant and small in steady state, but a device reconnecting after a
        // long outage brings back one entry per node it edited — so this gets the
        // same bounded-concurrency, page-at-a-time treatment as the insert pass
        // above, for the same reason: each reconcile is an independent probe plus at
        // most one OCC update, and running them one at a time would turn a
        // reconnect into a crawl. Per-node semantics are untouched; only the network
        // waits overlap.
        let mut reconcile_pushed = 0;
        let mut cloud_won = 0;
        let mut deferred = 0;
        let mut failed = 0;
        for page in to_reconcile.chunks(PUSH_PAGE_SIZE) {
            if cancel.is_cancelled() {
                return Ok(false);
            }
            // Materialise owned pairs before streaming, for the same reason the
            // insert pass does: a stream item borrowed from `by_id` trips the
            // higher-ranked-lifetime inference on `buffer_unordered`.
            let owned: Vec<(String, nodespace_core::Node)> = page
                .iter()
                .filter_map(|id| by_id.get(id).map(|node| (id.clone(), node.clone())))
                .collect();
            let outcomes: Vec<(String, ReconcileOutcome)> = futures::stream::iter(owned)
                .map(|(id, node)| async move {
                    let outcome = self.reconcile_already_present(jwt, &node).await;
                    (id, outcome)
                })
                .buffer_unordered(PUSH_CONCURRENCY)
                .collect()
                .await;
            for (id, outcome) in outcomes {
                match outcome {
                    // Written. The two counters are independent, so both are recorded:
                    // the sync mark as the lower of the cloud version the row now holds and
                    // the LOCAL version this pass pushed, and the pushed local version as
                    // settled for this session and confirmed. The cloud lands at
                    // `cloud + 1`, which for a device that edited through a long outage is
                    // still far below its local counter; without the settled local version
                    // the next trigger would re-push identical content. A cloud row ahead
                    // of the local counter must not set the mark above the local version,
                    // or the person's next edits are not offered to the sweep again.
                    ReconcileOutcome::Pushed(v) => {
                        reconcile_pushed += 1;
                        if let Some(&local_v) = local_versions.get(&id) {
                            self.settled_at_local_version
                                .lock()
                                .await
                                .insert(id.clone(), local_v);
                        }
                        // The mark is the lower of the two counters (below); the confirmed
                        // version is the LOCAL snapshot that was pushed.
                        let local_v = local_versions.get(&id).copied().unwrap_or(0);
                        // The cloud held this note and now holds this device's text: an
                        // edit pushed here, kept on this device (#793).
                        if let Some(node) = by_id.get(&id) {
                            let fingerprint = nodespace_sync::merge::fingerprint_of_node(node);
                            let mut st = self.sync_state.lock().await;
                            // Only a text edit; the synced base is read before this sweep
                            // records the push as the new one.
                            if st.text_differs_from_synced(&id, &fingerprint) {
                                st.record_pushed_edit(&id, &node.content, &fingerprint, v);
                            }
                        }
                        // The sweep mark is the lower of the two counters, as a pull and
                        // a found-equal row record it: a cloud row that was ahead of the
                        // local counter (a built-in root whose workspace row went through
                        // more versions than this device's) would otherwise mark the node
                        // above its local version, and the person's next edits would not
                        // be offered again until the local counter caught up.
                        synced.push((
                            id,
                            nodespace_sync::pull::supabase::synced_mark_version(local_v, v),
                            local_v,
                            v,
                        ));
                    }
                    // The cloud row stands. Record the local version it was yielded
                    // AT so the node stops being re-probed on every trigger, and
                    // record NO sync mark: this device did NOT adopt the cloud row,
                    // and claiming otherwise is what would later read as evidence
                    // that a local write may be rebased onto it. The pull replay's
                    // apply is what marks this node, once it actually lands. The one
                    // exception is a built-in root at first contact, whose base the
                    // reconcile itself records (`record_first_contact_base`).
                    ReconcileOutcome::CloudWins => {
                        cloud_won += 1;
                        if let Some(&local_v) = local_versions.get(&id) {
                            self.settled_at_local_version
                                .lock()
                                .await
                                .insert(id, local_v);
                        }
                    }
                    // The cloud already holds this content. Record that the device's row
                    // equals the cloud's at its CURRENT local version, so a restart does
                    // not probe it again (`mark_converged`), and the sync mark in local
                    // version space (the lower of the two counters, as a pull records it:
                    // it is also the OCC base against the cloud's counter, so it must not
                    // rise above the cloud version it was found equal at).
                    ReconcileOutcome::Converged { cloud_version } => {
                        converged += 1;
                        let local_v = local_versions.get(&id).copied().unwrap_or(0);
                        self.sync_state.lock().await.mark_converged(&id, local_v);
                        self.settled_at_local_version
                            .lock()
                            .await
                            .insert(id.clone(), local_v);
                        synced.push((
                            id,
                            nodespace_sync::pull::supabase::synced_mark_version(
                                local_v,
                                cloud_version,
                            ),
                            local_v,
                            cloud_version,
                        ));
                    }
                    // A transport fault or 5xx while probing or writing. Unlike a deferral
                    // it is NOT recorded as settled: the node must be picked up again
                    // on the next attempt, with no new local edit to re-arm it.
                    ReconcileOutcome::Failed => {
                        retry = true;
                        failed += 1;
                    }
                    // Undecidable this pass. Record the local version it was
                    // undecidable AT, so the node stops being re-probed on every
                    // trigger but starts again the moment a real local edit lands.
                    ReconcileOutcome::Deferred => {
                        deferred += 1;
                        if let Some(&local_v) = local_versions.get(&id) {
                            self.settled_at_local_version
                                .lock()
                                .await
                                .insert(id, local_v);
                        }
                    }
                }
            }
            self.record_synced(&mut synced, &mut newly_poisoned, &by_id)
                .await;
        }

        // Push has_child edges. A landed child's parent→child edge is owned by the
        // PARENT (which may already be synced and thus not in `landed`), so sweep edges
        // for the landed set ∪ their parents. Idempotent via the deterministic edge id
        // (a 23505 / zero-row result is a no-op).
        let landed_set: HashSet<String> = landed.iter().cloned().collect();
        let mut edge_parents: std::collections::HashSet<String> = landed_set.clone();
        for id in &landed {
            if let Ok(Some(parent)) = self.node_service.get_parent(id).await {
                edge_parents.insert(parent.id);
            }
        }
        // An edge belongs to its parent, and the cloud refuses it (a foreign key) while
        // the parent row is missing. A parent this device will not send, or that the
        // cloud permanently refused, never gets a row, so its children's edges can
        // only fail and be retried for ever: leave them out. A parent that is simply
        // already in the cloud (synced earlier) is not a candidate here and stays.
        let mut edge_parents: Vec<String> = {
            let poisoned = self.poisoned.lock().await;
            let st = self.sync_state.lock().await;
            edge_parents
                .into_iter()
                .filter(|p| {
                    landed_set.contains(p)
                        || (by_id.contains_key(p)
                            && (!poisoned.contains_key(p)
                                || st
                                    .get_node_state(p)
                                    .is_some_and(|n| n.last_synced_cloud_version > 0)))
                })
                .collect()
        };
        // Parents whose edge push failed on an earlier pass are tried again: their nodes
        // are synced by now, so nothing above names them. One no longer held here has
        // nothing left to send.
        {
            let mut retrying = self.edge_retry.lock().await;
            let mut gone = Vec::new();
            for parent in retrying.keys() {
                if edge_parents.contains(parent) {
                    continue;
                }
                match self.node_service.get_node(parent).await {
                    Ok(Some(_)) => edge_parents.push(parent.clone()),
                    Ok(None) => gone.push(parent.clone()),
                    Err(_) => {}
                }
            }
            for parent in gone {
                retrying.remove(&parent);
            }
        }
        // Nodes a pull landed over local changes (a move not yet pushed) are flagged so
        // this sweep visits them; the edge pass below settles their parent edge, then
        // the flag goes. A node with no parent has no edge to settle.
        // Flagged notes whose edge pass is over and whose parent the cloud may still not show.
        let mut awaiting: Vec<String> = Vec::new();
        let mut pending_by_parent: HashMap<String, Vec<String>> = HashMap::new();
        let mut pending_rootless: Vec<String> = Vec::new();
        {
            let flagged: Vec<String> = {
                let st = self.sync_state.lock().await;
                landed
                    .iter()
                    .filter(|id| st.has_pending_move(id))
                    .cloned()
                    .collect()
            };
            for id in flagged {
                match self.node_service.get_parent(&id).await {
                    Ok(Some(parent)) => pending_by_parent.entry(parent.id).or_default().push(id),
                    Ok(None) => pending_rootless.push(id),
                    // Unreadable: the flag stays for the next sweep.
                    Err(_) => {}
                }
            }
        }
        let mut edges = 0;
        // Same bounded-concurrency treatment as the node push above — parents
        // pushed concurrently. Each parent also fans its children out, so ONE
        // semaphore is shared across every parent (all pages) to bound the TOTAL
        // in-flight edge requests at `PUSH_CONCURRENCY` instead of letting the two
        // levels multiply.
        let edge_limiter = std::sync::Arc::new(tokio::sync::Semaphore::new(PUSH_CONCURRENCY));
        for page in edge_parents.chunks(PUSH_PAGE_SIZE) {
            if cancel.is_cancelled() {
                return Ok(false);
            }
            let ns = self.node_service.clone();
            let writer = self.writer.clone();
            let jwt_owned = jwt.to_string();
            let limiter = edge_limiter.clone();
            let results: Vec<(String, anyhow::Result<usize>)> =
                futures::stream::iter(page.iter().cloned())
                    .map(move |parent| {
                        let ns = ns.clone();
                        let writer = writer.clone();
                        let jwt = jwt_owned.clone();
                        let limiter = limiter.clone();
                        async move {
                            // `true`: an offline move with no accompanying edit
                            // never enters `unsynced`/reconcile, so this pass is
                            // the only backstop that ever retires its stale cloud
                            // parent edge.
                            let r = push_children_edges_limited(
                                &ns, &writer, &jwt, &parent, true, &limiter,
                            )
                            .await;
                            (parent, r)
                        }
                    })
                    .buffer_unordered(PUSH_CONCURRENCY)
                    .collect()
                    .await;
            for (parent, r) in results {
                match r {
                    Ok(n) => {
                        edges += n;
                        if self.edge_retry.lock().await.remove(&parent).is_some() && n > 0 {
                            info!(parent = %parent, edges = n, "unsynced push sweep: edge landed after retry");
                        }
                        if let Some(children) = pending_by_parent.get(&parent) {
                            let settled = self
                                .cloud_parent_is(jwt, children, Some(parent.as_str()))
                                .await;
                            self.clear_owed_edges(&settled, Some(parent.as_str())).await;
                            // Edge answered, parent not shown yet: worth another attempt.
                            awaiting.extend(children.iter().cloned());
                        }
                    }
                    // The cloud has no row for the parent (a foreign key): a new try
                    // cannot change that. The parent's own landing pushes its edges,
                    // so this is not a reason to keep the sweep retrying.
                    Err(e) if e.downcast_ref::<FkViolation>().is_some() => {
                        self.edge_retry.lock().await.remove(&parent);
                        warn!(parent = %parent, error = %e, "unsynced push sweep: edge push refused, the parent is not in the cloud; not retried")
                    }
                    Err(e) => {
                        let text = format!("{e:#}");
                        // A refusal for an expired sign-in says nothing about the edge: it
                        // does not use up an attempt, and it is logged once per expiry.
                        let expired = nodespace_sync::auth::says_jwt_expired(&text);
                        let keep = {
                            let mut retrying = self.edge_retry.lock().await;
                            if expired {
                                retrying.entry(parent.clone()).or_insert(0);
                                true
                            } else {
                                note_edge_retry_failure(&mut retrying, &parent)
                            }
                        };
                        if keep {
                            retry = true;
                            if !(expired && super::repeats_open_expiry(&text)) {
                                warn!(parent = %parent, error = %text, "unsynced push sweep: edge push errored — sent again on the next pass")
                            }
                        } else {
                            warn!(
                                parent = %parent,
                                attempts = EDGE_RETRY_MAX_ATTEMPTS,
                                "unsynced push sweep: edge push failed again and again — no longer retried; a later sweep or a change to the edge sends it again"
                            )
                        }
                    }
                }
            }
        }
        if !pending_rootless.is_empty() {
            let settled = self.cloud_parent_is(jwt, &pending_rootless, None).await;
            self.clear_owed_edges(&settled, None).await;
            awaiting.extend(pending_rootless.iter().cloned());
        }
        // Not done here: a note moved between the top level and a parent also changes its
        // `member_of` edge in the cloud (nesting drops it, promoting files the note into
        // its landing collection). That reconcile belongs at this point, for the notes in
        // `owed_edge` whose parent edge has just been settled above.
        //
        // A parent-edge change whose edge the cloud answered but whose parent it does not
        // show yet (a fault inside the move repair does not surface as an error of its
        // own): try again on the retry timer. The timer is bounded, so an edge the cloud
        // keeps refusing costs a limited number of attempts, not a loop. A flagged note
        // that never reached the edge pass (its parent is not in the cloud, which a retry
        // cannot change) is not waited for here.
        {
            let st = self.sync_state.lock().await;
            if awaiting.iter().any(|id| st.has_pending_move(id)) {
                retry = true;
            }
        }

        info!(
            pushed,
            already_present,
            reconcile_pushed,
            converged,
            cloud_won,
            deferred,
            failed,
            rls_rejected,
            edges,
            retry,
            "unsynced push sweep: complete"
        );
        Ok(retry)
    }

    /// Drain a page's accumulated sync marks and poison entries into the durable
    /// state. Called at the end of every page rather than once per sweep, because
    /// the sweep can return at any page boundary on cancellation and marks held in
    /// memory describe writes that already reached the cloud — losing them is worse
    /// than the extra flush, since the next sweep would then reason from a base it
    /// knows to be stale. `mark_synced` is monotonic, so re-recording is harmless.
    async fn record_synced(
        &self,
        synced: &mut Vec<(String, u64, u64, u64)>,
        poisoned: &mut Vec<(String, u64)>,
        nodes: &HashMap<String, nodespace_core::Node>,
    ) {
        if !poisoned.is_empty() {
            let mut p = self.poisoned.lock().await;
            for (id, refused_at) in poisoned.drain(..) {
                p.insert(id, refused_at);
            }
        }
        if synced.is_empty() {
            return;
        }
        {
            // A note the cloud now holds is no longer refused: forget the park.
            let mut p = self.poisoned.lock().await;
            for (id, ..) in synced.iter() {
                p.remove(id);
            }
        }
        let mut st = self.sync_state.lock().await;
        for (id, v, local_v, cloud_v) in synced.drain(..) {
            st.mark_synced(&id, v);
            st.confirm_local(&id, local_v);
            // Every entry is a node whose content the cloud now holds exactly (pushed,
            // or found equal): the base of the field-wise merge.
            if let Some(node) = nodes.get(&id) {
                st.record_synced_content(
                    &id,
                    nodespace_sync::merge::fingerprint_of_node(node),
                    cloud_v,
                );
            }
        }
        if let Err(e) = st.save() {
            warn!(error = %e, "unsynced push sweep: state save failed");
        }
    }

    /// The cloud version of this node's row when the cloud holds it live with exactly
    /// the content the device holds; `None` for anything else, including a failed
    /// probe (the caller then takes the ordinary insert-and-reconcile path).
    async fn cloud_holds_content(
        &self,
        jwt: &str,
        node: &nodespace_core::Node,
    ) -> Option<nodespace_sync::push::postgrest::CloudNodeProbe> {
        let cloud = match self.writer.probe_node_with_content(jwt, &node.id).await {
            Ok(Some(c)) => c,
            Ok(None) => return None,
            Err(e) => {
                debug!(node = %node.id, error = %e, "unsynced push sweep: pre-insert probe failed — taking the insert path");
                return None;
            }
        };
        (!cloud.is_deleted && cloud_row_matches(&cloud, node)).then_some(cloud)
    }

    /// The cloud holds this node's exact text. When a write this device has not seen
    /// took the row past its sync point (a peer's move bumps the row too), only the
    /// PLACE can differ: a move made here that lost to a newer one is journaled, and
    /// one that won is pushed. Nothing to do when nobody else wrote the row. `false`
    /// when a move was left half done (a stale parent edge may remain).
    async fn settle_equal_content(
        &self,
        jwt: &str,
        node: &nodespace_core::Node,
        cloud: &nodespace_sync::push::postgrest::CloudNodeProbe,
    ) -> bool {
        // The cloud's own version of the row last synced (exact, not the sweep mark
        // that is lowered into local version space). Unknown = no evidence of a write
        // this device has not seen.
        let synced = self
            .sync_state
            .lock()
            .await
            .get_node_state(&node.id)
            .map_or(0, |s| s.synced_cloud_version);
        // No evidence of another device's write, and no parent-edge change of our own
        // left unsent: only the text was compared and it is equal.
        let owed_edge = self.sync_state.lock().await.has_pending_move(&node.id);
        if !owed_edge && (synced == 0 || (cloud.version.max(0) as u64) <= synced) {
            return true;
        }
        let local_parent = self.local_parent(&node.id).await;
        let local_edge_modified_at = self.local_parent_edge_modified_at(&node.id).await;
        self.settle_structure(jwt, node, cloud, &local_parent, local_edge_modified_at)
            .await
    }

    /// Reconcile one node whose atomic insert came back
    /// [`NodePushOutcome::AlreadyPresent`]: the cloud holds a row under this id
    /// that this push did not write. Decides which side's content the cloud keeps,
    /// under the same ADR-026 rules the live push path applies to an OCC miss.
    ///
    /// The OCC base is this device's `last_synced_cloud_version`, and `0` (never
    /// synced from here) is the load-bearing case, not a degenerate one: a fresh
    /// install regenerates scaffolding — today's date page, core-schema slugs —
    /// under ids a peer's tenant already holds, all stamped with a `modified_at`
    /// of *now*. Those local rows never descended from the cloud rows, so LWW does
    /// not apply to them; running it would let a brand-new empty date page, being
    /// the "newer" write, clobber a peer's day of notes. First contact therefore
    /// always yields to the cloud, and only a node this device previously synced —
    /// i.e. one whose local version genuinely diverged from a known cloud base —
    /// is eligible to win.
    async fn reconcile_already_present(
        &self,
        jwt: &str,
        node: &nodespace_core::Node,
    ) -> ReconcileOutcome {
        let id = node.id.as_str();
        let cloud = match self.writer.probe_node_with_content(jwt, id).await {
            Ok(Some(c)) => c,
            // The insert said the row exists but the probe cannot see it: it was
            // hard-deleted in between, or it is RLS-hidden from this user. Neither
            // is decidable here — leave the node unsynced for the next sweep rather
            // than guess.
            Ok(None) => {
                warn!(node = %id, "unsynced push sweep: cloud row present on insert but not readable — deferring");
                return ReconcileOutcome::Deferred;
            }
            Err(e) => {
                warn!(node = %id, error = %e, "unsynced push sweep: cloud probe failed — deferring");
                return ReconcileOutcome::Failed;
            }
        };
        let cloud_v = cloud_version_for_echo(cloud.version, id);
        let cloud_modified_at = self
            .cloud_time
            .get_for_version(id, cloud.version)
            .unwrap_or(cloud.modified_at);
        let base = self
            .sync_state
            .lock()
            .await
            .get_node_state(id)
            .map_or(0, |s| s.last_synced_cloud_version);

        // Delete-wins (ADR-042): a tombstoned cloud row is never overwritten, and
        // never resurrected by a pending local edit. No snapshot here — the pull
        // path's tombstone branch preserves the local text unconditionally when it
        // applies the delete, so recording one now would only duplicate it.
        // The pull path will not deliver this tombstone again once its cursor is past it,
        // so the removal is held for the catch-up cycle, which applies it as a pulled
        // tombstone is applied (journaling the unsaved text first).
        if cloud.is_deleted {
            debug!(node = %id, "unsynced push sweep: cloud row is a tombstone — delete wins, holding the local copy's removal for the catch-up");
            let mut st = self.sync_state.lock().await;
            st.hold_tombstone(id);
            if let Err(e) = st.save() {
                warn!(node = %id, error = %e, "unsynced push sweep: could not persist the held tombstone");
            }
            drop(st);
            self.catch_up.notify_one();
            return ReconcileOutcome::CloudWins;
        }
        // The cloud already holds exactly what this device holds: nothing to write, and
        // no local text to set aside (the "edit" being compared is the cloud's own).
        // Checked before every branch below, so a row that was only ever pulled never
        // reaches the write, the first-contact snapshot or the resolver.
        if cloud_row_matches(&cloud, node) {
            if !self.settle_equal_content(jwt, node, &cloud).await {
                debug!(node = %id, "unsynced push sweep: the text matches but a move did not finish (a stale parent edge may remain) — deferring so the stale-edge backstop keeps a chance to retire it");
                return ReconcileOutcome::Deferred;
            }
            debug!(node = %id, cloud_version = cloud.version, "unsynced push sweep: the cloud row already holds this content — nothing to write");
            return ReconcileOutcome::Converged {
                cloud_version: cloud.version.max(0) as u64,
            };
        }
        if base == 0 {
            debug!(
                node = %id,
                cloud_version = cloud.version,
                "unsynced push sweep: cloud already holds this id and this device never synced it — adopting the cloud row"
            );
            // Untouched scaffolding (still at its creation version) carries nothing
            // worth keeping — the cloud row about to arrive holds the real content.
            // A row edited locally since creation does, and the pull replay cannot
            // preserve it either (its snapshot needs a version tie a never-synced
            // node has no reason to hit), so record it before yielding.
            if node.version > 1 {
                self.snapshot_superseded_edit(node, cloud.version, cloud_modified_at);
            }
            // A built-in root (a seeded item, a core schema) is one the person edits on a
            // device that was bound to the workspace's own copy of it: the workspace's row
            // is now seen, and recording it as the base makes the person's next edit an
            // ordinary push at the workspace's version + 1. Without it every later edit
            // meets this same first-contact guard and yields again, and nothing the
            // person types in the root ever reaches the workspace. Any other node keeps the
            // guard: a regenerated scaffold row never descended from the workspace's row.
            if nodespace_sync::built_in_policy::is_built_in_root(node) {
                if let Some(body) = &cloud.body {
                    let local_v = node.version.max(0) as u64;
                    let cloud_v = cloud.version.max(0) as u64;
                    let fingerprint = nodespace_sync::merge::fingerprint_of_cloud_columns(
                        &body.node_type,
                        &body.content,
                        &body.properties,
                        &body.lifecycle_status,
                    );
                    let mut st = self.sync_state.lock().await;
                    st.record_first_contact_base(
                        id,
                        nodespace_sync::pull::supabase::synced_mark_version(local_v, cloud_v),
                        local_v,
                        fingerprint,
                        cloud_v,
                    );
                    if let Err(e) = st.save() {
                        warn!(node = %id, error = %e, "unsynced push sweep: could not persist the base recorded for a built-in root");
                    }
                }
            }
            return ReconcileOutcome::CloudWins;
        }

        let local_parent = self.local_parent(id).await;
        let local_edge_modified_at = self.local_parent_edge_modified_at(id).await;
        let local = NodeVersionInfo {
            node_id: id.to_string(),
            version: node.version.max(0) as u64,
            modified_at: node.modified_at,
            is_deleted: false, // a swept local node is live; trashing rides lifecycle_status
            parent_id: match &local_parent {
                LocalParent::Under(parent) => Some(parent.clone()),
                LocalParent::Root | LocalParent::Unknown => None,
            },
        };
        let cloud_info = NodeVersionInfo {
            node_id: id.to_string(),
            version: cloud_v,
            modified_at: cloud_modified_at,
            is_deleted: false,
            parent_id: cloud.parent_id.clone(),
        };
        // Content and place are merged separately (see `nodespace_sync::merge`): a move
        // and a text edit made apart touch different fields and both stand. Only a
        // cloud row taken past the base by a write this device has not seen, against a
        // local row that is also past it, is such a case.
        let content_merge = if cloud_v > base && local.version > base {
            self.content_merge(id, node, &cloud).await
        } else {
            None
        };
        // This device edited no text since it last synced: the cloud's text stands,
        // whatever the clocks say, and nothing is lost.
        if content_merge == Some(ContentMerge::TakeCloud) {
            return self
                .take_cloud_content(jwt, node, &cloud, &local_parent, local_edge_modified_at)
                .await;
        }
        let resolution = if content_merge == Some(ContentMerge::PushLocal) {
            // Only this device edited the text (the cloud still holds what it last
            // synced): its text stands whatever the clocks say.
            ResolutionOutcome::PushMerged {
                target_version: cloud_v,
            }
        } else {
            ConflictResolver::detect_and_resolve(&local, &cloud_info, base)
        };
        match resolution {
            ResolutionOutcome::CloudWins { reason } => {
                // Single-writer self-echo guard, same as the live push path's. The
                // LWW tie-break reads the cloud side through `CloudTimeCache`, whose
                // entries are Postgres commit timestamps — always strictly newer
                // than the `modified_at` we sent. So a cloud row that is OUR OWN
                // recent write always "wins", and without this guard the user's own
                // current text would be filed as a superseded edit.
                if self.echo.is_own_cloud_write(id, cloud_v) {
                    debug!(node = %id, cloud_version = cloud.version, "unsynced push sweep: cloud row is this device's own write — not a conflict");
                    return ReconcileOutcome::CloudWins;
                }
                warn!(node = %id, %reason, "unsynced push sweep: a newer remote edit wins — the local edit is superseded");
                self.snapshot_superseded_edit(node, cloud.version, cloud_modified_at);
                // The text lost; the place is a separate question. A move made here
                // after the cloud's parent edge was written still stands.
                self.settle_structure(jwt, node, &cloud, &local_parent, local_edge_modified_at)
                    .await;
                return ReconcileOutcome::CloudWins;
            }
            // A proven conflict the local edit won: both sides moved past a base the
            // cloud also passed, so the two rows demonstrably share that ancestor and
            // rebasing the local content onto the cloud version is sound. Whether the
            // PLACE follows is decided after the write, from the parent edges.
            ResolutionOutcome::PushMerged { .. } => {}
            // `NoConflict` means neither side moved past `base`. Reaching here with a
            // local snapshot that IS past `base` therefore pins the cloud at or below
            // `base`, and both of those are writable — but only because every writer
            // of `base` now backs it:
            //
            //  - the cloud sits BELOW `base` — it demonstrably holds an earlier write
            //    of ours; a plain catch-up.
            //  - the cloud sits AT `base` — a plain offline fast-forward. `base` is
            //    recorded only when this device's row and the cloud row held the same
            //    content at that cloud version: a confirmed push, or a pull apply that
            //    actually landed (or was recognised as this device's own echo). The
            //    pull no longer marks a row whose upsert the stale/LWW gate declined,
            //    and a sweep that YIELDS to the cloud records no mark either (except
            //    for a built-in root at first contact, whose replaced workspace text
            //    is saved on this device when the write lands) — so a
            //    fresh install that regenerates a deterministic id onto a peer's row
            //    arrives with `base == 0` and is caught by the first-contact guard
            //    above, not by an unearned sync point.
            //
            // That invariant is the whole safety argument for writing here; anything
            // that starts stamping `last_synced_cloud_version` without holding the
            // corresponding content re-arms the id-collision hazard.
            ResolutionOutcome::NoConflict => {
                if local.version <= base {
                    // The snapshot this pass is working from predates a write that
                    // has already landed (the live push got there first), so there
                    // is no local divergence to defend — and writing would put stale
                    // content over the newer row.
                    debug!(node = %id, "unsynced push sweep: local snapshot no longer ahead of the recorded sync — nothing to rebase");
                    return ReconcileOutcome::Deferred;
                }
                debug!(node = %id, base, cloud_version = cloud.version, "unsynced push sweep: no divergence past the recorded sync point — fast-forwarding the cloud row");

                // This branch is reachable whether THIS device moved the node
                // offline or a PEER did: `detect` never inspects `parent_id` once
                // `cloud.version <= base`, so a cloud row that simply hasn't caught up
                // to a peer's move looks the same as one this device is about to
                // fast-forward with its own. Guessing "this device moved it" when a
                // peer did would silently revert the peer's move, so the place is
                // decided after the write from the parent edges' own times only (see
                // `settle_structure`): a strictly newer local edge moves the cloud's, a
                // tie or missing evidence leaves both for the relationship replay.
            }
        }

        // Rebase the local content onto the version the cloud actually holds. A miss
        // (the cloud moved between probe and write) is left unsynced for the next
        // sweep instead of being papered over.
        //
        // Strictly `cloud + 1`: the local and cloud counters are independent
        // (pull-apply bumps the local version by one, it never adopts the cloud's),
        // so carrying a local counter that ran far ahead during an outage into the
        // cloud column would leave every peer marked synced at a version its own
        // local counter needs many edits to reach — blinding their sweep on exactly
        // the nodes that are being contested.
        let rebased_version = cloud.version.saturating_add(1);
        // A built-in root yielded at first contact and not confirmed since: the device's
        // row never held the workspace's text, so this write replaces text the person has
        // not seen. It is saved on this device once the write lands, as a lost edit would be.
        let replaces_unseen_text = nodespace_sync::built_in_policy::is_built_in_root(node)
            && self
                .sync_state
                .lock()
                .await
                .first_contact_text_held_back(id);
        if let Err(e) =
            super::apply::ensure_local_only_chain(&self.node_service, &node.node_type).await
        {
            warn!(node = %id, error = %e, "unsynced push sweep: the localOnly chain of the type is not resolved — retry next sweep");
            return ReconcileOutcome::Failed;
        }
        match self
            .writer
            .update_node(jwt, id, &node_row(node), cloud.version, rebased_version)
            .await
        {
            Ok(WriteOutcome::Applied { cloud_version }) => {
                debug!(node = %id, cloud_version, "unsynced push sweep: offline edit rebased onto the cloud row");
                if replaces_unseen_text {
                    self.snapshot_replaced_workspace_text(node, &cloud);
                }
                // The content write carries no edge change, and the `has_child` pass
                // that follows this sweep only INSERTS — so a move the local side won
                // would keep the cloud's stale parent edge alongside the newly-inserted
                // one and show the node under two parents for every peer. The place is
                // settled with the same insert-then-delete ordering the live push path
                // uses, so the node is never parentless mid-move, and ONLY on a verdict
                // from the parent edges' own times, never merely because a write landed.
                //
                // The parent is read again rather than reusing the one gathered for the
                // comparison, and an unreadable one is "unknown": it never reads as a
                // root, which would delete the node's cloud parent edge and orphan it.
                //
                // Only report `Pushed` (which records the sync mark and stops any later
                // sweep from revisiting this node) once the edge move is known to have
                // fully converged. `StaleEdgeMayRemain` means the new edge landed but
                // the stale one's delete did not, and `Deferred` is what keeps this node
                // in `find_unsynced_nodes` so the has_child-edges backstop
                // (`push_children_edges_limited`, below in this same sweep function and again on
                // every later pass) keeps getting a chance to retire the duplicate.
                let fresh_parent = self.local_parent(id).await;
                let fresh_edge_modified_at = self.local_parent_edge_modified_at(id).await;
                let move_converged = self
                    .settle_structure(jwt, node, &cloud, &fresh_parent, fresh_edge_modified_at)
                    .await;
                if move_converged {
                    ReconcileOutcome::Pushed(cloud_version_for_echo(cloud_version, id))
                } else {
                    // The content landed although the mark is withheld: remember
                    // the pushed snapshot (local version space), durably.
                    {
                        let mut st = self.sync_state.lock().await;
                        st.confirm_local(id, node.version.max(0) as u64);
                        if let Err(e) = st.flush_node_marks() {
                            warn!(node = %id, error = %e, "unsynced push sweep: could not persist the confirmed local version");
                        }
                    }
                    debug!(node = %id, "unsynced push sweep: has_child edge move did not fully converge (stale edge may remain) — deferring so the push_children_edges_limited backstop keeps a chance to retire the duplicate");
                    ReconcileOutcome::Deferred
                }
            }
            Ok(WriteOutcome::NotApplied) => {
                debug!(node = %id, "unsynced push sweep: reconcile update hit 0 rows (cloud moved / RLS)");
                self.after_missed_reconcile_update(jwt, node, &cloud, base, cloud_modified_at)
                    .await
            }
            // A class-23 CHECK the daemon can never satisfy fails identically on
            // every retry, so poison it exactly as the insert pass does — otherwise
            // this node is re-inserted, re-probed and re-PATCHed on every trigger
            // for the life of the connection.
            Err(e) if is_permanent_push_rejection(&e) => {
                warn!(node = %id, error = %e, "unsynced push sweep: reconcile update permanently rejected — poisoned for this session");
                self.poisoned
                    .lock()
                    .await
                    .insert(id.to_string(), node.version.max(0) as u64);
                ReconcileOutcome::Deferred
            }
            Err(e) => {
                if !super::repeats_open_expiry(&e) {
                    warn!(node = %id, error = %e, "unsynced push sweep: reconcile update errored — retry next sweep");
                }
                ReconcileOutcome::Failed
            }
        }
    }

    /// The reconcile update matched no row: the cloud moved since the probe, or the
    /// database refused the write (a member renaming a collection somebody else created).
    /// Which one is told by a second look. A row still live at the version the write was
    /// keyed on cannot have raced, so it is a refusal: the edit is journaled (`rls`) and
    /// the cloud's version replaces the local one. Anything else is left for the next
    /// sweep to decide, which the failed outcome schedules; a deferral would leave the
    /// node unsynced with nothing to ever retry it.
    async fn after_missed_reconcile_update(
        &self,
        jwt: &str,
        node: &nodespace_core::Node,
        cloud: &nodespace_sync::push::postgrest::CloudNodeProbe,
        base: u64,
        cloud_modified_at: DateTime<Utc>,
    ) -> ReconcileOutcome {
        let id = node.id.as_str();
        match self.writer.probe_node(jwt, id).await {
            Ok(Some(now)) if !now.is_deleted && now.version == cloud.version => {}
            Ok(None) => return ReconcileOutcome::Deferred,
            Ok(Some(_)) => {
                debug!(node = %id, "unsynced push sweep: the cloud row moved during the update — deciding again on the next sweep");
                return ReconcileOutcome::Failed;
            }
            Err(e) => {
                warn!(node = %id, error = %e, "unsynced push sweep: cloud probe after a missed update failed — retrying");
                return ReconcileOutcome::Failed;
            }
        }
        let Some(conflicts) = &self.conflicts else {
            return ReconcileOutcome::Deferred;
        };
        warn!(node = %id, cloud_version = cloud.version, "unsynced push sweep: update refused by the database (RLS) — the cloud version replaces the local node");
        let edit =
            superseded_local_edit(node, ConflictCause::Rls, cloud.version, cloud_modified_at)
                .base(Some(base as i64));
        match conflicts
            .resolve_at(edit, LocalAction::ReplaceWithCloud, Some(node.version))
            .await
        {
            // A failed local action was already logged and left to the next sweep.
            Resolution::Resolved | Resolution::LocalFailed => ReconcileOutcome::CloudWins,
            Resolution::JournalFailed => ReconcileOutcome::Failed,
            Resolution::SkippedInactiveIdentity => ReconcileOutcome::Deferred,
        }
    }

    /// Of `ids`, those whose parent in the cloud is now `parent` (`None` = a root). The
    /// edge pass returns `Ok` for edges it declined or could not finish too, so a
    /// pending move is only settled once the cloud itself shows the parent.
    async fn cloud_parent_is(
        &self,
        jwt: &str,
        ids: &[String],
        parent: Option<&str>,
    ) -> Vec<String> {
        let mut settled = Vec::new();
        for id in ids {
            if matches!(
                self.writer.probe_node(jwt, id).await,
                Ok(Some(probe)) if probe.parent_id.as_deref() == parent
            ) {
                settled.push(id.clone());
            }
        }
        settled
    }

    /// Clear the owed parent-edge record of the `settled` notes whose local parent is still
    /// `parent` (`None` = a root). The parent was read at the start of the pass; a note the
    /// person has moved again since is owed again (its failed live push could not flag it a
    /// second time, the record being set already), so it stays flagged for the next pass.
    async fn clear_owed_edges(&self, settled: &[String], parent: Option<&str>) {
        let mut unchanged: Vec<String> = Vec::with_capacity(settled.len());
        for id in settled {
            let now = self.node_service.get_parent(id).await;
            if matches!(&now, Ok(p) if p.as_ref().map(|n| n.id.as_str()) == parent) {
                unchanged.push(id.clone());
            }
        }
        self.sync_state.lock().await.clear_pending_moves(&unchanged);
    }

    /// The local parent of `id`; a failed read is [`LocalParent::Unknown`], never a root.
    async fn local_parent(&self, id: &str) -> LocalParent {
        LocalParent::from_lookup(
            self.node_service
                .get_parent(id)
                .await
                .map(|p| p.map(|n| n.id)),
        )
    }

    /// When this device moved the note under its local parent (the parent edge's own
    /// `modified_at` when the move was not seen; a reorder does not count as a move, see
    /// [`nodespace_sync::push::supabase::local_parent_edge_time`]); `None` for a root or a
    /// failed read ("no evidence", never a guess).
    async fn local_parent_edge_modified_at(&self, id: &str) -> Option<DateTime<Utc>> {
        nodespace_sync::push::supabase::local_parent_edge_time(
            &self.node_service,
            Some(&*self.sync_state),
            id,
        )
        .await
        .ok()
        .flatten()
    }

    /// The content verdict for a node both sides took past the base, from the content
    /// this device last synced. `None` when it cannot be decided (no recorded base, the
    /// probe carried no content, or the sides are equal): the ordinary last-writer-wins
    /// resolution applies, as it did before the merge existed.
    async fn content_merge(
        &self,
        id: &str,
        node: &nodespace_core::Node,
        cloud: &nodespace_sync::push::postgrest::CloudNodeProbe,
    ) -> Option<ContentMerge> {
        let base = self
            .sync_state
            .lock()
            .await
            .get_node_state(id)?
            .synced_content
            .clone()?;
        let body = cloud.body.as_ref()?;
        cloud_content_verdict(&base, node, body)
    }

    /// [`settle_structure`] for `node`: the PLACE of a node whose parents may differ,
    /// decided from the parent edges' own times. `true` when nothing is left half done.
    async fn settle_structure(
        &self,
        jwt: &str,
        node: &nodespace_core::Node,
        cloud: &nodespace_sync::push::postgrest::CloudNodeProbe,
        local_parent: &LocalParent,
        local_edge_modified_at: Option<DateTime<Utc>>,
    ) -> bool {
        let (moved_since_sync, cloud_edge_known, local_edge_local_only) = {
            let st = self.sync_state.lock().await;
            let known = nodespace_sync::push::supabase::cloud_parent_edge_known(
                &st,
                cloud.parent_id.as_deref(),
                &node.id,
            );
            let local_only = nodespace_sync::push::supabase::local_parent_edge_is_local_only(
                &st,
                local_parent,
                &node.id,
            );
            let moved = st.get_node_state(&node.id).is_some_and(|entry| {
                nodespace_sync::merge::moved_without_edit(
                    entry.synced_content.as_deref(),
                    &nodespace_sync::merge::fingerprint_of_node(node),
                    node.version.max(0) as u64,
                    entry.confirmed_local_version,
                )
            });
            (moved, known, local_only)
        };
        let outcome = settle_structure_outcome(
            &self.writer,
            || jwt.to_string(),
            self.conflicts.as_ref(),
            &StructureInput {
                id: &node.id,
                content: Some(node.content.as_str()),
                local_parent,
                local_edge_modified_at,
                cloud_edge_known,
                local_edge_local_only,
                moved_since_sync,
            },
            cloud,
        )
        .await;
        let converged = outcome == StructureOutcome::Settled;
        if !converged {
            // The move did not finish (a fault, or a stale edge may remain). The caller
            // only learns "not done", so the note is owed: it stays in the sweep, and
            // the retry timer runs until the cloud shows its parent.
            let mut st = self.sync_state.lock().await;
            st.mark_pending_move(&node.id);
            if let Err(e) = st.flush_owed_edge() {
                warn!(node = %node.id, error = %e, "unsynced push sweep: could not persist the owed parent edge change");
            }
        }
        converged
    }

    /// This device edited no text since it last synced and the cloud holds newer text:
    /// settle the place, then replace the local node by the cloud's. Nothing is
    /// journaled because nothing is lost. A move that did not finish defers the node to
    /// the next sweep.
    async fn take_cloud_content(
        &self,
        jwt: &str,
        node: &nodespace_core::Node,
        cloud: &nodespace_sync::push::postgrest::CloudNodeProbe,
        local_parent: &LocalParent,
        local_edge_modified_at: Option<DateTime<Utc>>,
    ) -> ReconcileOutcome {
        let converged = self
            .settle_structure(jwt, node, cloud, local_parent, local_edge_modified_at)
            .await;
        if !converged {
            debug!(node = %node.id, "unsynced push sweep: this device edited no text, but its move did not finish (a stale edge may remain) — deferring to the next sweep");
            return ReconcileOutcome::Deferred;
        }
        if let Some(conflicts) = &self.conflicts {
            conflicts.adopt_cloud(&node.id, Some(node.version)).await;
        }
        ReconcileOutcome::CloudWins
    }

    /// Preserve a local edit the cloud is about to supersede into the local
    /// conflict journal, before anything overwrites it. The pull replay's own
    /// upsert snapshot fires only when the two sides sit at the *same* version,
    /// which an offline edit never does (it trails the peer's version), so without
    /// this the text would be gone with no record anywhere.
    ///
    /// Called at most once per node per connection, because every caller yields the
    /// node to `settled_at_local_version` in the same step and the sweep stops selecting
    /// it from then on — otherwise a losing node whose local version sits above the
    /// cloud's would re-append the same text on every trigger.
    ///
    /// Across connections it can repeat, and for one shape it repeats indefinitely:
    /// a local row permanently AHEAD of the cloud one (a regenerated deterministic
    /// id colliding with a peer's row) is refused by the pull gate forever, so it
    /// never converges and every session yields it once more. Bounded to one line
    /// per node per session in a local-only, append-only log — the loss-averse
    /// direction, and cheaper than a second copy of the pull's LWW gate here to
    /// predict whether that row will ever actually be overwritten.
    fn snapshot_superseded_edit(
        &self,
        node: &nodespace_core::Node,
        winning_version: i64,
        winning_modified_at: DateTime<Utc>,
    ) {
        if node.content.is_empty() {
            return; // nothing to preserve
        }
        record_superseded_edit(
            superseded_local_edit(
                node,
                ConflictCause::Occ,
                winning_version,
                winning_modified_at,
            )
            .base(Some(node.version)),
        );
    }

    /// Save the workspace's text of `node` that a push from this device just replaced
    /// without the device ever holding it (a built-in root edited again after its
    /// first-contact yield). The copy carries the workspace's row, so the person can
    /// get it back from Saved copies.
    fn snapshot_replaced_workspace_text(
        &self,
        node: &nodespace_core::Node,
        cloud: &nodespace_sync::push::postgrest::CloudNodeProbe,
    ) {
        let Some(body) = &cloud.body else {
            return;
        };
        if body.content.is_empty() {
            return; // nothing to preserve
        }
        let mut theirs = node.clone();
        theirs.content = body.content.clone();
        theirs.properties = body.properties.clone();
        theirs.modified_at = cloud.modified_at;
        record_superseded_edit(
            superseded_local_edit(
                &theirs,
                ConflictCause::Occ,
                cloud.version.saturating_add(1),
                node.modified_at,
            )
            .base(Some(cloud.version)),
        );
    }

    /// One membership sweep pass: replicate every collection membership the cloud
    /// might be missing. A root filed into a NAMED collection rides its atomic node
    /// insert; a root pushed unfiled (no collection bound) carries nothing, so a note
    /// filed in one collection here has its edge only from the live event, which can
    /// be dropped (offline, a cold-pull flood). The sweep therefore offers every
    /// membership not yet recorded as synced, and the live event path and the atomic
    /// insert record theirs, so steady-state passes send nothing.
    ///
    /// Idempotent: `ensure_member_of` uses the deterministic `member_of_edge_id`, so
    /// re-pushing a membership already in cloud is a benign no-op. Skipped-once-swept
    /// this session. Best-effort: errors are logged and never stall node/edge sync.
    async fn push_unsynced_memberships_once(
        &self,
        jwt: &str,
        cancel: &CancellationToken,
    ) -> anyhow::Result<bool> {
        // Same consent gate as the node sweep — never upload this graph unopted-in.
        if !crate::sync_settings::get_sync_enabled(&self.node_service)
            .await
            .map_err(|e| anyhow!(e.to_string()))?
        {
            return Ok(false);
        }

        let edges = self
            .node_service
            .store()
            .member_of_edges(1, &nodespace_sync::node_kinds::PERSON_KINDS)
            .await
            .map_err(|e| anyhow!(e.to_string()))?;

        // Keep only edges not yet swept this session, with cloud-holdable endpoints, that
        // are not already recorded as synced.
        let known: HashSet<String> = self
            .sync_state
            .lock()
            .await
            .edge_endpoints_snapshot()
            .into_keys()
            .collect();
        let candidates: Vec<(String, String)> = {
            let swept = self.swept_memberships.lock().await;
            edges
                .into_iter()
                .filter(|(member, collection)| {
                    is_migratable_id(member)
                        && is_migratable_id(collection)
                        // The retired default collection is a local leftover: the cloud
                        // has no such row, so the edge is never offered.
                        && collection != nodespace_sync::push::LEGACY_DEFAULT_COLLECTION_ID
                        && !swept.contains(&membership_key(collection, member))
                        && !known.contains(&nodespace_sync::push::postgrest::member_of_edge_id(
                            collection, member,
                        ))
                })
                .collect()
        };
        // A membership edge of an AI chat (or of something under one) stays on the
        // device while chat sync is off (ADR-085 §3): its existence would leak the chat's.
        let mut to_push: Vec<(String, String)> = Vec::with_capacity(candidates.len());
        for (member, collection) in candidates {
            if self
                .chat_gate
                .permits(Subject::Edge {
                    from: &member,
                    to: &collection,
                })
                .await
            {
                to_push.push((member, collection));
            }
        }
        if to_push.is_empty() {
            return Ok(false);
        }
        info!(
            count = to_push.len(),
            "unsynced membership sweep: pushing secondary memberships"
        );

        let mut retry = false;
        let mut pushed = 0usize;
        let mut rls_rejected = 0usize;
        let mut newly_swept: Vec<String> = Vec::new();
        for page in to_push.chunks(PUSH_PAGE_SIZE) {
            if cancel.is_cancelled() {
                return Ok(false);
            }
            let writer = self.writer.clone();
            let jwt_owned = jwt.to_string();
            let owned: Vec<(String, String)> = page.to_vec();
            let outcomes: Vec<(String, String, anyhow::Result<WriteOutcome>)> =
                futures::stream::iter(owned)
                    .map(move |(member, collection)| {
                        let writer = writer.clone();
                        let jwt = jwt_owned.clone();
                        async move {
                            // Content/sub-collection memberships only (the
                            // query excludes persons), so there is no tier.
                            let r = writer
                                .ensure_member_of(&jwt, &member, &collection, None)
                                .await;
                            (member, collection, r)
                        }
                    })
                    .buffer_unordered(PUSH_CONCURRENCY)
                    .collect()
                    .await;
            for (member, collection, res) in outcomes {
                match res {
                    // Applied (or a benign 23505 the classifier maps to Applied).
                    Ok(WriteOutcome::Applied { .. }) => {
                        pushed += 1;
                        newly_swept.push(membership_key(&collection, &member));
                    }
                    // RLS rejected (not a member/admin of a restricted collection).
                    // Leave unswept so a later pass retries if access is granted.
                    Ok(WriteOutcome::NotApplied) => rls_rejected += 1,
                    // The database files only a root, and a node under a parent keeps no
                    // membership: its answer is final, so the edge is settled, not retried.
                    Err(e)
                        if nodespace_sync::push::postgrest::is_root_only_membership_refusal(&e) =>
                    {
                        warn!(member = %member, collection = %collection, "unsynced membership sweep: the cloud takes no membership for a node under a parent — settled, not retried");
                        newly_swept.push(membership_key(&collection, &member));
                    }
                    Err(e) => {
                        retry = true;
                        if !super::repeats_open_expiry(&e) {
                            warn!(member = %member, collection = %collection, error = %e, "unsynced membership sweep: push errored — retry next sweep");
                        }
                    }
                }
            }
        }
        if !newly_swept.is_empty() {
            let mut swept = self.swept_memberships.lock().await;
            for k in newly_swept {
                swept.insert(k);
            }
        }
        info!(
            pushed,
            rls_rejected, retry, "unsynced membership sweep: complete"
        );
        Ok(retry)
    }
}

impl PushSweepContext {
    /// An edge the workspace's access check refused is offered once more when the session
    /// connects: access may have been granted since (it is refused again, and shown again,
    /// when it was not). Called once from [`Self::run`] and from nowhere else, so a retry
    /// timer cannot turn it into a loop against the workspace.
    async fn offer_access_refused_edges_again(&self) {
        if self.sync_state.lock().await.reopen_access_refusals() > 0 {
            debug!("typed edge sweep: edges refused by access are offered again");
        }
    }

    /// The names this database declares as outbound relationships: the kinds a stored edge
    /// of a declared relationship (a task's `tasks` edge from its project, `blocks`, a
    /// relationship a person declared) can carry. Structural and device-only kinds are not
    /// among those offered.
    async fn declared_edge_kinds(&self) -> anyhow::Result<Vec<String>> {
        use nodespace_core::models::schema::RelationshipDirection;
        let mut kinds: Vec<String> = self
            .node_service
            .get_all_schemas()
            .await
            .map_err(|e| anyhow!(e.to_string()))?
            .into_iter()
            .flat_map(|schema| schema.relationships)
            .filter(|r| r.direction == RelationshipDirection::Out)
            .map(|r| r.name)
            .filter(|name| nodespace_sync::typed_edges::is_typed_kind(name))
            .collect();
        kinds.sort();
        kinds.dedup();
        Ok(kinds)
    }

    /// One typed edge sweep pass: deliver the edges of every kind other than `has_child`,
    /// `member_of` and `mentions` that the workspace might be missing, and send the
    /// removals still owed.
    ///
    /// The live push sends an edge as it is made or changed, but an edge made before this
    /// build existed, one made while the workspace was not upgraded or the device was
    /// offline, and one whose endpoint was not in the workspace yet are offered here: every
    /// local edge of a declared relationship that has no record yet, and every edge
    /// recorded as owed. A recorded edge is never offered again (delivered, or refused:
    /// the person is told once and it is not retried). An edge that touches an AI chat, a
    /// built-in item or a schema node (a relationship declaration) is never sent. The
    /// nodes go first (see [`Self::run_pass`]); an endpoint not in the workspace yet holds
    /// the edge for the next pass. Returns whether a retry is owed (a fault left work undone).
    async fn push_unsynced_typed_edges_once(
        &self,
        jwt: &str,
        cancel: &CancellationToken,
    ) -> anyhow::Result<bool> {
        if !crate::sync_settings::get_sync_enabled(&self.node_service)
            .await
            .map_err(|e| anyhow!(e.to_string()))?
        {
            return Ok(false);
        }
        let state = Some(self.sync_state.clone());
        let mut retry = false;

        // Removals made here and not delivered yet go first, so the offer below cannot
        // put a removed edge back. An edge that exists again is no longer a removal.
        let removals = self
            .sync_state
            .lock()
            .await
            .typed_edges_in(TypedEdgeState::RemovalOwed);
        for edge in removals {
            if cancel.is_cancelled() {
                return Ok(false);
            }
            let id = edge.id();
            let back = self
                .node_service
                .store()
                .get_relationship_record(&edge.in_node, &edge.out_node, &edge.rel_type)
                .await
                .map_err(|e| anyhow!(e.to_string()))?
                .is_some();
            if back {
                self.sync_state.lock().await.forget_typed_edge(&id);
                continue;
            }
            if let Err(e) = deliver_typed_removal(
                &self.writer,
                jwt,
                &state,
                &edge.in_node,
                &edge.out_node,
                &edge.rel_type,
            )
            .await
            {
                retry = true;
                warn!(kind = %edge.rel_type, error = %e, "typed edge sweep: delete errored — retry next sweep");
            }
        }

        // The local edges of every declared relationship, between nodes this device holds.
        let kinds = self.declared_edge_kinds().await?;
        if kinds.is_empty() {
            return Ok(retry);
        }
        let mut all = self
            .node_service
            .query_nodes(nodespace_sync::built_in_policy::every_local_node())
            .await
            .map_err(|e| anyhow!(e.to_string()))?;
        // The listing leaves comments out: read them through their links, so a comment's
        // `comment_on` and a reply's `reply_to` are offered like any other edge.
        let threads =
            nodespace_sync::built_in_policy::comment_threads_on(&self.node_service, &all).await?;
        all.extend(threads);
        let types: HashMap<&str, &str> = all
            .iter()
            .map(|n| (n.id.as_str(), n.node_type.as_str()))
            .collect();
        let ids: Vec<String> = all
            .iter()
            .filter(|n| is_migratable_id(&n.id) && n.node_type != "schema")
            .map(|n| n.id.clone())
            .collect();
        let (known, owed) = {
            let st = self.sync_state.lock().await;
            (
                st.typed_edge_ids(),
                st.typed_edges_in(TypedEdgeState::Owed)
                    .iter()
                    .map(|e| e.id())
                    .collect::<HashSet<String>>(),
            )
        };
        let mut to_push: Vec<(String, String, String)> = Vec::new();
        for kind in &kinds {
            let targets = self
                .node_service
                .store()
                .get_edge_targets_by_source(&ids, kind)
                .await
                .map_err(|e| anyhow!(e.to_string()))?;
            for (source, targets) in targets {
                for target in targets {
                    let id = nodespace_sync::push::supabase::edge_id(&source, &target, kind);
                    let ends_here = [&source, &target].iter().all(|end| {
                        types
                            .get(end.as_str())
                            .is_some_and(|t| *t != "schema" && is_migratable_id(end))
                    });
                    if ends_here
                        && nodespace_sync::typed_edges::is_typed_edge(&source, &target, kind)
                        && (!known.contains(&id) || owed.contains(&id))
                        && self
                            .chat_gate
                            .permits(Subject::Edge {
                                from: &source,
                                to: &target,
                            })
                            .await
                    {
                        to_push.push((source.clone(), target, kind.clone()));
                    }
                }
            }
        }
        if to_push.is_empty() {
            return Ok(retry);
        }
        // A stable order, so a pass is the same pass whatever the map order was.
        to_push.sort();
        info!(count = to_push.len(), "typed edge sweep: delivering edges");
        let (mut delivered, mut held, mut refused) = (0usize, 0usize, 0usize);
        for page in to_push.chunks(PUSH_PAGE_SIZE) {
            if cancel.is_cancelled() {
                return Ok(false);
            }
            let outcomes: Vec<anyhow::Result<TypedDelivery>> = futures::stream::iter(page.to_vec())
                .map(|(source, target, kind)| {
                    let writer = self.writer.clone();
                    let state = state.clone();
                    let node_service = self.node_service.clone();
                    let jwt = jwt.to_string();
                    async move {
                        // The properties as they are now, not as they were when the
                        // edge was first noticed; an edge gone since is not sent.
                        let Some(record) = node_service
                            .store()
                            .get_relationship_record(&source, &target, &kind)
                            .await
                            .map_err(|e| anyhow!(e.to_string()))?
                        else {
                            return Ok(TypedDelivery::Withheld);
                        };
                        deliver_typed_edge(
                            &writer,
                            &jwt,
                            &state,
                            &source,
                            &target,
                            &kind,
                            &record.properties,
                        )
                        .await
                    }
                })
                .buffer_unordered(PUSH_CONCURRENCY)
                .collect()
                .await;
            for outcome in outcomes {
                match outcome {
                    Ok(TypedDelivery::Delivered) => delivered += 1,
                    Ok(TypedDelivery::OwedSoon | TypedDelivery::Owed) => held += 1,
                    Ok(TypedDelivery::Refused) => refused += 1,
                    Ok(TypedDelivery::Withheld) => {}
                    Err(e) => {
                        retry = true;
                        if !super::repeats_open_expiry(&e) {
                            warn!(error = %e, "typed edge sweep: push errored — retry next sweep");
                        }
                    }
                }
            }
        }
        info!(
            delivered,
            held, refused, retry, "typed edge sweep: complete"
        );
        Ok(retry)
    }
}

impl PushSweepContext {
    /// One mention sweep pass: replicate the mention edges the cloud might be missing
    /// and retire the ones this device has since removed.
    ///
    /// The live push sends an edge the mention sync adds or removes, but an import
    /// writes its notes through one path and its mentions through another that raises no
    /// event, and a live push can be dropped (offline, an endpoint not in the cloud yet).
    /// Every local note whose text carries a marker is offered its edges that are not
    /// recorded as held (`edge_endpoints`, written by the push and by the pull apply)
    /// and not settled this session. The deterministic edge id makes a repeat harmless.
    /// The nodes go first (see [`Self::run_pass`]).
    ///
    /// An edge is settled when the cloud gave a final answer: sent, withheld (an AI
    /// chat's or a built-in item's), refused by a cloud that does not take `mentions`
    /// yet, or refused by access once both nodes are known to be in the cloud. The
    /// cloud checks access before the foreign key, so a refusal while an endpoint is
    /// not yet in the cloud says nothing and the edge stays unsettled. An edge held
    /// back this way, or by an endpoint the local store could not classify, never asks
    /// for the retry timer: the next pass offers it again.
    ///
    /// A recorded edge whose source is gone, or no longer holds the edge, was removed on
    /// this device and its delete is sent ([`Self::retire_removed_mentions`]).
    async fn push_unsynced_mentions_once(
        &self,
        jwt: &str,
        cancel: &CancellationToken,
    ) -> anyhow::Result<bool> {
        if !crate::sync_settings::get_sync_enabled(&self.node_service)
            .await
            .map_err(|e| anyhow!(e.to_string()))?
        {
            return Ok(false);
        }
        // The recorded edges are read BEFORE the local ones: an edge the pull applies
        // while this pass runs is then missing from the record, never recorded-and-
        // not-yet-seen, and cannot look removed.
        let recorded: HashMap<String, (String, String)> = self
            .sync_state
            .lock()
            .await
            .edge_endpoints_snapshot()
            .into_iter()
            .filter(|(id, (source, target))| {
                *id == nodespace_sync::push::supabase::edge_id(source, target, "mentions")
            })
            .collect();

        let all = self
            .node_service
            .query_nodes(nodespace_sync::built_in_policy::every_local_node())
            .await
            .map_err(|e| anyhow!(e.to_string()))?;
        // The edges to offer: those of the notes whose text carries a marker.
        let mut local: HashSet<(String, String)> = HashSet::new();
        for node in all
            .iter()
            .filter(|n| is_migratable_id(&n.id) && n.content.contains("nodespace://"))
        {
            for target in self
                .node_service
                .get_mentions(&node.id)
                .await
                .map_err(|e| anyhow!(e.to_string()))?
            {
                if is_migratable_id(&target) {
                    local.insert((node.id.clone(), target));
                }
            }
        }
        let mut retry = false;
        let candidates = self.removed_mention_candidates(&recorded).await?;
        let retired = self
            .retire_removed_mentions(jwt, cancel, candidates)
            .await?;
        retry |= retired;

        // A settled edge this device no longer holds is forgotten, so it is offered
        // afresh if it comes back.
        let swept = {
            let mut guard = self.swept_mentions.lock().await;
            let live_ids: HashSet<String> = local
                .iter()
                .map(|(s, t)| nodespace_sync::push::supabase::edge_id(s, t, "mentions"))
                .collect();
            guard.retain(|id| live_ids.contains(id));
            guard.clone()
        };

        let mut to_push: Vec<(String, String)> = Vec::new();
        for (source, target) in local {
            let id = nodespace_sync::push::supabase::edge_id(&source, &target, "mentions");
            if recorded.contains_key(&id) || swept.contains(&id) {
                continue;
            }
            if self
                .chat_gate
                .permits(Subject::Edge {
                    from: &source,
                    to: &target,
                })
                .await
            {
                to_push.push((source, target));
            }
        }
        if to_push.is_empty() {
            return Ok(retry);
        }
        // A stable order, so a pass is the same pass whatever the map order was.
        to_push.sort();
        info!(
            count = to_push.len(),
            "unsynced mention sweep: pushing mention edges"
        );
        let mut pushed = 0usize;
        let mut held = 0usize;
        let mut settled: Vec<String> = Vec::new();
        for page in to_push.chunks(PUSH_PAGE_SIZE) {
            if cancel.is_cancelled() {
                return Ok(false);
            }
            let writer = self.writer.clone();
            let jwt_owned = jwt.to_string();
            let outcomes: Vec<(String, String, anyhow::Result<WriteOutcome>)> =
                futures::stream::iter(page.to_vec())
                    .map(move |(source, target)| {
                        let writer = writer.clone();
                        let jwt = jwt_owned.clone();
                        async move {
                            let edge = serde_json::json!({
                                "id": nodespace_sync::push::supabase::edge_id(&source, &target, "mentions"),
                                "in_node": source,
                                "out_node": target,
                                "relationship_type": "mentions",
                                "properties": {},
                            });
                            let r = writer.insert_immutable_relationship(&jwt, &edge).await;
                            (source, target, r)
                        }
                    })
                    .buffer_unordered(PUSH_CONCURRENCY)
                    .collect()
                    .await;
            for (source, target, res) in outcomes {
                let id = nodespace_sync::push::supabase::edge_id(&source, &target, "mentions");
                match res {
                    Ok(WriteOutcome::Applied { .. }) => {
                        pushed += 1;
                        nodespace_sync::push::supabase::record_mention_edge(
                            &Some(self.sync_state.clone()),
                            &source,
                            &target,
                        )
                        .await;
                        settled.push(id);
                    }
                    // Refused by access. The cloud checks access before the foreign key,
                    // so this is final only once both nodes are known to be in the cloud.
                    Ok(WriteOutcome::NotApplied) => {
                        if self.both_in_cloud(&source, &target).await {
                            settled.push(id);
                        } else {
                            held += 1;
                        }
                    }
                    Err(e) => match nodespace_sync::push::postgrest::mention_refusal(&e) {
                        Some(nodespace_sync::push::postgrest::MentionRefusal::Settled) => {
                            if e.downcast_ref::<nodespace_sync::push::postgrest::CheckViolation>()
                                .is_some()
                            {
                                debug!("unsynced mention sweep: the cloud does not take mention edges yet — settled for this session");
                            }
                            settled.push(id)
                        }
                        Some(nodespace_sync::push::postgrest::MentionRefusal::Held) => held += 1,
                        None => {
                            retry = true;
                            if !super::repeats_open_expiry(&e) {
                                warn!(source = %source, target = %target, error = %e, "unsynced mention sweep: push errored — retry next sweep");
                            }
                        }
                    },
                }
            }
        }
        self.swept_mentions.lock().await.extend(settled);
        info!(pushed, held, retry, "unsynced mention sweep: complete");
        Ok(retry)
    }

    /// Are both nodes recorded as held by the cloud (pushed by this device or pulled)?
    async fn both_in_cloud(&self, a: &str, b: &str) -> bool {
        let st = self.sync_state.lock().await;
        [a, b].into_iter().all(|id| {
            st.get_node_state(id)
                .is_some_and(|n| n.last_synced_cloud_version > 0)
        })
    }

    /// The recorded mention edges whose source is gone from this device or no longer
    /// holds the edge, judged from the live store (not from the marker in the text: an
    /// edge made through the API has none).
    async fn removed_mention_candidates(
        &self,
        recorded: &HashMap<String, (String, String)>,
    ) -> anyhow::Result<Vec<(String, String, String)>> {
        let mut candidates: Vec<(String, String, String)> = Vec::new();
        let mut mentions_of: HashMap<String, Option<HashSet<String>>> = HashMap::new();
        for (id, (source, target)) in recorded {
            if !mentions_of.contains_key(source) {
                let held = self.local_mentions(source).await?;
                mentions_of.insert(source.clone(), held);
            }
            if mentions_of[source]
                .as_ref()
                .is_none_or(|held| !held.contains(target))
            {
                candidates.push((id.clone(), source.clone(), target.clone()));
            }
        }
        Ok(candidates)
    }

    /// Delete in the cloud the recorded mention edges this device has removed.
    ///
    /// Each candidate is judged again against the live store and the record right before
    /// its delete, so an edge the pull applied while the pass ran is never taken for a
    /// removal. More candidates than [`MAX_INFERRED_CLOUD_REMOVALS`] send none: that many
    /// at once is a restored or rebuilt database, not an edit, and the edges are the
    /// workspace's; edges removed one at a time are deleted by the live push as they go.
    async fn retire_removed_mentions(
        &self,
        jwt: &str,
        cancel: &CancellationToken,
        candidates: Vec<(String, String, String)>,
    ) -> anyhow::Result<bool> {
        let mut retry = false;
        let mut candidates = candidates;
        if candidates.len() > MAX_INFERRED_CLOUD_REMOVALS {
            // That many gone at once may be a restored or rebuilt database, whose edges
            // are the workspace's. An edge with a note the cloud holds as deleted is a
            // removal either way: those are still sent, the rest are not.
            let total = candidates.len();
            let ends: Vec<String> = candidates
                .iter()
                .flat_map(|(_, source, target)| [source.clone(), target.clone()])
                .collect::<HashSet<_>>()
                .into_iter()
                .collect();
            let deleted = match self.writer.deleted_node_ids(jwt, &ends).await {
                Ok(d) => d,
                Err(_) => {
                    retry = true;
                    HashSet::new()
                }
            };
            let explained: Vec<_> = candidates
                .into_iter()
                .filter(|(_, source, target)| deleted.contains(source) || deleted.contains(target))
                .collect();
            warn!(
                count = total,
                deleted_notes = explained.len(),
                "unsynced mention sweep: too many recorded mention edges are gone from this device to be an edit — only those of notes the cloud holds as deleted are deleted in the cloud"
            );
            candidates = explained;
        }
        for (id, source, target) in candidates {
            if cancel.is_cancelled() {
                return Ok(false);
            }
            // Judged again, right before the delete.
            let still_recorded = self.sync_state.lock().await.edge_endpoints(&id).is_some();
            let still_removed = self
                .local_mentions(&source)
                .await?
                .is_none_or(|held| !held.contains(&target));
            if !still_recorded || !still_removed {
                continue;
            }
            match self
                .writer
                .delete_relationship(jwt, &id, &source, &target)
                .await
            {
                Ok(_) => {}
                Err(e) => match nodespace_sync::push::postgrest::mention_refusal(&e) {
                    // An AI chat's edge is never sent, nothing is owed for it.
                    Some(nodespace_sync::push::postgrest::MentionRefusal::Settled) => {}
                    // Asked again on a later pass.
                    Some(nodespace_sync::push::postgrest::MentionRefusal::Held) => continue,
                    None => {
                        retry = true;
                        warn!(source = %source, target = %target, error = %e, "unsynced mention sweep: delete errored — retry next sweep");
                        continue;
                    }
                },
            }
            nodespace_sync::push::supabase::forget_mention_edge(
                &Some(self.sync_state.clone()),
                &id,
            )
            .await;
        }
        Ok(retry)
    }

    /// Delete in the cloud the recorded mention edges of notes just deleted by changes
    /// pulled from the cloud (other devices' deletes): the local delete removed the edge
    /// rows without an edge event, and the push consumer never sees a pulled change.
    /// One read per 100 notes asks which the cloud holds as deleted, and only their
    /// edges are sent, so a note dropped from this device for another reason (access
    /// lost, a reset) leaves the workspace's edges alone. Returns whether a retry is owed.
    async fn retire_mentions_of_deleted_notes(
        &self,
        jwt: &str,
        cancel: &CancellationToken,
        node_ids: &[String],
    ) -> bool {
        let deleted = match self.writer.deleted_node_ids(jwt, node_ids).await {
            Ok(d) => d,
            Err(_) => return true,
        };
        let mut candidates: Vec<(String, String, String)> = Vec::new();
        // An edge between two deleted notes is found from both ends: kept once, by id.
        let mut seen: HashSet<String> = HashSet::new();
        {
            let st = self.sync_state.lock().await;
            for id in node_ids.iter().filter(|id| deleted.contains(*id)) {
                for (source, target) in st.recorded_mention_edges_of(id) {
                    let edge =
                        nodespace_sync::push::supabase::edge_id(&source, &target, "mentions");
                    if seen.insert(edge.clone()) {
                        candidates.push((edge, source, target));
                    }
                }
            }
        }
        self.retire_removed_mentions(jwt, cancel, candidates)
            .await
            .unwrap_or(true)
    }

    /// The nodes `source` mentions here right now; `None` when `source` is gone.
    async fn local_mentions(&self, source: &str) -> anyhow::Result<Option<HashSet<String>>> {
        if self
            .node_service
            .get_node(source)
            .await
            .map_err(|e| anyhow!(e.to_string()))?
            .is_none()
        {
            return Ok(None);
        }
        Ok(Some(
            self.node_service
                .get_mentions(source)
                .await
                .map_err(|e| anyhow!(e.to_string()))?
                .into_iter()
                .collect(),
        ))
    }
}

/// Most memberships one reconcile deletes in the cloud on the strength of the recorded
/// base alone (a membership recorded as synced, gone from this database, still in the
/// cloud). A person removes a few notes from a collection at a time and the live push
/// sends those as they happen; a larger batch is what a database restored from a backup
/// or rebuilt looks like, and deleting it would take the cloud's edges away from everyone.
const MAX_INFERRED_CLOUD_REMOVALS: usize = 20;

/// What to do with one owed membership removal, given the chat gate's judgement of its
/// edge (`None` when the note is gone or is a person, which are never sent).
#[derive(Debug, PartialEq, Eq)]
enum OwedRemoval {
    /// Send the delete.
    Send,
    /// Nothing to send and nothing more owed: the removal is final (a chat is withheld
    /// for good, a missing note or a person has no cloud edge to delete).
    Settle,
    /// The local store could not classify an endpoint: ask again on the next connect.
    KeepOwed,
}

fn owed_removal_disposition(judgement: Option<Judgement>) -> OwedRemoval {
    match judgement {
        Some(Judgement::Permitted) => OwedRemoval::Send,
        Some(Judgement::CouldNotClassify) => OwedRemoval::KeepOwed,
        Some(Judgement::Chat) | None => OwedRemoval::Settle,
    }
}

impl PushSweepContext {
    /// Forget the links this device refused at apply (see
    /// [`nodespace_sync::state::TypedEdge::is_apply_refusal`]) that the workspace has lost:
    /// deleted there, or an end dropped or hard-deleted, perhaps while this device was
    /// offline. A delete of such a link reaches this device only live; missed, the record would
    /// be listed in the sync settings and the "not synced" warning forever, and retried locally
    /// for nothing.
    ///
    /// Only the refused ids are read (in batches, by id), and only when the reconnect reconcile
    /// runs, never on every catch-up. A link the workspace does not return is lost only when an
    /// end that was on this device is gone from it (the node's delete reached it), or both ends
    /// are still visible in the workspace (the link itself was deleted). An end that never
    /// arrived (the link was given up waiting for it) proves nothing by its absence, so only
    /// the second applies to such a link. Otherwise an end is hidden from
    /// this person, perhaps for a moment: the record stays, so the link applies once it can. A
    /// link the workspace still holds stays listed; a link the workspace refused (a push
    /// refusal) is not asked about here. Returns how many were forgotten.
    async fn forget_refused_links_the_workspace_lost(
        &self,
        jwt: &str,
        cancel: &CancellationToken,
    ) -> anyhow::Result<usize> {
        if !crate::sync_settings::get_sync_enabled(&self.node_service)
            .await
            .map_err(|e| anyhow!(e.to_string()))?
        {
            return Ok(0);
        }
        let refused: Vec<nodespace_sync::state::TypedEdge> = self
            .sync_state
            .lock()
            .await
            .typed_edges_in(TypedEdgeState::Refused)
            .into_iter()
            .filter(nodespace_sync::state::TypedEdge::is_apply_refusal)
            .collect();
        let mut asked: Vec<nodespace_sync::state::TypedEdge> = Vec::new();
        for edge in refused {
            if cancel.is_cancelled() {
                return Ok(0);
            }
            // A link that never leaves the device (an AI chat's) is not asked about, and one
            // whose ends cannot be classified yet waits for the next reconnect.
            if matches!(
                self.writer
                    .typed_edge_permitted(&edge.in_node, &edge.out_node)
                    .await,
                Ok(true)
            ) {
                asked.push(edge);
            }
        }
        if asked.is_empty() {
            return Ok(0);
        }
        // The same links, asked about a short while ago (a reconnect after a reconnect): the
        // answer stands.
        let now = tokio::time::Instant::now();
        if self
            .refused_links_checked
            .lock()
            .await
            .as_ref()
            .is_some_and(|last| last.answers(&asked, now))
        {
            debug!("refused link check: the same links were checked a short while ago — not asked again");
            return Ok(0);
        }
        let keys: Vec<(String, String, String)> = asked
            .iter()
            .map(|e| (e.in_node.clone(), e.out_node.clone(), e.rel_type.clone()))
            .collect();
        let in_cloud = match self.writer.typed_edges_present(jwt, &keys).await {
            Ok(found) => found,
            Err(e)
                if matches!(
                    nodespace_sync::push::postgrest::typed_edge_answer(&e),
                    Some(nodespace_sync::push::postgrest::EdgeAnswer::NotUpgraded)
                ) =>
            {
                return Ok(0);
            }
            // Nothing is judged from a read that did not finish.
            Err(e) => return Err(e),
        };
        let mut forgotten = 0;
        // The links judged to stay, and whether every link was judged (a cancelled check, or
        // one whose local store could not say, is not remembered as an answer).
        let mut kept: Vec<nodespace_sync::state::TypedEdge> = Vec::new();
        let mut judged_all = true;
        'edges: for (edge, key) in asked.into_iter().zip(keys) {
            if cancel.is_cancelled() {
                judged_all = false;
                break;
            }
            if in_cloud.contains_key(&key) {
                kept.push(edge);
                continue;
            }
            let mut end_gone = false;
            // An end that never arrived here proves nothing by its absence: such a link is
            // forgotten only when the workspace shows both ends without it.
            let ends_were_here = !edge.reason.ends_with(super::apply::END_NOT_ARRIVED);
            for end in [&edge.in_node, &edge.out_node] {
                match self.node_service.get_node(end).await {
                    Ok(None) => end_gone = ends_were_here,
                    Ok(Some(_)) => {}
                    // The local store could not say: judged at the next reconnect.
                    Err(_) => {
                        judged_all = false;
                        continue 'edges;
                    }
                }
            }
            if !end_gone {
                let visible = self
                    .writer
                    .count_present(jwt, &[edge.in_node.clone(), edge.out_node.clone()])
                    .await;
                match visible {
                    Ok(2) => {}
                    Ok(_) => {
                        debug!(kind = %edge.rel_type, "refused link check: an end is not visible in the workspace — the record stays");
                        kept.push(edge);
                        continue;
                    }
                    // The workspace could not say: judged at the next reconnect.
                    Err(_) => {
                        judged_all = false;
                        continue;
                    }
                }
            }
            let id = edge.id();
            let mut st = self.sync_state.lock().await;
            // The record as it was read: one the pull changed since the read (the link was
            // applied, or refused again with another row number) was not judged here.
            if st.typed_edge(&id).as_ref() == Some(&edge) {
                st.forget_typed_edge(&id);
                forgotten += 1;
            }
        }
        *self.refused_links_checked.lock().await =
            judged_all.then_some(RefusedLinkCheck { at: now, kept });
        if forgotten > 0 {
            info!(
                forgotten,
                "refused links the workspace no longer holds were forgotten"
            );
        }
        Ok(forgotten)
    }
}

/// What the typed edge removal reconcile did, for the log and the tests.
#[derive(Debug, Default, PartialEq, Eq)]
struct TypedEdgeReconcile {
    /// Edges the workspace no longer holds, taken out of this device.
    removed_locally: usize,
    /// Edges taken out of this device that the workspace still held, now deleted there.
    removed_in_cloud: usize,
    /// The workspace is not at the level that holds these edges, so nothing was judged.
    skipped_not_upgraded: bool,
}

/// What the removal reconcile did, for the log and the tests.
#[derive(Debug, Default, PartialEq, Eq)]
struct MemberOfReconcile {
    /// Memberships removed in the cloud that were taken out of this device.
    removed_locally: usize,
    /// Memberships removed on this device that were taken out of the cloud.
    removed_in_cloud: usize,
    /// Removals made here that the cloud could not be told about this time (a transport
    /// fault or a 5xx): still owed.
    still_owed: usize,
}

impl PushSweepContext {
    /// Converge the removals of typed edges that happened while one side could not hear the
    /// other (the device was offline, or the live delete failed or was not seen).
    ///
    /// A cloud edge delete is a hard delete with no tombstone, so a device that missed the
    /// live DELETE can only find out by comparing the edges it recorded as synced with the
    /// workspace's rows, read by id. The base is the `synced` records of the typed edges
    /// (written by the push and by the pull apply). For each:
    ///
    /// - here and in the workspace: nothing to do;
    /// - gone here, still in the workspace: removed on this device, so it is deleted in the
    ///   workspace, but never more than [`MAX_INFERRED_CLOUD_REMOVALS`] at once (a restored
    ///   or rebuilt database looks like a mass removal and the edges are the workspace's);
    /// - here, gone from the workspace: removed elsewhere, so the local edge is deleted, but
    ///   only when both nodes are still visible in the workspace (an edge hidden by lost
    ///   access, or a workspace that was reset, is not a removal);
    /// - gone from both, or an end that is gone from this device: forgotten.
    ///
    /// An edge not in the base (made here and not delivered, or not pulled yet) is never
    /// touched. A workspace below the edge level holds no typed edges, so it is never read as
    /// "all removed": the read refuses and nothing is judged.
    async fn reconcile_typed_edge_removals(
        &self,
        jwt: &str,
        cancel: &CancellationToken,
    ) -> anyhow::Result<TypedEdgeReconcile> {
        let mut done = TypedEdgeReconcile::default();
        if !crate::sync_settings::get_sync_enabled(&self.node_service)
            .await
            .map_err(|e| anyhow!(e.to_string()))?
        {
            return Ok(done);
        }
        // The base is read BEFORE the local edges: an edge the pull applies while this pass
        // runs is then missing from the base, never recorded-and-not-yet-seen.
        let base = self
            .sync_state
            .lock()
            .await
            .typed_edges_in(TypedEdgeState::Synced);
        if base.is_empty() {
            return Ok(done);
        }
        // (edge, still here)
        let mut judged: Vec<(nodespace_sync::state::TypedEdge, bool)> = Vec::new();
        for edge in base {
            if cancel.is_cancelled() {
                return Ok(done);
            }
            // An edge that never leaves the device (an AI chat's) or whose ends cannot be
            // classified yet is skipped, never allowed to fail the whole batch.
            if !self
                .writer
                .typed_edge_permitted(&edge.in_node, &edge.out_node)
                .await?
            {
                continue;
            }
            let both_here = {
                let mut all = true;
                for end in [&edge.in_node, &edge.out_node] {
                    if self
                        .node_service
                        .get_node(end)
                        .await
                        .map_err(|e| anyhow!(e.to_string()))?
                        .is_none()
                    {
                        all = false;
                    }
                }
                all
            };
            if !both_here {
                // An end is gone: its own delete took the edge.
                self.sync_state.lock().await.forget_typed_edge(&edge.id());
                continue;
            }
            let here = self
                .node_service
                .store()
                .get_relationship_record(&edge.in_node, &edge.out_node, &edge.rel_type)
                .await
                .map_err(|e| anyhow!(e.to_string()))?
                .is_some();
            judged.push((edge, here));
        }
        if judged.is_empty() {
            return Ok(done);
        }
        let asked: Vec<(String, String, String)> = judged
            .iter()
            .map(|(e, _)| (e.in_node.clone(), e.out_node.clone(), e.rel_type.clone()))
            .collect();
        let in_cloud = match self.writer.typed_edges_present(jwt, &asked).await {
            Ok(found) => found,
            Err(e)
                if matches!(
                    nodespace_sync::push::postgrest::typed_edge_answer(&e),
                    Some(nodespace_sync::push::postgrest::EdgeAnswer::NotUpgraded)
                ) =>
            {
                done.skipped_not_upgraded = true;
                return Ok(done);
            }
            // Withheld (a chat's edge) or a refusal never reaches a base record; any other
            // failure is a fault: nothing is judged from a read that did not finish.
            Err(e) => return Err(e),
        };
        // The base says these were synced, this database no longer has them, the workspace
        // does: "removed here". A database that lost them without anyone removing them looks
        // the same: a batch past the limit is not sent, and stays in the base.
        let held = |e: &nodespace_sync::state::TypedEdge| {
            in_cloud.contains_key(&(e.in_node.clone(), e.out_node.clone(), e.rel_type.clone()))
        };
        let inferred = judged.iter().filter(|(e, here)| !*here && held(e)).count();
        let too_many = inferred > MAX_INFERRED_CLOUD_REMOVALS;
        if too_many {
            warn!(
                inferred,
                limit = MAX_INFERRED_CLOUD_REMOVALS,
                "typed edge removal reconcile: more edges look removed here than one reconcile may delete in the workspace (a restored or rebuilt database looks like this) — none deleted"
            );
        }
        // Shown to the person, not only logged: until a later reconcile judges within the cap.
        self.sync_state
            .lock()
            .await
            .set_held_typed_removals(if too_many { inferred } else { 0 });
        let state = Some(self.sync_state.clone());
        for (edge, here) in judged {
            if cancel.is_cancelled() {
                break;
            }
            let id = edge.id();
            let there = held(&edge);
            match (here, there) {
                (true, true) => {}
                (false, false) => {
                    nodespace_sync::push::supabase::forget_typed_edge(&state, &id).await
                }
                (false, true) if too_many => {}
                // Removed on this device, unless the person put it back since it was judged.
                (false, true)
                    if self
                        .node_service
                        .store()
                        .get_relationship_record(&edge.in_node, &edge.out_node, &edge.rel_type)
                        .await
                        .map(|r| r.is_some())
                        .unwrap_or(false) => {}
                (false, true) => match deliver_typed_removal(
                    &self.writer,
                    jwt,
                    &state,
                    &edge.in_node,
                    &edge.out_node,
                    &edge.rel_type,
                )
                .await
                {
                    Ok(nodespace_sync::push::supabase::TypedRemoval::Removed) => {
                        done.removed_in_cloud += 1;
                    }
                    // Refused (recorded and shown), gone, owed or withheld: settled there.
                    Ok(_) => {}
                    Err(e) => {
                        warn!(kind = %edge.rel_type, error = %e, "typed edge removal reconcile: delete errored — retried next connect")
                    }
                },
                // Removed elsewhere.
                (true, false) => {
                    let visible = self
                        .writer
                        .count_present(jwt, &[edge.in_node.clone(), edge.out_node.clone()])
                        .await;
                    if !matches!(visible, Ok(2)) {
                        debug!(kind = %edge.rel_type, "typed edge removal reconcile: an end is not visible in the workspace — not treated as a removal");
                        continue;
                    }
                    // The reads above took time: another device may have put the edge back and
                    // the pull applied it (a new record, a new order) meanwhile. A fresh copy
                    // is not the one that was judged removed.
                    let unchanged = self
                        .sync_state
                        .lock()
                        .await
                        .typed_edge(&id)
                        .is_some_and(|now| now.state == edge.state && now.seq == edge.seq);
                    if !unchanged {
                        debug!(kind = %edge.rel_type, "typed edge removal reconcile: the edge changed while it was judged — left alone");
                        continue;
                    }
                    // Through the sync-tagged service, like the pull apply: the removal is
                    // the workspace's, so the push must not send it back.
                    match replicated_apply_service(&self.node_service)
                        .delete_relationship(&edge.in_node, &edge.rel_type, &edge.out_node)
                        .await
                    {
                        Ok(()) => {
                            nodespace_sync::push::supabase::forget_typed_edge(&state, &id).await;
                            done.removed_locally += 1;
                        }
                        Err(e) => {
                            warn!(kind = %edge.rel_type, error = %e, "typed edge removal reconcile: local removal errored — retried next connect")
                        }
                    }
                }
            }
        }
        if done.removed_locally + done.removed_in_cloud > 0 {
            info!(
                removed_locally = done.removed_locally,
                removed_in_cloud = done.removed_in_cloud,
                "typed edge removal reconcile: complete"
            );
        }
        Ok(done)
    }

    /// Converge the collection removals that happened while one side could not hear
    /// the other (the device was offline, or the live delete failed).
    ///
    /// A cloud edge delete is a hard delete with no tombstone, so a device that missed
    /// the live DELETE can only find out by comparing. The comparison needs a base:
    /// the memberships recorded as synced (`record_edge_endpoints`, written by the pull
    /// apply and the push, and by [`Self::record_synced_memberships`]). For each:
    ///
    /// - here and in the cloud: nothing to do;
    /// - gone here, still in the cloud: removed on this device, so the cloud edge is
    ///   deleted (the database may refuse: restricted collection, logged and kept);
    /// - here, gone from the cloud: removed elsewhere, so the local edge is deleted,
    ///   but only when both nodes are still visible in the cloud (an edge hidden by
    ///   lost access is the access reconcile's business, not a removal);
    /// - gone from both: forgotten.
    ///
    /// A membership not in the base (added here and not yet pushed, or not yet
    /// pulled) is never touched. The default collection and a person's membership are
    /// never removed by a reconcile.
    async fn reconcile_member_of_removals(
        &self,
        jwt: &str,
        cancel: &CancellationToken,
    ) -> anyhow::Result<MemberOfReconcile> {
        let mut done = MemberOfReconcile::default();
        if !crate::sync_settings::get_sync_enabled(&self.node_service)
            .await
            .map_err(|e| anyhow!(e.to_string()))?
        {
            return Ok(done);
        }
        // First the removals made here that the cloud has not heard of (the live delete
        // could not be sent). They are owed, so a pull cannot undo them meanwhile.
        let owed: Vec<(String, String)> = self
            .sync_state
            .lock()
            .await
            .pending_member_removals()
            .to_vec();
        let mut still_owed: HashSet<(String, String)> = HashSet::new();
        let mut settled = false;
        for (collection, member) in owed {
            if cancel.is_cancelled() {
                return Ok(done);
            }
            // A note that cannot be read keeps THIS removal owed; it must not fail the
            // reconcile, which would hold back the other removals and the membership sweep.
            let local = match self.node_service.get_node(&member).await {
                Ok(n) => n,
                Err(e) => {
                    warn!(member = %member, collection = %collection, error = %e, "membership removal reconcile: owed removal's note unreadable — kept owed");
                    still_owed.insert((collection, member));
                    continue;
                }
            };
            let judgement = match local.as_ref() {
                Some(n) if !nodespace_sync::node_kinds::is_person(&n.node_type) => Some(
                    self.chat_gate
                        .judge(Subject::Edge {
                            from: &member,
                            to: &collection,
                        })
                        .await,
                ),
                _ => None,
            };
            let sendable = match owed_removal_disposition(judgement) {
                OwedRemoval::Send => true,
                OwedRemoval::Settle => false,
                OwedRemoval::KeepOwed => {
                    warn!(member = %member, collection = %collection, "membership removal reconcile: owed removal's endpoints could not be classified — kept owed");
                    still_owed.insert((collection, member));
                    continue;
                }
            };
            // Filed in the collection again since (while the live push was not running to
            // withdraw the debt): the removal no longer applies, and the cloud edge it
            // would delete is the membership the person put back.
            let filed_again = if sendable {
                match nodespace_core::services::CollectionService::new(
                    self.node_service.store(),
                    &self.node_service,
                )
                .get_node_collections(&member)
                .await
                {
                    Ok(collections) => collections.contains(&collection),
                    Err(e) => {
                        warn!(member = %member, collection = %collection, error = %e, "membership removal reconcile: owed removal's collections unreadable — kept owed");
                        still_owed.insert((collection, member));
                        continue;
                    }
                }
            } else {
                false
            };
            if filed_again {
                self.sync_state
                    .lock()
                    .await
                    .clear_pending_member_removal(&collection, &member);
                settled = true;
                continue;
            }
            if sendable {
                match self
                    .writer
                    .delete_member_of(jwt, &member, &collection)
                    .await
                {
                    Ok(WriteOutcome::Applied { .. }) => done.removed_in_cloud += 1,
                    // Already gone, or refused by the database: nothing more to send. A
                    // refusal leaves the edge in the cloud, and the person is told.
                    Ok(WriteOutcome::NotApplied) => {
                        self.report_refused_removal(jwt, &member, &collection).await
                    }
                    Err(e) => {
                        if !super::repeats_open_expiry(&e) {
                            warn!(member = %member, collection = %collection, error = %e, "membership removal reconcile: owed delete errored — retried next connect");
                        }
                        still_owed.insert((collection, member));
                        continue;
                    }
                }
            }
            let mut st = self.sync_state.lock().await;
            st.clear_pending_member_removal(&collection, &member);
            st.forget_edge_endpoints(&nodespace_sync::push::postgrest::member_of_edge_id(
                &collection,
                &member,
            ));
            settled = true;
        }
        done.still_owed = still_owed.len();
        // A state saved by an older version can hold memberships of the retired default
        // collection as synced. The cloud no longer has them, so a base entry would read as
        // "removed in the cloud" and the local edge would be deleted: drop them, touch
        // nothing else (the device keeps its local copy of the row and its edges).
        {
            let mut st = self.sync_state.lock().await;
            let stale: Vec<String> = st
                .edge_endpoints_snapshot()
                .into_iter()
                .filter(|(_, (collection, _))| {
                    collection == nodespace_sync::push::LEGACY_DEFAULT_COLLECTION_ID
                })
                .map(|(id, _)| id)
                .collect();
            for id in stale {
                st.forget_edge_endpoints(&id);
                settled = true;
            }
        }
        let base: Vec<(String, String)> = self
            .sync_state
            .lock()
            .await
            .edge_endpoints_snapshot()
            .into_iter()
            .filter(|(id, (collection, member))| {
                *id == nodespace_sync::push::postgrest::member_of_edge_id(collection, member)
                    && collection != nodespace_sync::push::LEGACY_DEFAULT_COLLECTION_ID
            })
            .map(|(_, (collection, member))| (member, collection))
            .filter(|(member, collection)| {
                !still_owed.contains(&(collection.clone(), member.clone()))
            })
            .collect();
        if base.is_empty() {
            if settled {
                if let Err(e) = self.sync_state.lock().await.save() {
                    warn!(error = %e, "membership removal reconcile: state save failed");
                }
            }
            return Ok(done);
        }
        let collections = nodespace_core::services::CollectionService::new(
            self.node_service.store(),
            &self.node_service,
        );
        // (member, collection, still a member here)
        let mut judged: Vec<(String, String, bool)> = Vec::new();
        let mut forgotten = false;
        for (member, collection) in base {
            if cancel.is_cancelled() {
                return Ok(done);
            }
            if !self
                .chat_gate
                .permits(Subject::Edge {
                    from: &member,
                    to: &collection,
                })
                .await
            {
                continue;
            }
            let node = self
                .node_service
                .get_node(&member)
                .await
                .map_err(|e| anyhow!(e.to_string()))?;
            match node {
                // The node is gone: its own delete took the edge.
                None => {
                    self.forget_member_of(&collection, &member).await;
                    forgotten = true;
                }
                // A person's membership is the roster, changed only by the people flows.
                Some(n) if nodespace_sync::node_kinds::is_person(&n.node_type) => {}
                Some(_) => {
                    // The collection is gone here: its own delete took the edge (or the
                    // reconnect reconcile dropped a collection the person can no longer
                    // read, keeping a document also filed elsewhere). That is not a
                    // removal of the membership, as for a gone member.
                    if self
                        .node_service
                        .get_node(&collection)
                        .await
                        .map_err(|e| anyhow!(e.to_string()))?
                        .is_none()
                    {
                        self.forget_member_of(&collection, &member).await;
                        forgotten = true;
                        continue;
                    }
                    let here = collections
                        .get_node_collections(&member)
                        .await
                        .map_err(|e| anyhow!(e.to_string()))?
                        .contains(&collection);
                    judged.push((member, collection, here));
                }
            }
        }
        if !judged.is_empty() {
            let pairs: Vec<(String, String)> = judged
                .iter()
                .map(|(m, c, _)| (m.clone(), c.clone()))
                .collect();
            let in_cloud = self.writer.member_of_edges_present(jwt, &pairs).await?;
            // The base says these were synced, the database no longer has them, the cloud
            // does: "removed here". A database that lost them without anyone removing them
            // (restored from a backup, rebuilt, damaged) looks exactly the same, and the
            // identity guard on the sync state may not have seen it (a file overwritten in
            // place). A removal made here is one note or a few; a batch past the limit is
            // not sent, whatever it looks like, and stays in the base for the next connect.
            let inferred = judged
                .iter()
                .filter(|(m, c, here)| !*here && in_cloud.contains(&(m.clone(), c.clone())))
                .count();
            let too_many = inferred > MAX_INFERRED_CLOUD_REMOVALS;
            if too_many {
                warn!(
                    inferred,
                    limit = MAX_INFERRED_CLOUD_REMOVALS,
                    "membership removal reconcile: more memberships look removed here than one reconcile may delete in the cloud (a restored or rebuilt database looks like this) — none deleted"
                );
            }
            for (member, collection, here) in judged {
                if cancel.is_cancelled() {
                    break;
                }
                let there = in_cloud.contains(&(member.clone(), collection.clone()));
                match (here, there) {
                    (true, true) => {}
                    (false, false) => {
                        self.forget_member_of(&collection, &member).await;
                        forgotten = true;
                    }
                    // Removed on this device, but not this many at once (see above).
                    (false, true) if too_many => {}
                    // Removed on this device.
                    (false, true) => match self
                        .writer
                        .delete_member_of(jwt, &member, &collection)
                        .await
                    {
                        Ok(WriteOutcome::Applied { .. }) => {
                            self.forget_member_of(&collection, &member).await;
                            forgotten = true;
                            done.removed_in_cloud += 1;
                        }
                        Ok(WriteOutcome::NotApplied) => {
                            warn!(member = %member, collection = %collection, "membership removal reconcile: the database refused the removal — kept in the cloud");
                            self.report_refused_removal(jwt, &member, &collection).await;
                        }
                        Err(e) => {
                            if !super::repeats_open_expiry(&e) {
                                warn!(member = %member, collection = %collection, error = %e, "membership removal reconcile: delete errored — retried next connect");
                            }
                        }
                    },
                    // Removed elsewhere.
                    (true, false) => {
                        let visible = self
                            .writer
                            .count_present(jwt, &[member.clone(), collection.clone()])
                            .await;
                        if !matches!(visible, Ok(2)) {
                            debug!(member = %member, collection = %collection, "membership removal reconcile: an endpoint is not visible in the cloud — not treated as a removal");
                            continue;
                        }
                        // Through the sync-tagged service, like the pull apply: the removal
                        // is the cloud's, so the push must not send it back.
                        match replicated_apply_service(&self.node_service)
                            .delete_relationship(&member, "member_of", &collection)
                            .await
                        {
                            Ok(()) => {
                                self.forget_member_of(&collection, &member).await;
                                forgotten = true;
                                done.removed_locally += 1;
                            }
                            Err(e) => {
                                warn!(member = %member, collection = %collection, error = %e, "membership removal reconcile: local removal errored — retried next connect")
                            }
                        }
                    }
                }
            }
        }
        if forgotten || settled {
            if let Err(e) = self.sync_state.lock().await.save() {
                warn!(error = %e, "membership removal reconcile: state save failed");
            }
        }
        if done != MemberOfReconcile::default() {
            info!(
                removed_locally = done.removed_locally,
                removed_in_cloud = done.removed_in_cloud,
                "membership removal reconcile: complete"
            );
        }
        Ok(done)
    }

    /// A removal made here was refused by the database: tell the person (see
    /// [`nodespace_sync::push::supabase::report_refused_removal`]).
    async fn report_refused_removal(&self, jwt: &str, member: &str, collection: &str) {
        let note_text = self
            .node_service
            .get_node(member)
            .await
            .ok()
            .flatten()
            .map(|n| n.content);
        nodespace_sync::push::supabase::report_refused_removal(
            self.conflicts.as_ref(),
            &self.writer,
            jwt,
            member,
            collection,
            note_text,
        )
        .await;
    }

    /// Record, for every membership of a content node that this device holds and the
    /// cloud holds too, that it is synced: the base [`Self::reconcile_member_of_removals`]
    /// judges a later removal against. Covers what a push by another path left
    /// unrecorded (the connect-time sweeps, memberships from before the base existed).
    async fn record_synced_memberships(
        &self,
        jwt: &str,
        cancel: &CancellationToken,
    ) -> anyhow::Result<()> {
        if !crate::sync_settings::get_sync_enabled(&self.node_service)
            .await
            .map_err(|e| anyhow!(e.to_string()))?
        {
            return Ok(());
        }
        let edges = self
            .node_service
            .store()
            .member_of_edges(1, &nodespace_sync::node_kinds::PERSON_KINDS)
            .await
            .map_err(|e| anyhow!(e.to_string()))?;
        let known: HashSet<String> = self
            .sync_state
            .lock()
            .await
            .edge_endpoints_snapshot()
            .into_keys()
            .collect();
        let mut unknown: Vec<(String, String)> = Vec::new();
        for (member, collection) in edges {
            if collection == nodespace_sync::push::LEGACY_DEFAULT_COLLECTION_ID
                || !is_migratable_id(&member)
                || !is_migratable_id(&collection)
                || known.contains(&nodespace_sync::push::postgrest::member_of_edge_id(
                    &collection,
                    &member,
                ))
            {
                continue;
            }
            if self
                .chat_gate
                .permits(Subject::Edge {
                    from: &member,
                    to: &collection,
                })
                .await
            {
                unknown.push((member, collection));
            }
        }
        if unknown.is_empty() || cancel.is_cancelled() {
            return Ok(());
        }
        let present = self.writer.member_of_edges_present(jwt, &unknown).await?;
        let mut st = self.sync_state.lock().await;
        for (member, collection) in &present {
            st.record_edge_endpoints(
                &nodespace_sync::push::postgrest::member_of_edge_id(collection, member),
                collection,
                member,
            );
        }
        if !present.is_empty() {
            if let Err(e) = st.save() {
                warn!(error = %e, "membership base record: state save failed");
            }
        }
        Ok(())
    }

    async fn forget_member_of(&self, collection: &str, member: &str) {
        self.sync_state.lock().await.forget_edge_endpoints(
            &nodespace_sync::push::postgrest::member_of_edge_id(collection, member),
        );
    }
}

/// Stable key for the session-scoped swept-memberships set. Matches the
/// `member_of_edge_id` argument order (collection first) for readability; it is
/// only ever compared against itself.
fn membership_key(collection: &str, member: &str) -> String {
    format!("{collection}:{member}")
}

/// Wake one minute INSIDE `refresh_if_due`'s proactive window (the single
/// library margin, `REFRESH_MARGIN`, 3 minutes) so the refresh actually fires
/// and the rotated token reaches the socket before expiry: 2 minutes before
/// expiry. Derived, not a second margin: it can never fall outside the window.
const WAKE_BEFORE_EXPIRY: ChronoDuration =
    ChronoDuration::seconds(nodespace_sync::auth::refresh::REFRESH_MARGIN.as_secs() as i64 - 60);
/// Never sleep less than this — guards against a busy loop on an already-expired
/// or oddly short token.
const IN_SESSION_MIN_SLEEP: Duration = Duration::from_secs(30);
/// How often the wait for the next refresh looks at the wall clock again. The wait is
/// timed on tokio's clock, which does not count the time a Mac spends asleep, so a
/// token that expired during a sleep is noticed at the next look, not after the
/// whole scheduled wait.
const WALL_CLOCK_CHECK_INTERVAL: Duration = Duration::from_secs(30);
/// Fewest seconds between two refreshes forced by the cloud saying the token expired:
/// a token the cloud keeps refusing gets one refresh per period, not a refresh loop.
const FORCED_REFRESH_MIN_SPACING: Duration = Duration::from_secs(120);
/// Back-off after a transient/debounced refresh failure before retrying.
const IN_SESSION_ERR_RETRY: Duration = Duration::from_secs(30);
/// Ceiling on a gate-directed wait (matches the refresh `Retry-After` cap).
const IN_SESSION_ERR_RETRY_MAX: Duration = Duration::from_secs(300);

/// Move tokio's clock past the in-session refresh's first sleep (the floor, for a token
/// close to expiry), so a test reaches the refresh without waiting it out. Only the
/// sleep is skipped: the clock runs again before the refresh goes out, so its HTTP
/// timeouts are real. Needs a current-thread runtime.
#[cfg(test)]
pub(super) async fn skip_to_the_in_session_refresh() {
    // Let a refresh task spawned just before reach its sleep.
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    tokio::time::pause();
    tokio::time::advance(IN_SESSION_MIN_SLEEP + Duration::from_secs(1)).await;
    tokio::time::resume();
}

/// How long to sleep before the next refresh, given the token's wall-clock expiry.
/// Pure so the schedule is unit-testable: `expires_at − WAKE_BEFORE_EXPIRY − now`,
/// floored at [`IN_SESSION_MIN_SLEEP`] (also covers already-expired tokens).
fn in_session_refresh_delay(expires_at: DateTime<Utc>, now: DateTime<Utc>) -> Duration {
    (expires_at - WAKE_BEFORE_EXPIRY - now)
        .to_std()
        .unwrap_or(IN_SESSION_MIN_SLEEP)
        .max(IN_SESSION_MIN_SLEEP)
}

/// Whether `entry` can authenticate a request now: it holds an access token that
/// has not expired.
fn authenticates(entry: &TokenEntry, now: DateTime<Utc>) -> bool {
    !entry.access_token.is_empty() && entry.expires_at > now
}

/// How long to wait after a transient/debounced refresh failure: until the
/// refresh gate's `retry_at` (a throttled Worker's `Retry-After`), never less
/// than a second and never more than [`IN_SESSION_ERR_RETRY_MAX`]; the fixed
/// [`IN_SESSION_ERR_RETRY`] when the gate records none. Pure for testing.
fn in_session_error_retry_delay(retry_at: Option<DateTime<Utc>>, now: DateTime<Utc>) -> Duration {
    match retry_at {
        Some(t) => (t - now)
            .to_std()
            .unwrap_or(Duration::ZERO)
            .clamp(Duration::from_secs(1), IN_SESSION_ERR_RETRY_MAX),
        None => IN_SESSION_ERR_RETRY,
    }
}

/// Why [`run_in_session_token_refresh`] stopped.
#[derive(Debug, PartialEq, Eq)]
enum InSessionRefreshEnd {
    /// Cancelled, the sync service gone, or nothing to refresh against.
    Stopped,
    /// Supabase Auth rejected the refresh token, or the session holds none, or the token
    /// store was emptied while the session ran: the live service was stopped, for the loop
    /// to end the session as expired. A store a sign-out emptied is not reported expired:
    /// the sign-out cancels the session before `end_rejected_session` can take the
    /// transition lock it holds.
    Rejected,
}

/// Whether the refresh is owed now by something other than the schedule: the wall clock
/// puts the token inside the refresh window (a wake from sleep), or the cloud refused a
/// request as expired and no forced refresh went out in the last
/// [`FORCED_REFRESH_MIN_SPACING`].
async fn refresh_owed_now(
    handles: &OrchestratorHandles,
    last_forced: Option<tokio::time::Instant>,
) -> bool {
    if let Some(entry) = handles.current_token().await {
        if entry.expires_at - WAKE_BEFORE_EXPIRY <= Utc::now() {
            return true;
        }
    }
    forced_refresh_owed(handles, last_forced).await
}

/// Record what is true of the expired sign-in, if one is recorded.
async fn set_expiry_next(handles: &OrchestratorHandles, next: SignInNext) {
    handles
        .sync_state
        .lock()
        .await
        .set_sign_in_expiry_next(next);
}

/// Whether the cloud has refused a request as expired and the spacing since the last
/// forced refresh allows another.
async fn forced_refresh_owed(
    handles: &OrchestratorHandles,
    last_forced: Option<tokio::time::Instant>,
) -> bool {
    last_forced.is_none_or(|t| t.elapsed() >= FORCED_REFRESH_MIN_SPACING)
        && handles.sync_state.lock().await.jwt_expired_reported()
}

/// Wait `dur` for the next refresh, unless the session is cancelled or the token store is
/// emptied first. With `watch_clock`, the wall clock is looked at every
/// [`WALL_CLOCK_CHECK_INTERVAL`] and the wait ends as soon as [`refresh_owed_now`].
/// `None` when the time came; otherwise how the in-session refresh ends.
async fn wait_for_the_refresh(
    handles: &OrchestratorHandles,
    token_tx: &watch::Sender<String>,
    cancel: &CancellationToken,
    stop_session: &CancellationToken,
    dur: Duration,
    last_forced: Option<tokio::time::Instant>,
    watch_clock: bool,
) -> Option<InSessionRefreshEnd> {
    let due = tokio::time::Instant::now() + dur;
    loop {
        // Registered before the store is read, so an emptying that lands after the read
        // still wakes the wait. A token set meanwhile (a sign-in, a rotation) keeps it.
        let store_changed = handles.token_store.wait_for_change();
        if handles.current_token().await.is_none() {
            return Some(stop_signed_out_session(stop_session));
        }
        let next_look = if watch_clock {
            due.min(tokio::time::Instant::now() + WALL_CLOCK_CHECK_INTERVAL)
        } else {
            due
        };
        tokio::select! {
            _ = cancel.cancelled() => return Some(InSessionRefreshEnd::Stopped),
            _ = tokio::time::sleep_until(next_look) => {
                if tokio::time::Instant::now() >= due
                    || (watch_clock && refresh_owed_now(handles, last_forced).await)
                {
                    return None;
                }
            }
            _ = store_changed => {
                // A token rotated outside this task (a `TriggerSync` refresh) must
                // reach the live bus now: the refresh below would find it not due and
                // never publish it, leaving the session on the old JWT past its expiry.
                publish_if_new(handles, token_tx).await;
            }
        }
    }
}

/// Publish the store's current access token on the live bus when it is not the one
/// already there. A closed bus (the sync service is gone) is noticed by the next
/// publish after a refresh, as before.
async fn publish_if_new(handles: &OrchestratorHandles, token_tx: &watch::Sender<String>) {
    if let Some(entry) = handles.current_token().await {
        if !entry.access_token.is_empty() && entry.access_token != *token_tx.borrow() {
            token_tx.send_replace(entry.access_token);
            info!("in-session refresh: token rotated elsewhere published to live sync");
        }
    }
}

/// The token store is empty while the session runs: no sign-in is left to renew its token
/// (a refresh rejected outside the session, such as `TriggerSync`'s, or a sign-out). Stop
/// the live service so the loop ends the session instead of letting it run on with its old
/// email and status.
fn stop_signed_out_session(stop_session: &CancellationToken) -> InSessionRefreshEnd {
    warn!("in-session refresh: the token store was emptied — stopping the live session");
    stop_session.cancel();
    InSessionRefreshEnd::Rejected
}

/// Keep one live sync connection's access token fresh for its WHOLE lifetime —
/// not just at orchestrator-iteration boundaries — and publish each rotation on
/// the live token bus (`token_tx`) so the realtime channel (leave+re-join via
/// `with_token_source`) and the push path switch to the new
/// JWT *before* the old one is rejected. Without this the seed token expired
/// (~60 min), realtime's `phx_join` was rejected, and the internal reconnect loop
/// spun on the stale token forever (the iteration never returned to refresh) —
/// sync silently died until a manual restart.
///
/// The session therefore lasts **until logout** (or until the refresh token dies),
/// never the access-token lifetime. Single auth owner: it refreshes through the
/// same `token_store` + `refresh_lock` as the boundary refresh (Step 1.5) via
/// `refresh_if_due`, which redeems the refresh grant directly at Supabase Auth
/// (the only path) — so the two never race the rotating refresh token and the
/// session survives past the access-token lifetime. Stops on cancel or a
/// closed bus (sync service gone). A dead refresh token, or a token store emptied
/// while the session runs (a refresh rejected outside it, such as `TriggerSync`'s,
/// or a sign-out), also stops the live service ([`InSessionRefreshEnd::Rejected`]):
/// the store is watched through every wait, so that happens at once.
async fn run_in_session_token_refresh(
    handles: OrchestratorHandles,
    user_id: String,
    token_tx: watch::Sender<String>,
    cancel: CancellationToken,
    stop_session: CancellationToken,
) -> InSessionRefreshEnd {
    // Set after a transient failure whose wait was already served, so the next
    // pass retries straight away instead of also sleeping the (30s-floored)
    // expiry schedule on top of a `Retry-After`.
    let mut retry_now = false;
    let mut last_forced: Option<tokio::time::Instant> = None;
    loop {
        // Sleep until shortly before the current token expires.
        let sleep_dur = match handles.current_token().await {
            Some(_) if retry_now => Duration::ZERO,
            Some(entry) => in_session_refresh_delay(entry.expires_at, Utc::now()),
            None => return stop_signed_out_session(&stop_session),
        };
        retry_now = false;
        if let Some(end) = wait_for_the_refresh(
            &handles,
            &token_tx,
            &cancel,
            &stop_session,
            sleep_dur,
            last_forced,
            true,
        )
        .await
        {
            return end;
        }

        // The cloud refused a request as expired: refresh now, once, whatever the wall
        // clock says (it may be skewed), through the same gate as the scheduled refresh.
        let forced = forced_refresh_owed(&handles, last_forced).await;
        let attempt = if forced {
            last_forced = Some(tokio::time::Instant::now());
            warn!("in-session refresh: the cloud said the access token expired — refreshing now");
            set_expiry_next(&handles, SignInNext::Refreshing).await;
            handles.refresh_now(&user_id).await
        } else {
            handles.refresh_if_due(&user_id).await
        };
        let Some(result) = attempt else {
            // No Supabase URL or anon key configured — a real Sync config never hits
            // this. Nothing to refresh against, so the access token will expire; log
            // clearly rather than spin the outer loop on silent 401s.
            warn!(
                "in-session refresh: Supabase URL or anon key not configured — session cannot be \
                 refreshed; sync will stop when the access token expires. Restart to re-authenticate"
            );
            return InSessionRefreshEnd::Stopped;
        };
        match result {
            Ok(RefreshOutcome::Refreshed) => {
                // A refusal seen while this refresh ran was of the token it replaced.
                handles.sync_state.lock().await.take_jwt_expired();
                super::note_sign_in_expiry_ended(&handles.sync_state, super::ExpiryEnd::Refreshed)
                    .await;
                // The rotated refresh token was saved by the refresh itself.
                match handles.current_token().await {
                    Some(entry) => {
                        // Publishing drives the realtime leave+re-join and rotates the
                        // push JWT. A closed bus means the sync
                        // service is gone — stop.
                        if token_tx.send(entry.access_token).is_err() {
                            return InSessionRefreshEnd::Stopped;
                        }
                        info!("in-session refresh: rotated token published to live sync");
                    }
                    // Emptied by a sign-out or a rejected refresh meanwhile: no sign-in
                    // is left to renew the session's token, as when the wait sees it.
                    None => return stop_signed_out_session(&stop_session),
                }
            }
            // Not due yet (clock skew, or a rotation elsewhere); the next loop
            // recomputes the sleep. A rotated token still has to reach the bus.
            Ok(RefreshOutcome::Skipped) => {
                set_expiry_next(&handles, SignInNext::Waiting).await;
                publish_if_new(&handles, &token_tx).await
            }
            // Refresh token is dead / absent (a rotated-out token, a server-side
            // revoke, or an injected access-token session with no refresh token).
            // The store has been cleared and AuthState is ReauthRequired. The live
            // service would otherwise run on until the access token expires and then
            // keep retrying with it, so it is stopped here and the loop ends the
            // session as expired. Nothing awaits between the stop and the return: the
            // answer is in place before the loop's teardown aborts this task.
            Ok(RefreshOutcome::ReauthRequired) => {
                super::note_sign_in_needs_person(&handles.sync_state).await;
                warn!(
                    "in-session refresh: session can no longer be refreshed (refresh token \
                     dead or absent) — stopping the live session"
                );
                stop_session.cancel();
                return InSessionRefreshEnd::Rejected;
            }
            Err(e) => {
                set_expiry_next(&handles, SignInNext::RetryLater).await;
                // Transient / debounced. Wait out the gate's retry-at, which
                // carries a throttled Worker's `Retry-After`; fall back to the
                // fixed backoff when no delay is recorded.
                let retry_at = handles.refresh_lock.lock().await.retry_at();
                let wait = in_session_error_retry_delay(retry_at, Utc::now());
                warn!(
                    error = %e,
                    retry_in_secs = wait.as_secs(),
                    "in-session refresh: the refresh failed — will try again"
                );
                if let Some(end) = wait_for_the_refresh(
                    &handles,
                    &token_tx,
                    &cancel,
                    &stop_session,
                    wait,
                    last_forced,
                    false,
                )
                .await
                {
                    return end;
                }
                retry_now = true;
            }
        }
    }
}

/// The pill text for a session that must not start against a workspace in this standing, or
/// `None` when it may.
fn workspace_pause_detail(standing: nodespace_sync::typed_wire::Standing) -> Option<&'static str> {
    use nodespace_sync::typed_wire::Standing;
    match standing {
        Standing::Upgraded => None,
        Standing::Behind(_) => Some(
            "This workspace has not been upgraded for this version of Sync. Sync is paused for it until it is.",
        ),
        Standing::Unknown => Some(
            "Sync could not check this workspace's version and is paused for it. It will try again.",
        ),
    }
}

/// Ask the workspace for its `typed_wire_level()` and record the answer. A workspace that
/// does not report the capability reads as level 0; one that cannot be asked leaves the
/// handle without a fresh answer (see [`nodespace_sync::typed_wire::Standing`]).
async fn settle_typed_wire(
    config: &SyncConfig,
    jwt: &str,
    typed_wire: &nodespace_sync::typed_wire::TypedWire,
) {
    let probe =
        nodespace_sync::typed_wire::probe(&config.base_url, &config.anon_key, &config.schema, jwt)
            .await;
    typed_wire.record(&probe, &config.schema);
}

/// Push-side resolver: `node_id` → cloud-row payload. First push (version 1) has
/// no expected cloud version ⇒ atomic node+`member_of` into the collection. The
/// row carries the columns the tenant `nodes` table has, including
/// `lifecycle_status` (trash/archive, S7); `title` stays local-only (derived).
fn build_fetch(
    node_service: Arc<NodeService>,
    collection: String,
    sync_state: Option<Arc<Mutex<SyncStateManager>>>,
) -> impl Fn(String) -> Pin<Box<dyn Future<Output = anyhow::Result<Option<PushNode>>> + Send>>
       + Send
       + Sync
       + 'static {
    move |node_id: String| {
        let ns = node_service.clone();
        let collection = collection.clone();
        let sync_state = sync_state.clone();
        Box::pin(async move {
            let Some(node) = ns
                .get_node(&node_id)
                .await
                .map_err(|e| anyhow!(e.to_string()))?
            else {
                return Ok(None);
            };
            // TEXT `nodes.id` column: the id (date page `YYYY-MM-DD`, core-schema
            // slug, or UUID) is pushed verbatim — no mapping, no `__sym_id` marker
            // (ADR-037). Both daemons push the same date page under the same
            // TEXT id, so their writes converge and child edges' FK resolves.
            // The single shared cloud-row builder — id / node_type / content /
            // properties / version / lifecycle_status (trash-archive, S7) /
            // modified_at (the LWW tie-break; without it cloud degrades to
            // local-wins). It strips localOnly properties inside (ADR-061 §6/§7),
            // so the live push and the connect-heal sweep
            // both route through one point — none can leak them (e.g. a PTY
            // capture's raw transcript / agent session id). `title` stays local.
            super::apply::ensure_local_only_chain(&ns, &node.node_type)
                .await
                .map_err(|e| anyhow!("localOnly chain of {}: {e}", node.node_type))?;
            let row = nodespace_sync::migration::push::node_row(&node);
            // OCC base = local.version - 1, valid only for the single-writer-per-
            // node pattern (cloud's version tracks local's previous push). This is
            // the load-bearing OCC `expected` value now, not a slice shortcut — a
            // concurrent cross-writer edit makes the UPDATE miss, which is resolved
            // by the ConflictResolver; a NotApplied UPDATE must be resolved there,
            // or the edit is lost.
            let expected = if node.version <= 1 {
                None
            } else {
                Some(node.version - 1)
            };
            // Always carry the collection (not only on first push). On an UPDATE
            // that finds the cloud row ABSENT — the create-race: a node typed into
            // fast bumps its local version past 1 before its create event's push
            // ran, so it takes the UPDATE path and was never inserted — the
            // conflict path re-inserts it atomically with member_of, and needs the
            // collection to do so.
            //
            // The collection is the one the note is filed into HERE, read from the local
            // memberships, not only the workspace's configured landing collection: a note
            // created inside a collection reaches the cloud filed in it, in the one atomic
            // insert. Sent unfiled and filed by a later `member_of` write, a note of a
            // restricted collection is visible to every member in between, including one
            // the collection excludes. A read that fails is an error (the push is offered
            // again), never a guess that sends the note unfiled.
            let collection_id =
                nodespace_sync::push::resolve_landing_collection(&ns, &node_id, &collection)
                    .await?;
            // Local parent (its has_child parent), for structural-conflict
            // detection AND, on a resolved structural win, the move repair
            // (`repush_parent_move`). `LocalParent::from_lookup` keeps a failed
            // lookup (store contention, a transient error) distinct from a
            // genuine root — folding it into `None` here would let the repair
            // read "the lookup failed" as "this node moved to root" and delete
            // the node's real cloud parent edge.
            let local_parent_id =
                LocalParent::from_lookup(ns.get_parent(&node_id).await.map(|p| p.map(|n| n.id)));
            if local_parent_id == LocalParent::Unknown {
                warn!(
                    node_id = %node_id,
                    "supabase push: local parent lookup failed — treating as unknown, not root"
                );
            }
            // The parent edge's own time, the evidence of which side's move is newer
            // (the node's time also moves with every text edit). A failed read is
            // "no evidence", never a guess.
            // The order of the link to the parent, sent with the link when the node goes in
            // under its parent (a first push carries both in one write).
            let local_parent_order =
                nodespace_sync::push::local_parent_order(&ns, &local_parent_id, &node_id).await;
            let local_parent_edge_modified_at =
                nodespace_sync::push::supabase::local_parent_edge_time(
                    &ns,
                    sync_state.as_deref(),
                    &node_id,
                )
                .await
                .ok()
                .flatten();
            Ok(Some(PushNode {
                row,
                expected_cloud_version: expected,
                collection_id,
                version: node.version,
                local_modified_at: node.modified_at,
                local_parent_id,
                local_parent_order,
                local_parent_edge_modified_at,
            }))
        }) as Pin<Box<dyn Future<Output = anyhow::Result<Option<PushNode>>> + Send>>
    }
}

async fn wait_or_cancel(cancel: &CancellationToken, dur: Duration) {
    tokio::select! {
        _ = cancel.cancelled() => {},
        _ = tokio::time::sleep(dur) => {},
    }
}

/// Seed a resumed Sync session into the
/// orchestrator handles so the proactive-refresh step mints a fresh JWT and starts
/// sync with no sign-in UI. Loads the saved **refresh token** into the token bus as
/// an already-expired entry (so the first refresh tick fires immediately); the
/// refresh grant targets the Worker host from the plist environment. A revoked/expired token
/// simply fails that refresh → the orchestrator surfaces `ReauthRequired` and falls
/// back to a normal sign-in (no crash, no spin). A transient failure keeps the entry,
/// and the orchestrator retries the refresh before it starts the session. Identity
/// correctness on resume is guaranteed by the reconciling bind (1a); the
/// tenant-recognition gate is S4.
pub async fn seed_resumed_session(
    handles: &OrchestratorHandles,
    session: crate::auth::session::PersistedSession,
) {
    handles
        .token_store
        .set(TokenEntry {
            access_token: String::new(),
            refresh_token: Some(session.refresh_token),
            expires_at: chrono::Utc::now(),
        })
        .await;
}

/// Boot-time auto-signin path (dev/test). Starts the orchestrator without a
/// browser on a pre-acquired access token (`NODESPACED_SYNC_ACCESS_TOKEN`, minted
/// by the admin magic-link script against the NON-production Supabase project).
/// Used by the two-daemon smokes that can't open a browser. There is no password
/// grant. Compiled out of release builds together with the flag and the variable.
#[cfg(debug_assertions)]
pub struct AutoSignin {
    pub config: SyncConfig,
    pub node_service: Arc<NodeService>,
    pub status_tx: watch::Sender<SyncStatusEvent>,
    /// Records the boot session against the default database so a later switch can
    /// stop it (single-active sync); mints the session's child cancel token.
    pub registrar: super::SessionRegistrar,
    /// Registry id of the default database this boot session syncs.
    pub db_id: String,
    pub handles: OrchestratorHandles,
}

#[cfg(debug_assertions)]
impl AutoSignin {
    pub async fn run(self) -> anyhow::Result<()> {
        // Defense in depth: `main` already refuses to start with this combination.
        if let Some(reason) = self.config.dev_token_refusal() {
            anyhow::bail!(reason);
        }
        let _ = self.status_tx.send(SyncStatusEvent {
            state: PbState::Authenticating as i32,
            detail: "auto-signin: injected access token".into(),
            ..Default::default()
        });

        let access_token = self.config.access_token.clone();
        anyhow::ensure!(
            !access_token.is_empty(),
            "auto-signin: NODESPACED_SYNC_ACCESS_TOKEN is not set (there is no password sign-in)"
        );
        // An injected access token carries no refresh token, so it rides out its
        // lifetime and then escalates to ReauthRequired; a restart re-runs this
        // boot path.
        self.handles
            .token_store
            .set(TokenEntry {
                access_token,
                refresh_token: None,
                expires_at: Utc::now() + ChronoDuration::seconds(3600),
            })
            .await;
        let _ = self.handles.auth_state_tx.send(AuthState::Authenticated);

        let child = self
            .registrar
            .begin(self.db_id, self.config.schema.clone())
            .await;
        spawn_orchestrator(
            self.handles,
            self.node_service,
            self.config,
            self.status_tx,
            child,
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::{ReauthReason, RefreshGate, TokenStore};
    use nodespace_core::NodeFilter;
    use nodespace_sync::migration::push::push_children_edges_limited;
    use nodespace_sync::state::SyncStateManager;
    use std::time::Instant;
    use tokio::sync::Semaphore;

    fn ts(s: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
    }

    #[test]
    fn a_rejected_refresh_carries_the_session_expired_reason() {
        let ev = session_expired_event();
        assert_eq!(ev.state, PbState::AuthRequired as i32);
        assert_eq!(ev.reason, PbReason::SessionExpired as i32);
    }

    #[test]
    fn an_expired_session_clears_the_email_the_stream_stamps() {
        let (email_tx, email_rx) = tokio::sync::watch::channel("me@example.com".to_string());
        let (status_tx, status_rx) = tokio::sync::watch::channel(SyncStatusEvent::default());
        announce_session_expired(&email_tx, &status_tx, &CancellationToken::new());
        assert!(email_rx.borrow().is_empty());
        assert_eq!(status_rx.borrow().reason, PbReason::SessionExpired as i32);
    }

    /// A cancelled session announces nothing: whoever cancelled it owns the email and the
    /// status it leaves.
    #[test]
    fn a_cancelled_session_announces_no_expiry() {
        let (email_tx, email_rx) = tokio::sync::watch::channel("me@example.com".to_string());
        let (status_tx, status_rx) = tokio::sync::watch::channel(SyncStatusEvent::default());
        let cancelled = CancellationToken::new();
        cancelled.cancel();
        announce_session_expired(&email_tx, &status_tx, &cancelled);
        assert_eq!(email_rx.borrow().as_str(), "me@example.com");
        assert_eq!(status_rx.borrow().reason, PbReason::Unspecified as i32);
    }

    #[tokio::test]
    async fn parked_rows_are_retried_on_a_schema_event_or_a_lagged_channel_only() {
        use tokio::sync::broadcast::error::RecvError;
        let envelope = |event: DomainEvent| EventEnvelope {
            event,
            metadata: nodespace_core::EventMetadata {
                source_client_id: None,
                playbook_context: None,
            },
        };
        let created = |ty: &str| DomainEvent::NodeCreated {
            node_id: "n".into(),
            node_type: ty.into(),
        };
        let updated = |ty: &str| DomainEvent::NodeUpdated {
            node_id: "n".into(),
            node_type: ty.into(),
            node: nodespace_core::Node::new(ty.into(), String::new(), serde_json::json!({})),
            changed_properties: Vec::new(),
        };
        assert!(should_retry_parked(&Ok(envelope(created("schema")))));
        assert!(should_retry_parked(&Ok(envelope(updated("schema")))));
        assert!(should_retry_parked(&Err(RecvError::Lagged(3))));
        assert!(!should_retry_parked(&Err(RecvError::Closed)));
        assert!(!should_retry_parked(&Ok(envelope(created("text")))));
        assert!(!should_retry_parked(&Ok(envelope(updated("text")))));
    }

    #[test]
    fn the_parked_pill_overlays_only_connected_publishes_on_change_and_restores() {
        let event = |state: PbState, detail: &str| SyncStatusEvent {
            state: state as i32,
            detail: detail.to_string(),
            user_email: "a@x".into(),
            ..Default::default()
        };
        let connected = event(PbState::Connected, "all good");
        let mut overlay = None;
        // Over a connected status: the error state with the text, keeping the rest.
        let shown = parked_pill_step(&connected, Some("N items. Declare: text.f"), &mut overlay)
            .expect("overlaid");
        assert_eq!(shown.state, PbState::Error as i32);
        assert_eq!(shown.detail, "N items. Declare: text.f");
        assert_eq!(shown.user_email, "a@x");
        // The same text again publishes nothing (no duplicate event per tick).
        assert!(parked_pill_step(&shown, Some("N items. Declare: text.f"), &mut overlay).is_none());
        // A changed text updates it, over the status it replaced.
        let changed =
            parked_pill_step(&shown, Some("M items. Declare: text.g"), &mut overlay).unwrap();
        assert_eq!(changed.detail, "M items. Declare: text.g");
        // Nothing parked and the notice still showing: the connected status comes back.
        let restored = parked_pill_step(&changed, None, &mut overlay).expect("restored");
        assert_eq!(restored.state, PbState::Connected as i32);
        assert_eq!(restored.detail, "all good");
        assert!(overlay.is_none());
        // Nothing parked and nothing of ours showing: nothing to publish.
        assert!(parked_pill_step(&connected, None, &mut overlay).is_none());

        // Never over another state: an error, offline, syncing, a bind failure.
        for other in [
            event(PbState::Error, "bind failed"),
            event(PbState::Disconnected, ""),
            event(PbState::Connecting, ""),
            event(PbState::Syncing, "5%"),
            event(PbState::AuthRequired, ""),
        ] {
            let mut overlay = None;
            assert!(parked_pill_step(&other, Some("text"), &mut overlay).is_none());
            assert!(overlay.is_none());
        }
        // Another status replaced the notice meanwhile: releasing the rows does not clobber it.
        let mut overlay = None;
        parked_pill_step(&connected, Some("text"), &mut overlay).unwrap();
        let syncing = event(PbState::Syncing, "5%");
        assert!(parked_pill_step(&syncing, None, &mut overlay).is_none());

        // The bridge re-emits Connected over the notice: it is put back at once.
        let mut overlay = None;
        parked_pill_step(&connected, Some("text"), &mut overlay).unwrap();
        let again = parked_pill_step(&connected, Some("text"), &mut overlay).expect("re-overlaid");
        assert_eq!(again.state, PbState::Error as i32);
    }

    #[test]
    fn a_status_published_in_between_is_not_overwritten_by_the_notice() {
        let event = |detail: &str| SyncStatusEvent {
            state: PbState::Connected as i32,
            detail: detail.into(),
            ..Default::default()
        };
        let (tx, _rx) = watch::channel(event("seen"));
        let cancel = CancellationToken::new();
        // Someone publishes after the notice's decision was made from "seen".
        tx.send_modify(|now| *now = event("newer"));
        assert!(!publish_if_unchanged(
            &tx,
            &cancel,
            &event("seen"),
            event("notice")
        ));
        assert_eq!(tx.borrow().detail, "newer");
        assert!(publish_if_unchanged(
            &tx,
            &cancel,
            &event("newer"),
            event("notice")
        ));
        assert_eq!(tx.borrow().detail, "notice");
        // And never after the session was cancelled.
        cancel.cancel();
        assert!(!publish_if_unchanged(
            &tx,
            &cancel,
            &event("notice"),
            event("late")
        ));
    }

    #[test]
    fn terminal_pill_maps_state_to_the_documented_copy() {
        // Removal → EVICTED with the removed copy (the app adds "Sign out and unbind").
        let (state, detail, reason) = terminal_pill(TerminalState::Removed);
        assert_eq!(state, PbState::Evicted);
        assert_eq!(reason, PbReason::Removed);
        assert_eq!(detail, "You have been removed from this workspace.");
        // Suspension → the state the app shows as the suspended message.
        let (state, detail, reason) = terminal_pill(TerminalState::Suspended);
        assert_eq!(state, PbState::SubscriptionExpired);
        assert_eq!(reason, PbReason::Suspended);
        assert_eq!(
            detail,
            "Sync is suspended. Please contact your admin or owner."
        );
        // The two states carry distinct pill states (not collapsed to ERROR).
        assert_ne!(PbState::Evicted, PbState::SubscriptionExpired);
    }

    #[test]
    fn permanent_push_rejection_only_poisons_check_constraints() {
        use nodespace_sync::push::postgrest::{classify_insert, classify_mutation};
        let check_body =
            r#"{"code":"23514","message":"only the creator may grant admin on open collection"}"#;
        // The observed runaway: pushing another user's node fails a 23514 CHECK
        // constraint identically forever -> permanent, poison it (insert and update).
        assert!(is_permanent_push_rejection(
            &classify_insert(400, check_body, 1).unwrap_err()
        ));
        assert!(is_permanent_push_rejection(
            &classify_mutation(400, check_body, 1).unwrap_err()
        ));
        // Transient network errors must stay retryable.
        assert!(!is_permanent_push_rejection(&anyhow::anyhow!(
            "connection reset by peer"
        )));
        // A missing-FK (23503) can land once the parent is pushed - not permanent.
        assert!(!is_permanent_push_rejection(
            &classify_insert(409, r#"{"code":"23503","message":"foreign key"}"#, 1).unwrap_err()
        ));
        // Digits 23514 in the TEXT of a different failure (an echoed row, a uuid
        // segment, a note's own content) are not a CHECK violation.
        assert!(!is_permanent_push_rejection(
            &classify_insert(
                500,
                r#"{"code":"XX000","message":"Failing row contains (a23514b, note 23514)"}"#,
                1
            )
            .unwrap_err()
        ));
        assert!(!is_permanent_push_rejection(
            &classify_mutation(409, r#"{"code":"23505","details":"Key (id)=(23514-1)"}"#, 1)
                .unwrap_err()
        ));
        assert!(!is_permanent_push_rejection(&anyhow::anyhow!(
            "PostgREST INSERT failed: HTTP 400: {{\"code\":\"23514\"}}"
        )));
    }

    const CHECK_REFUSAL: &str =
        r#"{"code":"23514","message":"only the creator may grant admin on open collection"}"#;

    fn node_posts(seen: &Arc<std::sync::Mutex<Vec<SeenRequest>>>, id: &str) -> usize {
        seen.lock()
            .unwrap()
            .iter()
            .filter(|(m, p, b)| {
                b.contains(id)
                    && m == "POST"
                    && (p.starts_with("/rest/v1/nodes")
                        || p.starts_with("/rest/v1/rpc/insert_node"))
            })
            .count()
    }

    /// A genuine CHECK refusal parks the note, and a new local edit re-arms it: the
    /// refusal can depend on what the edit fixes.
    #[tokio::test]
    async fn a_poisoned_note_is_pushed_again_after_a_new_local_edit() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, id) = local_node_with_edits(dir.path(), &[]).await;
        let script: Arc<CloudScript> = Arc::new(|method, path| match method {
            "POST"
                if path.starts_with("/rest/v1/nodes")
                    || path.starts_with("/rest/v1/rpc/insert_node") =>
            {
                (400, CHECK_REFUSAL.to_string())
            }
            _ => (200, "[]".to_string()),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, _state) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let cancel = CancellationToken::new();

        ctx.push_unsynced_once("jwt", &cancel).await.unwrap();
        assert_eq!(node_posts(&seen, &id), 1);
        assert!(ctx.poisoned.lock().await.contains_key(&id));

        // Nothing changed: the sweep converges without re-sending.
        ctx.push_unsynced_once("jwt", &cancel).await.unwrap();
        assert_eq!(
            node_posts(&seen, &id),
            1,
            "an unchanged poisoned note is skipped"
        );

        let current = ns.get_node(&id).await.unwrap().unwrap();
        ns.update_node(
            &id,
            current.version,
            nodespace_core::NodeUpdate {
                content: Some("fixed".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        ctx.push_unsynced_once("jwt", &cancel).await.unwrap();
        assert_eq!(
            node_posts(&seen, &id),
            2,
            "a new local edit is offered again"
        );
    }

    /// A transient failure whose body merely contains the digits is never poisoned.
    #[tokio::test]
    async fn a_failure_whose_text_contains_23514_does_not_poison_the_note() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, id) = local_node_with_edits(dir.path(), &[]).await;
        let script: Arc<CloudScript> = Arc::new(|method, path| match method {
            "POST"
                if path.starts_with("/rest/v1/nodes")
                    || path.starts_with("/rest/v1/rpc/insert_node") =>
            {
                (
                    500,
                    r#"{"code":"XX000","message":"Failing row contains (23514)"}"#.to_string(),
                )
            }
            _ => (200, "[]".to_string()),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, _state) = scripted_sweep_ctx(&base, ns, dir.path().join("state.json"));
        let cancel = CancellationToken::new();

        let retry = ctx.push_unsynced_once("jwt", &cancel).await.unwrap();
        assert!(retry, "a transient failure asks for another attempt");
        assert!(!ctx.poisoned.lock().await.contains_key(&id));
        ctx.push_unsynced_once("jwt", &cancel).await.unwrap();
        assert_eq!(node_posts(&seen, &id), 2, "the note is retried");
    }

    fn envelope(event: DomainEvent, source: Option<&str>) -> EventEnvelope {
        EventEnvelope {
            event,
            metadata: nodespace_core::EventMetadata {
                source_client_id: source.map(|s| s.to_string()),
                playbook_context: None,
            },
        }
    }

    /// Sweep trigger: fire only on LOCAL node-CREATE events. Sync-applied
    /// creates (L1 origin tag) and updates/deletes must not arm the sweep, or it
    /// re-fires on everything we pull down and on edits the live path already
    /// handles.
    #[test]
    fn unsynced_sweep_triggers_only_on_local_node_create() {
        let created = || DomainEvent::NodeCreated {
            node_id: "n1".into(),
            node_type: "text".into(),
        };
        // A local create (desktop UI / import) — the trigger case.
        assert!(is_local_node_create(&envelope(
            created(),
            Some("desktop-ui")
        )));
        assert!(is_local_node_create(&envelope(created(), None)));
        // A sync-applied create (pull path) carries the sync-service origin → skip.
        assert!(!is_local_node_create(&envelope(
            created(),
            Some(nodespace_sync::echo::SYNC_SERVICE_CLIENT_ID)
        )));
        // A delete is not a create — never the trigger.
        assert!(!is_local_node_create(&envelope(
            DomainEvent::NodeDeleted {
                id: "n1".into(),
                node_type: "text".into(),
            },
            Some("desktop-ui"),
        )));
    }

    /// Single-active sync (ADR-053): `begin` cancels the session it replaces so at
    /// most one orchestrator loop runs. The token from the first `begin` is
    /// cancelled by the second; the second's token stays live.
    #[tokio::test]
    async fn session_registrar_begin_cancels_the_previous_session() {
        let dir = tempfile::tempdir().unwrap();
        let registrar = super::super::SessionRegistrar::for_test(
            CancellationToken::new(),
            dir.path().join("tenants.json"),
        );
        let first = registrar.begin("db-a".into(), "tenant_a".into()).await;
        assert!(!first.is_cancelled(), "first session starts live");
        let second = registrar.begin("db-b".into(), "tenant_b".into()).await;
        assert!(
            first.is_cancelled(),
            "starting a new session cancels the previous one (single-active)"
        );
        assert!(!second.is_cancelled(), "the new session is live");
    }

    /// Consent gate: the push sweep must upload nothing until the user opts into cloud
    /// sync, or a fresh install's whole graph would route into the shared public tenant.
    /// A local TCP listener stands in for the cloud — the sweep connects to it only once
    /// `sync_enabled` is set, so the flag distinguishes "gated" from "uploading".
    #[tokio::test]
    async fn push_sweep_uploads_nothing_until_sync_is_enabled() {
        use nodespace_core::SqliteStore;
        use std::sync::atomic::{AtomicBool, Ordering};

        // Stand-in cloud endpoint: accept every connection, flag it, and drop the socket
        // so the client's push errors out fast (best-effort → swallowed) rather than
        // hanging on a response that never comes.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let connected = Arc::new(AtomicBool::new(false));
        let flag = connected.clone();
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                flag.store(true, Ordering::SeqCst);
                drop(socket);
            }
        });

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );

        let writer = PostgrestWriter::new(
            PostgrestConfig::new(format!("http://{addr}"), "anon", "tenant_test").with_typed_wire(
                nodespace_sync::typed_wire::TypedWire::with_level(
                    nodespace_sync::typed_wire::REQUIRED_LEVEL,
                ),
            ),
            Arc::new(EchoGuard::new()),
        );
        let ctx = PushSweepContext {
            writer,
            node_service: ns.clone(),
            sync_state: Arc::new(Mutex::new(
                SyncStateManager::load(dir.path().join("state.json")).unwrap(),
            )),
            cloud_time: Arc::new(CloudTimeCache::new()),
            echo: Arc::new(EchoGuard::new()),
            collection: "c0000000-0000-0000-0000-000000000001".to_string(),
            catch_up: Arc::new(Notify::new()),
            poisoned: Arc::new(Mutex::new(HashMap::new())),
            swept_memberships: Default::default(),
            swept_mentions: Default::default(),
            edge_retry: Default::default(),
            settled_at_local_version: Default::default(),
            conflicts: None,
            chat_gate: ChatGate::by_type_only(),
            reconcile_backoff: Default::default(),
            refused_links_checked: Default::default(),
        };
        let cancel = CancellationToken::new();

        // Fresh install (`sync_enabled` defaults false): the gate short-circuits before
        // any network I/O, so the stand-in cloud is never contacted.
        ctx.push_unsynced_once("jwt", &cancel).await.unwrap();
        assert!(
            !connected.load(Ordering::SeqCst),
            "no bytes leave the device while sync is disabled"
        );

        // Opt in → the sweep now reaches the cloud (the stand-in accepts the connection).
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        ctx.push_unsynced_once("jwt", &cancel).await.unwrap();
        for _ in 0..100 {
            if connected.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            connected.load(Ordering::SeqCst),
            "once opted in, the sweep uploads the unsynced graph"
        );
    }

    /// A member's local seeded person is never pushed: the sweep sends the other
    /// nodes and leaves the seed alone.
    #[tokio::test]
    async fn push_sweep_never_sends_the_members_local_seeded_person() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, other) = local_node_with_edits(dir.path(), &[]).await;
        let seed = super::super::bind::local_person(&ns)
            .await
            .unwrap()
            .expect("core seeds a person")
            .id;
        assert_ne!(seed, other);

        let script: Arc<CloudScript> = Arc::new(|method, _path| match method {
            "POST" => (201, String::new()),
            "GET" => (200, "[]".to_string()),
            _ => (200, "[]".to_string()),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        sync_state.lock().await.set_bind_record("Acme", Some(&seed));

        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        assert!(
            requests.iter().any(|(_, _, body)| body.contains(&other)),
            "an ordinary node is pushed: {requests:?}"
        );
        assert!(
            requests
                .iter()
                .all(|(_, path, body)| !body.contains(&seed) && !path.contains(&seed)),
            "the seeded person is not sent: {requests:?}"
        );
    }

    /// Core's built-in items (a seeded root and the text beneath it) are identical on
    /// every install and stay on the device; the person's own nodes are pushed.
    #[tokio::test]
    async fn push_sweep_sends_a_seeded_root_without_its_seed_state_or_body() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, own) = local_node_with_edits(dir.path(), &[]).await;
        let root = ns
            .create_node_with_parent(nodespace_core::services::CreateNodeParams {
                id: None,
                node_type: "text".into(),
                content: "built-in root".into(),
                parent_id: None,
                position: nodespace_core::services::InsertPositionOwned::End,
                properties: serde_json::json!({"_seed": {"key": "k"}}),
                lifecycle_status: None,
            })
            .await
            .unwrap();
        let child = ns
            .create_node_with_parent(nodespace_core::services::CreateNodeParams {
                id: None,
                node_type: "text".into(),
                content: "built-in guidance".into(),
                parent_id: Some(root.clone()),
                position: nodespace_core::services::InsertPositionOwned::End,
                properties: serde_json::json!({}),
                lifecycle_status: None,
            })
            .await
            .unwrap();

        let tool = ns
            .create_node_with_parent(nodespace_core::services::CreateNodeParams {
                id: None,
                node_type: "tool-native".into(),
                content: "a native tool".into(),
                parent_id: None,
                position: nodespace_core::services::InsertPositionOwned::End,
                properties: serde_json::json!({"_seed": {"key": "tool"}, "tool-native": {"handler": "h"}}),
                lifecycle_status: None,
            })
            .await
            .unwrap();

        let script: Arc<CloudScript> = Arc::new(|method, _path| match method {
            "POST" => (201, String::new()),
            _ => (200, "[]".to_string()),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (mut ctx, _sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        // The production writer carries the gate as its last check on every path.
        ctx.writer = ctx.writer.clone().with_built_in_gate(
            nodespace_sync::built_in_policy::BuiltInGate::new(ns.clone()),
        );

        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        assert!(
            requests.iter().any(|(_, _, body)| body.contains(&own)),
            "the person's own node is pushed: {requests:?}"
        );
        // The seeded root is workspace content (ADR-106) and its seed state is not.
        let root_rows: Vec<_> = requests
            .iter()
            .filter(|(_, _, body)| body.contains(&root))
            .collect();
        assert!(
            !root_rows.is_empty(),
            "the seeded root is pushed: {requests:?}"
        );
        assert!(
            requests.iter().all(|(_, _, body)| !body.contains("_seed")),
            "seed provenance stays on the device: {requests:?}"
        );
        // The body filed beneath it, and the device-only tool, are not.
        for held in [&child, &tool] {
            assert!(
                requests
                    .iter()
                    .all(|(_, path, body)| !body.contains(held) && !path.contains(held)),
                "node {held} is not sent: {requests:?}"
            );
        }
    }

    /// A release-time reconcile replaces a seeded body whole, with new ids (core deletes
    /// the old children and creates new ones). Only this device's copy changes: the sweep
    /// after it sends no body node, so a release is not a push storm of seeds.
    #[tokio::test]
    async fn a_reconcile_that_replaces_a_seeded_body_pushes_no_body_node() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let mk = |parent: Option<String>, content: &str, properties: serde_json::Value| {
            nodespace_core::services::CreateNodeParams {
                id: None,
                node_type: "text".into(),
                content: content.into(),
                parent_id: parent,
                position: nodespace_core::services::InsertPositionOwned::End,
                properties,
                lifecycle_status: None,
            }
        };
        let root = ns
            .create_node_with_parent(mk(
                None,
                "a seeded skill",
                serde_json::json!({"_seed": {"key": "k"}}),
            ))
            .await
            .unwrap();
        let old = ns
            .create_node_with_parent(mk(
                Some(root.clone()),
                "old procedure",
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        let script: Arc<CloudScript> = Arc::new(|method, _path| match method {
            "POST" => (201, String::new()),
            _ => (200, "[]".to_string()),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (mut ctx, _sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        // The production writer carries the gate as its last check on every path.
        ctx.writer = ctx.writer.clone().with_built_in_gate(
            nodespace_sync::built_in_policy::BuiltInGate::new(ns.clone()),
        );
        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        // The reconcile: the body is deleted and recreated with new ids.
        let version = ns.get_node(&old).await.unwrap().unwrap().version;
        ns.delete_node(&old, version).await.unwrap();
        let new_body = ns
            .create_node_with_parent(mk(
                Some(root.clone()),
                "new procedure",
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        for body in [&old, &new_body] {
            assert!(
                requests
                    .iter()
                    .all(|(_, path, b)| !b.contains(body.as_str()) && !path.contains(body.as_str())),
                "body node {body} reached the cloud: {requests:?}"
            );
        }
    }

    /// The extension's own schema and the text filed under it are created by every
    /// install: the sweep never sends them.
    #[tokio::test]
    async fn push_sweep_never_sends_the_extensions_own_schema() {
        let dir = tempfile::tempdir().unwrap();
        // `local_node_with_edits` enables sync, which creates the extension's schema.
        let (ns, own) = local_node_with_edits(dir.path(), &[]).await;
        let schema_id = nodespace_sync::device_local::EXTENSION_SCHEMA_IDS[0];
        let text = ns.get_children(schema_id).await.unwrap().remove(0);

        let script: Arc<CloudScript> = Arc::new(|method, _path| match method {
            "POST" => (201, String::new()),
            _ => (200, "[]".to_string()),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, _sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));

        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        assert!(
            requests.iter().any(|(_, _, body)| body.contains(&own)),
            "the person's own node is pushed: {requests:?}"
        );
        for local in [schema_id, text.id.as_str()] {
            assert!(
                requests
                    .iter()
                    .all(|(_, path, body)| !body.contains(local) && !path.contains(local)),
                "{local} stays on the device: {requests:?}"
            );
        }
    }

    /// Only a root is filed into a collection (ADR-059 section 2): the sweep sends a
    /// node under a parent with its parent link, with no membership edge, and still
    /// sends the root through the atomic insert that files it.
    #[tokio::test]
    async fn push_sweep_files_only_a_root_into_a_collection() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, root) = local_node_with_edits(dir.path(), &[]).await;
        let child = ns
            .create_node_with_parent(nodespace_core::services::CreateNodeParams {
                id: None,
                node_type: "text".into(),
                content: "a line under the root".into(),
                parent_id: Some(root.clone()),
                position: nodespace_core::services::InsertPositionOwned::End,
                properties: serde_json::json!({}),
                lifecycle_status: None,
            })
            .await
            .unwrap();

        let script: Arc<CloudScript> = Arc::new(|method, _path| match method {
            "POST" => (201, String::new()),
            _ => (200, "[]".to_string()),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, _sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));

        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        let filed: Vec<_> = requests
            .iter()
            .filter(|(_, path, _)| path.starts_with("/rest/v1/rpc/insert_node_with_member_of"))
            .collect();
        assert!(
            filed.iter().any(|(_, _, body)| body.contains(&root)),
            "the root is filed through the atomic insert: {requests:?}"
        );
        assert!(
            filed.iter().all(|(_, _, body)| !body.contains(&child)),
            "a node under a parent is never filed into a collection: {requests:?}"
        );
        assert!(
            requests.iter().any(|(m, path, body)| m == "POST"
                && path.starts_with("/rest/v1/rpc/insert_node_with_parent")
                && body.contains(&child)
                && body.contains(&root)),
            "the child is inserted with its parent link: {requests:?}"
        );
    }

    /// A child pushed in the same page as its parent can find the parent missing (the
    /// pushes of a page run at once): it waits and is pushed again in a further round of
    /// the same sweep, after its parent landed. It is never sent as a plain row, and the
    /// sweep does not ask for a retry.
    #[tokio::test]
    async fn push_sweep_pushes_a_child_again_once_its_parent_landed() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, root) = local_node_with_edits(dir.path(), &[]).await;
        let child = ns
            .create_node_with_parent(nodespace_core::services::CreateNodeParams {
                id: None,
                node_type: "text".into(),
                content: "a line under the root".into(),
                parent_id: Some(root.clone()),
                position: nodespace_core::services::InsertPositionOwned::End,
                properties: serde_json::json!({}),
                lifecycle_status: None,
            })
            .await
            .unwrap();

        // The first offer of the child finds no parent; every later one lands.
        let child_offers = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let offers = child_offers.clone();
        let script: Arc<CloudScript> = Arc::new(move |method, path| match method {
            "POST" if path.starts_with("/rest/v1/rpc/insert_node_with_parent") => {
                if offers.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                    (409, FK_IN_NODE.to_string())
                } else {
                    (200, String::new())
                }
            }
            "POST" => (201, String::new()),
            _ => (200, "[]".to_string()),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));

        let retry = ctx
            .push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        assert_eq!(
            child_offers.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "offered, then offered again in the next round: {requests:?}"
        );
        assert!(
            requests
                .iter()
                .all(|(_, path, body)| !(path.starts_with("/rest/v1/nodes")
                    && body.contains(&child))),
            "the child is never sent without its parent: {requests:?}"
        );
        assert!(
            sync_state.lock().await.get_node_state(&child).is_some(),
            "the child is marked synced in the same sweep"
        );
        assert!(!retry, "nothing is left for another attempt");
    }

    const MENTION_SRC: &str = "11111111-1111-4111-8111-111111111111";
    const MENTION_TGT: &str = "22222222-2222-4222-8222-222222222222";

    /// Two notes where the first names the second, and the edge between them made the
    /// way an import makes it (in bulk, raising no event).
    async fn imported_mention(dir: &std::path::Path) -> Arc<NodeService> {
        let (ns, _) = local_node_with_edits(dir, &[]).await;
        for (id, content) in [
            (MENTION_TGT, "the target".to_string()),
            (
                MENTION_SRC,
                format!("see [t](nodespace://{MENTION_TGT}) for more"),
            ),
        ] {
            ns.create_node(nodespace_core::Node::new_with_id(
                id.into(),
                "text".into(),
                content,
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        }
        ns.store()
            .bulk_create_mentions(&[(MENTION_SRC.to_string(), MENTION_TGT.to_string())])
            .await
            .unwrap();
        ns
    }

    fn relationship_posts(requests: &[SeenRequest]) -> Vec<serde_json::Value> {
        requests
            .iter()
            .filter(|(m, path, _)| m == "POST" && path.starts_with("/rest/v1/relationships"))
            .map(|(_, _, body)| serde_json::from_str(body).unwrap())
            .collect()
    }

    /// An import writes its notes first and its mentions after, raising no event for the
    /// edges: the sweep sends them, with the deterministic id, and a second pass sends
    /// nothing because the first recorded them.
    #[tokio::test]
    async fn the_mention_sweep_sends_an_imports_edges_once() {
        let dir = tempfile::tempdir().unwrap();
        let ns = imported_mention(dir.path()).await;
        let script: Arc<CloudScript> = Arc::new(|_, _| (201, String::new()));
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let cancel = CancellationToken::new();

        ctx.push_unsynced_mentions_once("jwt", &cancel)
            .await
            .unwrap();

        let posts = relationship_posts(&seen.lock().unwrap());
        assert_eq!(posts.len(), 1, "{posts:?}");
        let id = nodespace_sync::push::supabase::edge_id(MENTION_SRC, MENTION_TGT, "mentions");
        assert_eq!(posts[0]["id"], id);
        assert_eq!(posts[0]["in_node"], MENTION_SRC);
        assert_eq!(posts[0]["out_node"], MENTION_TGT);
        assert_eq!(posts[0]["relationship_type"], "mentions");
        assert_eq!(
            sync_state.lock().await.edge_endpoints(&id),
            Some((MENTION_SRC, MENTION_TGT))
        );

        ctx.push_unsynced_mentions_once("jwt", &cancel)
            .await
            .unwrap();
        assert_eq!(relationship_posts(&seen.lock().unwrap()).len(), 1);
    }

    const TYPED_A: &str = "00000000-0000-4000-8000-000000d00001";
    const TYPED_B: &str = "00000000-0000-4000-8000-000000d00002";

    /// Two tasks joined by a `blocks` edge made before this build existed: no event, no record.
    async fn tasks_with_blocks_edge(dir: &std::path::Path) -> Arc<NodeService> {
        let (ns, _) = local_node_with_edits(dir, &[]).await;
        for id in [TYPED_A, TYPED_B] {
            ns.create_node(nodespace_core::Node::new_with_id(
                id.into(),
                "task".into(),
                "a task".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        }
        ns.create_relationship(
            TYPED_A,
            "blocks",
            TYPED_B,
            serde_json::json!({ "why": "api" }),
        )
        .await
        .unwrap();
        ns
    }

    fn at_edge_level(ctx: &PushSweepContext) {
        ctx.writer
            .typed_wire()
            .set_level(nodespace_sync::typed_wire::EDGE_LEVEL);
    }

    /// An edge made before this build existed is sent by the sweep with its properties,
    /// recorded, and not sent again.
    #[tokio::test]
    async fn the_typed_edge_sweep_sends_an_existing_edge_once_with_its_properties() {
        let dir = tempfile::tempdir().unwrap();
        let ns = tasks_with_blocks_edge(dir.path()).await;
        let script: Arc<CloudScript> = Arc::new(|_, _| (201, String::new()));
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, state) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        at_edge_level(&ctx);
        let cancel = CancellationToken::new();

        ctx.push_unsynced_typed_edges_once("jwt", &cancel)
            .await
            .unwrap();

        let posts = relationship_posts(&seen.lock().unwrap());
        let blocks: Vec<_> = posts
            .iter()
            .filter(|p| p["relationship_type"] == "blocks")
            .collect();
        assert_eq!(blocks.len(), 1, "{posts:?}");
        assert_eq!(blocks[0]["in_node"], TYPED_A);
        assert_eq!(blocks[0]["out_node"], TYPED_B);
        assert_eq!(blocks[0]["properties"], serde_json::json!({ "why": "api" }));
        let id = nodespace_sync::push::supabase::edge_id(TYPED_A, TYPED_B, "blocks");
        assert_eq!(
            state.lock().await.typed_edge(&id).unwrap().state,
            TypedEdgeState::Synced
        );
        let before = relationship_posts(&seen.lock().unwrap()).len();
        ctx.push_unsynced_typed_edges_once("jwt", &cancel)
            .await
            .unwrap();
        assert_eq!(relationship_posts(&seen.lock().unwrap()).len(), before);
    }

    /// Nothing is sent to a workspace that answers the previous level, and the edge goes
    /// out on the pass after the workspace is upgraded.
    #[tokio::test]
    async fn the_typed_edge_sweep_waits_for_an_upgraded_workspace() {
        let dir = tempfile::tempdir().unwrap();
        let ns = tasks_with_blocks_edge(dir.path()).await;
        let script: Arc<CloudScript> = Arc::new(|_, path| {
            if path.contains("typed_wire_level") {
                (200, "3".to_string())
            } else {
                (201, String::new())
            }
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, _state) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let cancel = CancellationToken::new();
        ctx.push_unsynced_typed_edges_once("jwt", &cancel)
            .await
            .unwrap();
        assert!(
            relationship_posts(&seen.lock().unwrap())
                .iter()
                .all(|p| p["relationship_type"] != "blocks"),
            "an old workspace is sent no typed edge"
        );
        at_edge_level(&ctx);
        ctx.push_unsynced_typed_edges_once("jwt", &cancel)
            .await
            .unwrap();
        assert!(relationship_posts(&seen.lock().unwrap())
            .iter()
            .any(|p| p["relationship_type"] == "blocks"));
    }

    /// An edge the workspace refuses is recorded with its reason, shown, and not offered
    /// again by the next pass.
    #[tokio::test]
    async fn the_typed_edge_sweep_records_a_refusal_and_does_not_retry_it() {
        let dir = tempfile::tempdir().unwrap();
        let ns = tasks_with_blocks_edge(dir.path()).await;
        let script: Arc<CloudScript> = Arc::new(|_, _| {
            (
                400,
                r#"{"code":"23514","message":"violates check constraint"}"#.to_string(),
            )
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, state) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        at_edge_level(&ctx);
        let cancel = CancellationToken::new();
        let retry = ctx
            .push_unsynced_typed_edges_once("jwt", &cancel)
            .await
            .unwrap();
        assert!(!retry, "a refusal is not a fault");
        let attempts = relationship_posts(&seen.lock().unwrap()).len();
        assert!(attempts >= 1);
        {
            let st = state.lock().await;
            assert!(st.status_notice().unwrap().contains("blocks"));
        }
        ctx.push_unsynced_typed_edges_once("jwt", &cancel)
            .await
            .unwrap();
        assert_eq!(relationship_posts(&seen.lock().unwrap()).len(), attempts);
    }

    /// An edge the workspace's access check refuses (a 403 from its row-level security) is
    /// recorded with the access reason and shown, and the next pass does not offer it again.
    #[tokio::test]
    async fn the_typed_edge_sweep_records_an_access_refusal_and_does_not_retry_it() {
        let dir = tempfile::tempdir().unwrap();
        let ns = tasks_with_blocks_edge(dir.path()).await;
        let script: Arc<CloudScript> = Arc::new(|_, _| {
            (
                403,
                r#"{"code":"42501","message":"new row violates row-level security policy"}"#
                    .to_string(),
            )
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, state) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        at_edge_level(&ctx);
        {
            let mut st = state.lock().await;
            st.mark_synced(TYPED_A, 1);
            st.mark_synced(TYPED_B, 1);
        }
        let cancel = CancellationToken::new();
        let retry = ctx
            .push_unsynced_typed_edges_once("jwt", &cancel)
            .await
            .unwrap();
        assert!(!retry, "a refusal is not a fault");
        let attempts = relationship_posts(&seen.lock().unwrap()).len();
        assert!(attempts >= 1);
        let id = nodespace_sync::push::supabase::edge_id(TYPED_A, TYPED_B, "blocks");
        {
            let st = state.lock().await;
            let record = st.typed_edge(&id).unwrap();
            assert_eq!(record.state, TypedEdgeState::Refused);
            assert_eq!(record.reason, nodespace_sync::state::ACCESS_REFUSAL);
            assert!(st.status_notice().unwrap().contains("blocks"));
        }
        ctx.push_unsynced_typed_edges_once("jwt", &cancel)
            .await
            .unwrap();
        assert_eq!(relationship_posts(&seen.lock().unwrap()).len(), attempts);
    }

    /// The refused-by-access edges are offered again at connect and only there: a sweep pass
    /// with `reconcile_pending` set (a retry-timer pass while a reconcile keeps failing, or one
    /// that found pending member removals) leaves them refused, so nothing loops against the
    /// workspace.
    #[tokio::test]
    async fn access_refused_edges_reopen_at_connect_and_not_on_a_pass() {
        let dir = tempfile::tempdir().unwrap();
        let ns = tasks_with_blocks_edge(dir.path()).await;
        let script: Arc<CloudScript> = Arc::new(|_, _| (201, String::new()));
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, state) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        at_edge_level(&ctx);
        let id = nodespace_sync::push::supabase::edge_id(TYPED_A, TYPED_B, "blocks");
        state
            .lock()
            .await
            .set_typed_edge(&nodespace_sync::state::TypedEdge::refused(
                TYPED_A,
                TYPED_B,
                "blocks",
                nodespace_sync::state::ACCESS_REFUSAL,
            ));
        for _ in 0..2 {
            let mut pending = true;
            ctx.run_pass("jwt", &CancellationToken::new(), "timer", &mut pending)
                .await;
            assert_eq!(
                state.lock().await.typed_edge(&id).unwrap().state,
                TypedEdgeState::Refused,
                "a pass does not reopen"
            );
        }
        assert!(relationship_posts(&seen.lock().unwrap())
            .iter()
            .all(|p| p["relationship_type"] != "blocks"));
        ctx.offer_access_refused_edges_again().await;
        assert_eq!(
            state.lock().await.typed_edge(&id).unwrap().state,
            TypedEdgeState::Owed
        );
        ctx.push_unsynced_typed_edges_once("jwt", &CancellationToken::new())
            .await
            .unwrap();
        assert!(relationship_posts(&seen.lock().unwrap())
            .iter()
            .any(|p| p["relationship_type"] == "blocks"));
    }

    const THREAD_PAGE: &str = "00000000-0000-4000-8000-000000d00011";

    /// A page with a comment on it and a reply to that comment, all written with no push
    /// running (before Sync was turned on, or while signed out): no event reaches the cloud.
    /// Returns the comment's and the reply's ids.
    async fn page_with_a_thread(ns: &Arc<NodeService>) -> (String, String) {
        ns.create_node(nodespace_core::Node::new_with_id(
            THREAD_PAGE.into(),
            "text".into(),
            "The quick brown fox".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        let comment = ns
            .create_comment(THREAD_PAGE, "Looks right", None)
            .await
            .unwrap();
        let reply = ns.reply_to_comment(&comment, "Agreed").await.unwrap();
        (comment, reply)
    }

    /// The node rows the cloud was sent for `id`, by any write path.
    fn comment_node_writes(requests: &[SeenRequest], id: &str) -> usize {
        requests
            .iter()
            .filter(|(m, p, b)| {
                if m == "GET" || m == "HEAD" {
                    return false;
                }
                let Ok(body) = serde_json::from_str::<serde_json::Value>(b) else {
                    return false;
                };
                let row = if p.starts_with("/rest/v1/rpc/") {
                    body["p_node"].clone()
                } else if p.starts_with("/rest/v1/nodes") {
                    body
                } else {
                    return false;
                };
                [row.clone(), row[0].clone()]
                    .iter()
                    .any(|r| r["id"].as_str() == Some(id))
                    || (p.starts_with("/rest/v1/nodes") && m == "PATCH" && p.contains(id))
            })
            .count()
    }

    /// A comment and a reply written before Sync was turned on are sent by the push sweep,
    /// each as a comment with its link (`comment_on` to the page, `reply_to` to the
    /// comment), and the next pass sends none of them again.
    #[tokio::test]
    async fn the_sweep_sends_a_comment_and_a_reply_written_before_sync_with_their_links() {
        super::super::tests::libsql_first();
        let dir = tempfile::tempdir().unwrap();
        let (ns, _) = local_node_with_edits(dir.path(), &[]).await;
        let (comment, reply) = page_with_a_thread(&ns).await;
        let script: Arc<CloudScript> = Arc::new(|method, _| match method {
            "POST" => (201, String::new()),
            _ => (200, "[]".to_string()),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, state) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        at_edge_level(&ctx);
        let cancel = CancellationToken::new();

        let mut pending = false;
        ctx.run_pass("jwt", &cancel, "test", &mut pending).await;

        {
            let seen = seen.lock().unwrap();
            for id in [&comment, &reply] {
                assert_eq!(
                    comment_node_writes(&seen, id),
                    1,
                    "{id} is sent once: {seen:?}"
                );
            }
            let links = relationship_posts(&seen);
            let link = |kind: &str| {
                links
                    .iter()
                    .filter(|l| l["relationship_type"].as_str() == Some(kind))
                    .map(|l| {
                        (
                            l["in_node"].as_str().unwrap().to_string(),
                            l["out_node"].as_str().unwrap().to_string(),
                        )
                    })
                    .collect::<Vec<_>>()
            };
            assert_eq!(
                link(nodespace_core::models::COMMENT_ON),
                vec![(comment.clone(), THREAD_PAGE.to_string())],
                "{links:?}"
            );
            assert_eq!(
                link(nodespace_core::models::REPLY_TO),
                vec![(reply.clone(), comment.clone())],
                "{links:?}"
            );
        }
        {
            let st = state.lock().await;
            for (from, to, kind) in [
                (&comment, THREAD_PAGE, nodespace_core::models::COMMENT_ON),
                (&reply, comment.as_str(), nodespace_core::models::REPLY_TO),
            ] {
                let id = nodespace_sync::push::supabase::edge_id(from, to, kind);
                assert_eq!(
                    st.typed_edge(&id).map(|e| e.state),
                    Some(TypedEdgeState::Synced),
                    "the {kind} link is recorded as held"
                );
            }
        }

        let before = seen.lock().unwrap().len();
        ctx.run_pass("jwt", &cancel, "test", &mut pending).await;
        let seen = seen.lock().unwrap();
        let again = &seen[before..];
        for id in [&comment, &reply] {
            assert_eq!(comment_node_writes(again, id), 0, "{id} is not sent again");
        }
        assert!(
            relationship_posts(again).is_empty(),
            "no link is sent again: {again:?}"
        );
    }

    /// A comment and a reply the workspace already holds (this device recorded them as
    /// synced, with their links) are not sent again by the sweep.
    #[tokio::test]
    async fn the_sweep_does_not_send_a_comment_the_workspace_already_holds() {
        super::super::tests::libsql_first();
        let dir = tempfile::tempdir().unwrap();
        let (ns, _) = local_node_with_edits(dir.path(), &[]).await;
        let (comment, reply) = page_with_a_thread(&ns).await;
        let script: Arc<CloudScript> = Arc::new(|method, _| match method {
            "POST" => (201, String::new()),
            _ => (200, "[]".to_string()),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, state) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        at_edge_level(&ctx);
        {
            let mut st = state.lock().await;
            for id in [THREAD_PAGE, comment.as_str(), reply.as_str()] {
                let v = ns.get_node(id).await.unwrap().unwrap().version.max(0) as u64;
                st.mark_synced(id, v);
                st.confirm_local(id, v);
            }
            st.set_typed_edge(&nodespace_sync::state::TypedEdge::new(
                &comment,
                THREAD_PAGE,
                nodespace_core::models::COMMENT_ON,
                TypedEdgeState::Synced,
            ));
            st.set_typed_edge(&nodespace_sync::state::TypedEdge::new(
                &reply,
                &comment,
                nodespace_core::models::REPLY_TO,
                TypedEdgeState::Synced,
            ));
        }

        let mut pending = false;
        ctx.run_pass("jwt", &CancellationToken::new(), "test", &mut pending)
            .await;

        let seen = seen.lock().unwrap();
        for id in [&comment, &reply] {
            assert_eq!(
                comment_node_writes(&seen, id),
                0,
                "{id} is not sent: {seen:?}"
            );
        }
        assert!(
            relationship_posts(&seen).iter().all(|l| ![
                nodespace_core::models::COMMENT_ON,
                nodespace_core::models::REPLY_TO
            ]
            .contains(&l["relationship_type"].as_str().unwrap_or(""))),
            "no link is sent: {seen:?}"
        );
    }

    /// The one place the refused-by-access edges are offered again is the start of `run`, once,
    /// before the connect heal's first pass: a source check, because `run` is the whole session.
    #[test]
    fn the_access_refusals_are_reopened_once_by_run_before_the_first_pass() {
        let src = include_str!("orchestrator.rs");
        let production = &src[..src.find("#[cfg(test)]\nmod tests").unwrap()];
        let call = "self.offer_access_refused_edges_again().await";
        assert_eq!(production.matches(call).count(), 1, "called from one place");
        let at = production.find(call).unwrap();
        let init = production
            .find("let mut reconcile_pending = true;")
            .unwrap();
        let first_pass = production.find("\"connect heal\"").unwrap();
        assert!(
            init < at && at < first_pass,
            "inside `run`, before the first pass"
        );
    }

    /// An edge to a schema node (a relationship declaration is stored that way), or to an AI
    /// chat, is never sent by the sweep, live or swept, and is not left owed for ever.
    #[tokio::test]
    async fn typed_edges_to_a_schema_node_or_a_chat_are_never_sent_nor_owed() {
        let dir = tempfile::tempdir().unwrap();
        let ns = tasks_with_blocks_edge(dir.path()).await;
        let chat = "cccccccc-0000-0000-0000-0000000000a1";
        ns.create_node(nodespace_core::Node::new_with_id(
            chat.into(),
            "ai-chat-native".into(),
            "A chat".into(),
            serde_json::json!({ "agent": "nodespace" }),
        ))
        .await
        .unwrap();
        // A schema a person created is not a built-in item: only its type says it stays here.
        nodespace_core::schema::handle_create_schema(
            &ns,
            serde_json::json!({ "name": "Ticket", "fields": [{ "name": "summary", "type": "text" }] }),
        )
        .await
        .unwrap();
        for target in ["task", "ticket", chat] {
            ns.store()
                .create_generic_relationship(
                    TYPED_A,
                    target,
                    "blocks",
                    None,
                    &serde_json::json!({}),
                )
                .await
                .unwrap();
        }
        let script: Arc<CloudScript> = Arc::new(|_, _| (201, String::new()));
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, state) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        at_edge_level(&ctx);
        ctx.chat_gate.note_chat(chat);
        ctx.push_unsynced_typed_edges_once("jwt", &CancellationToken::new())
            .await
            .unwrap();
        let posts = relationship_posts(&seen.lock().unwrap());
        assert_eq!(posts.len(), 1, "only the task-to-task edge: {posts:?}");
        assert_eq!(posts[0]["out_node"], TYPED_B);
        assert!(state
            .lock()
            .await
            .typed_edges_in(TypedEdgeState::Owed)
            .is_empty());

        // The live path asks the same question of the local store.
        let writer = ctx.writer.clone().with_built_in_gate(
            nodespace_sync::built_in_policy::BuiltInGate::new(ns.clone()),
        );
        let before = seen.lock().unwrap().len();
        let st = Some(state.clone());
        let delivery = nodespace_sync::push::supabase::deliver_typed_edge(
            &writer,
            "jwt",
            &st,
            TYPED_A,
            "ticket",
            "blocks",
            &serde_json::json!({}),
        )
        .await
        .unwrap();
        assert_eq!(delivery, TypedDelivery::Withheld);
        assert_eq!(seen.lock().unwrap().len(), before, "nothing was sent");
        assert!(state
            .lock()
            .await
            .typed_edge(&nodespace_sync::push::supabase::edge_id(
                TYPED_A, "ticket", "blocks"
            ))
            .is_none());
    }

    /// A person puts the edge back between the workspace's zero-row delete and the read that
    /// follows: the row the read finds is the new one. Nothing is recorded, least of all a
    /// refusal over the record of the re-added edge.
    #[tokio::test]
    async fn a_re_added_edge_is_not_recorded_as_a_refused_removal() {
        let dir = tempfile::tempdir().unwrap();
        let ns = tasks_with_blocks_edge(dir.path()).await;
        let script: Arc<CloudScript> = Arc::new(|method, _| match method {
            "DELETE" => (200, "[]".to_string()),
            "GET" => (200, r#"[{"id":"x"}]"#.to_string()),
            _ => (200, "[]".to_string()),
        });
        let (base, _seen) = spawn_scripted_cloud(script).await;
        let (ctx, state) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        at_edge_level(&ctx);
        let writer = ctx.writer.clone().with_built_in_gate(
            nodespace_sync::built_in_policy::BuiltInGate::new(ns.clone()),
        );
        let id = nodespace_sync::push::supabase::edge_id(TYPED_A, TYPED_B, "blocks");
        state
            .lock()
            .await
            .set_typed_edge(&nodespace_sync::state::TypedEdge::new(
                TYPED_A,
                TYPED_B,
                "blocks",
                TypedEdgeState::Synced,
            ));
        // The edge exists here (tasks_with_blocks_edge made it): it was put back.
        let st = Some(state.clone());
        let got = deliver_typed_removal(&writer, "jwt", &st, TYPED_A, TYPED_B, "blocks")
            .await
            .unwrap();
        assert_eq!(got, nodespace_sync::push::supabase::TypedRemoval::ReAdded);
        let record = state.lock().await.typed_edge(&id).unwrap();
        assert_eq!(
            record.state,
            TypedEdgeState::Synced,
            "the record is untouched"
        );
        assert!(state.lock().await.status_notice().is_none());
    }

    /// A delete the workspace answers with no row deleted is "already gone" or "refused", and
    /// they are told apart by asking for the row: a refusal is recorded and shown, a gone row
    /// is forgotten.
    #[tokio::test]
    async fn a_typed_delete_that_deleted_nothing_is_gone_or_refused() {
        for (row_still_there, expected) in [
            (true, nodespace_sync::push::supabase::TypedRemoval::Refused),
            (false, nodespace_sync::push::supabase::TypedRemoval::Gone),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let (ns, _) = local_node_with_edits(dir.path(), &[]).await;
            let script: Arc<CloudScript> = Arc::new(move |method, _| match method {
                "DELETE" => (200, "[]".to_string()),
                "GET" if row_still_there => (200, r#"[{"id":"x"}]"#.to_string()),
                _ => (200, "[]".to_string()),
            });
            let (base, _seen) = spawn_scripted_cloud(script).await;
            let (ctx, state) = scripted_sweep_ctx(&base, ns, dir.path().join("state.json"));
            at_edge_level(&ctx);
            let st = Some(state.clone());
            let got = deliver_typed_removal(&ctx.writer, "jwt", &st, TYPED_A, TYPED_B, "blocks")
                .await
                .unwrap();
            assert_eq!(got, expected);
            let id = nodespace_sync::push::supabase::edge_id(TYPED_A, TYPED_B, "blocks");
            let guard = state.lock().await;
            if row_still_there {
                assert_eq!(
                    guard.typed_edge(&id).unwrap().state,
                    TypedEdgeState::Refused
                );
                assert!(guard
                    .status_notice()
                    .unwrap()
                    .contains("refused the removal"));
            } else {
                assert!(guard.typed_edge(&id).is_none());
                assert!(guard.status_notice().is_none());
            }
        }
    }

    /// A pulled typed edge and the eviction a pull causes in a one-valued relationship are
    /// written through the Sync-tagged service, so a push consumer attached to the same
    /// database sends none of it; a change made by the person afterwards is sent (the consumer
    /// is alive, so the silence means something).
    #[tokio::test]
    async fn a_pulled_typed_edge_and_the_eviction_it_causes_are_not_pushed_back() {
        use nodespace_sync::built_in_policy::BuiltInGate;
        use nodespace_sync::push::supabase::{SupabasePushConsumer, SupabasePushConsumerParams};
        let dir = tempfile::tempdir().unwrap();
        let ns = tasks_with_blocks_edge(dir.path()).await;
        let owner_a = "00000000-0000-4000-8000-000000d00011";
        let owner_b = "00000000-0000-4000-8000-000000d00012";
        let item = "00000000-0000-4000-8000-000000d00013";
        for id in [owner_a, owner_b, item] {
            ns.create_node(nodespace_core::Node::new_with_id(
                id.into(),
                "text".into(),
                "x".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        }
        // A one-valued relationship: an item has one owner.
        nodespace_core::schema::handle_update_schema(
            &ns,
            serde_json::json!({ "schema_id": "text", "add_relationships": [{
                "name": "owns", "targetType": "text", "direction": "out",
                "cardinality": "many", "reverseName": "owned_by", "reverseCardinality": "one" }] }),
        )
        .await
        .unwrap();
        let script: Arc<CloudScript> = Arc::new(|_, _| (201, String::new()));
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        at_edge_level(&ctx);
        let rx = ns.subscribe_to_events();
        let (_token_tx, token_rx) = watch::channel("jwt".to_string());
        let (_gate_tx, gate_rx) = watch::channel(true);
        let cancel = CancellationToken::new();
        let consumer = SupabasePushConsumer::new(SupabasePushConsumerParams {
            rx,
            echo: ctx.echo.clone(),
            cloud_time: ctx.cloud_time.clone(),
            writer: ctx.writer.clone(),
            token_rx,
            sync_enabled_rx: gate_rx,
            fetch: build_fetch(ns.clone(), String::new(), Some(st.clone())),
            cancel: cancel.clone(),
            sync_state: Some(st.clone()),
            conflicts: None,
            rls_rejection: None,
            push_failed: None,
            built_in_gate: BuiltInGate::new(ns.clone()),
        });
        let run = tokio::spawn(consumer.run());

        // Two pulled values of the one-valued relationship: the second evicts the first.
        let apply_ns = Arc::new(replicated_apply_service(&ns));
        let pe = Arc::new(Mutex::new(crate::cloud_sync::apply::PendingEdges::default()));
        let oc: crate::cloud_sync::apply::OrderCache = Arc::new(Mutex::new(
            crate::cloud_sync::apply::EdgeCache::persistent(&st).await,
        ));
        for owner in [owner_a, owner_b] {
            let rel: nodespace_sync::pull::supabase::SupabaseRelationship =
                serde_json::from_value(serde_json::json!({
                    "id": nodespace_sync::push::supabase::edge_id(owner, item, "owns"),
                    "in_node": owner, "out_node": item, "relationship_type": "owns",
                    "properties": { "p": 1 }, "sync_seq": 9 }))
                .unwrap();
            crate::cloud_sync::apply::apply_change(
                &apply_ns,
                &pe,
                &oc,
                nodespace_sync::pull::supabase::RemoteApply::RelUpsert { rel: Box::new(rel) },
            )
            .await
            .unwrap();
        }
        let held = ns
            .get_related_nodes_with_edges(owner_b, "owns", "out")
            .await
            .unwrap();
        assert_eq!(held.len(), 1);
        assert!(
            ns.get_related_nodes_with_edges(owner_a, "owns", "out")
                .await
                .unwrap()
                .is_empty(),
            "the first value was evicted"
        );

        // The person's own change is sent: the consumer is listening.
        ns.create_relationship(TYPED_A, "relates_to", TYPED_B, serde_json::json!({}))
            .await
            .unwrap();
        for _ in 0..100 {
            if !relationship_posts(&seen.lock().unwrap()).is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let kinds: Vec<String> = relationship_posts(&seen.lock().unwrap())
            .iter()
            .map(|p| p["relationship_type"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(
            kinds,
            vec!["relates_to".to_string()],
            "only the person's edge is pushed"
        );
        let deletes = seen
            .lock()
            .unwrap()
            .iter()
            .filter(|(m, _, _)| m == "DELETE")
            .count();
        assert_eq!(
            deletes, 0,
            "the eviction a pull caused is not pushed as a delete"
        );
        cancel.cancel();
        let _ = run.await;
    }

    /// One `relationships` row as the workspace answers it, under the id the writer derives.
    fn cloud_row_item(a: &str, b: &str, kind: &str, seq: i64) -> String {
        format!(
            r#"{{"id":"{}","in_node":"{a}","out_node":"{b}","relationship_type":"{kind}","sync_seq":{seq}}}"#,
            nodespace_sync::push::supabase::edge_id(a, b, kind)
        )
    }

    fn cloud_row(a: &str, b: &str, kind: &str, seq: i64) -> String {
        format!("[{}]", cloud_row_item(a, b, kind, seq))
    }

    /// The cloud, for the typed edge removal reconcile: what the workspace holds of the
    /// `blocks` edge (`holds`), whether the two nodes are visible, and what a delete answers.
    fn reconcile_cloud(holds: bool, visible: usize) -> Arc<CloudScript> {
        Arc::new(
            move |method, path| match (method, path.split('?').next().unwrap_or("")) {
                ("GET", "/rest/v1/relationships") if holds => {
                    (200, cloud_row(TYPED_A, TYPED_B, "blocks", 5))
                }
                ("GET", "/rest/v1/relationships") => (200, "[]".to_string()),
                ("GET", "/rest/v1/nodes") => (200, format!(r#"[{{"count":{visible}}}]"#)),
                ("DELETE", _) => (200, r#"[{"id":"x"}]"#.to_string()),
                _ => (200, "[]".to_string()),
            },
        )
    }

    async fn synced_blocks_edge(
        dir: &std::path::Path,
        base: &str,
        keep_local: bool,
    ) -> (
        PushSweepContext,
        Arc<Mutex<SyncStateManager>>,
        Arc<NodeService>,
    ) {
        let ns = tasks_with_blocks_edge(dir).await;
        let (ctx, state) = scripted_sweep_ctx(base, ns.clone(), dir.join("state.json"));
        at_edge_level(&ctx);
        state.lock().await.set_typed_edge(
            &nodespace_sync::state::TypedEdge::new(
                TYPED_A,
                TYPED_B,
                "blocks",
                TypedEdgeState::Synced,
            )
            .with_seq(5),
        );
        if !keep_local {
            ns.delete_relationship(TYPED_A, "blocks", TYPED_B)
                .await
                .unwrap();
        }
        (ctx, state, ns)
    }

    async fn blocks_held(ns: &Arc<NodeService>) -> bool {
        ns.get_related_nodes_with_edges(TYPED_A, "blocks", "out")
            .await
            .unwrap()
            .iter()
            .any(|(n, _)| n.id == TYPED_B)
    }

    /// An edge another device removed while this one was offline: recorded as synced, still
    /// here, gone from the workspace, both nodes visible. It is removed here and forgotten.
    #[tokio::test]
    async fn the_reconcile_removes_an_edge_the_workspace_no_longer_holds() {
        let dir = tempfile::tempdir().unwrap();
        let (base, seen) = spawn_scripted_cloud(reconcile_cloud(false, 2)).await;
        let (ctx, state, ns) = synced_blocks_edge(dir.path(), &base, true).await;
        let done = ctx
            .reconcile_typed_edge_removals("jwt", &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(done.removed_locally, 1);
        assert!(!blocks_held(&ns).await);
        let id = nodespace_sync::push::supabase::edge_id(TYPED_A, TYPED_B, "blocks");
        assert!(state.lock().await.typed_edge(&id).is_none());
        assert!(!seen.lock().unwrap().iter().any(|(m, _, _)| m == "DELETE"));
    }

    /// An edge removed here that the live delete never delivered: still in the workspace, so
    /// the delete is sent now.
    #[tokio::test]
    async fn the_reconcile_deletes_in_the_workspace_an_edge_removed_here() {
        let dir = tempfile::tempdir().unwrap();
        let (base, seen) = spawn_scripted_cloud(reconcile_cloud(true, 2)).await;
        let (ctx, state, _ns) = synced_blocks_edge(dir.path(), &base, false).await;
        let done = ctx
            .reconcile_typed_edge_removals("jwt", &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(done.removed_in_cloud, 1);
        assert!(seen.lock().unwrap().iter().any(|(m, _, _)| m == "DELETE"));
        let id = nodespace_sync::push::supabase::edge_id(TYPED_A, TYPED_B, "blocks");
        assert!(state.lock().await.typed_edge(&id).is_none());
    }

    /// Held on both sides: nothing happens. Gone from both: forgotten.
    #[tokio::test]
    async fn the_reconcile_leaves_agreeing_edges_alone_and_forgets_a_gone_one() {
        let dir = tempfile::tempdir().unwrap();
        let (base, seen) = spawn_scripted_cloud(reconcile_cloud(true, 2)).await;
        let (ctx, _state, ns) = synced_blocks_edge(dir.path(), &base, true).await;
        let done = ctx
            .reconcile_typed_edge_removals("jwt", &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(done, TypedEdgeReconcile::default());
        assert!(blocks_held(&ns).await);
        assert!(!seen.lock().unwrap().iter().any(|(m, _, _)| m == "DELETE"));

        let dir = tempfile::tempdir().unwrap();
        let (base, seen) = spawn_scripted_cloud(reconcile_cloud(false, 2)).await;
        let (ctx, state, _ns) = synced_blocks_edge(dir.path(), &base, false).await;
        ctx.reconcile_typed_edge_removals("jwt", &CancellationToken::new())
            .await
            .unwrap();
        let id = nodespace_sync::push::supabase::edge_id(TYPED_A, TYPED_B, "blocks");
        assert!(state.lock().await.typed_edge(&id).is_none());
        assert!(!seen.lock().unwrap().iter().any(|(m, _, _)| m == "DELETE"));
    }

    /// The workspace holds the same two ends and kind under another id (a row another client
    /// wrote): the edge is still there. It is not read as removed elsewhere, and a removal made
    /// here deletes it by its ends, not by the id this device would derive.
    #[tokio::test]
    async fn the_reconcile_matches_a_workspace_row_by_its_ends_whatever_its_id() {
        let dir = tempfile::tempdir().unwrap();
        let other = format!(
            r#"[{{"id":"someone-elses-id","in_node":"{TYPED_A}","out_node":"{TYPED_B}","relationship_type":"blocks","sync_seq":7}}]"#
        );
        let other_here = other.clone();
        let script: Arc<CloudScript> =
            Arc::new(
                move |method, path| match (method, path.split('?').next().unwrap_or("")) {
                    ("GET", "/rest/v1/relationships") => (200, other_here.clone()),
                    ("GET", "/rest/v1/nodes") => (200, r#"[{"count":2}]"#.to_string()),
                    ("DELETE", _) => (200, r#"[{"id":"someone-elses-id"}]"#.to_string()),
                    _ => (200, "[]".to_string()),
                },
            );
        let (base, seen) = spawn_scripted_cloud(script).await;
        // Held here and there (under another id): nothing is removed here.
        let (ctx, state, ns) = synced_blocks_edge(dir.path(), &base, true).await;
        let done = ctx
            .reconcile_typed_edge_removals("jwt", &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(done.removed_locally, 0, "the edge is in the workspace");
        assert!(blocks_held(&ns).await);
        assert!(state
            .lock()
            .await
            .typed_edge(&nodespace_sync::push::supabase::edge_id(
                TYPED_A, TYPED_B, "blocks"
            ))
            .is_some());
        // Removed here: the delete names the ends and the kind, not an id.
        let dir2 = tempfile::tempdir().unwrap();
        let (ctx, _state, _ns) = synced_blocks_edge(dir2.path(), &base, false).await;
        let done = ctx
            .reconcile_typed_edge_removals("jwt", &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(done.removed_in_cloud, 1);
        let deletes: Vec<String> = seen
            .lock()
            .unwrap()
            .iter()
            .filter(|(m, _, _)| m == "DELETE")
            .map(|(_, path, _)| path.clone())
            .collect();
        assert_eq!(deletes.len(), 1);
        assert!(
            deletes[0].contains(&format!("in_node=eq.{TYPED_A}")),
            "{}",
            deletes[0]
        );
        assert!(
            deletes[0].contains("relationship_type=eq.blocks"),
            "{}",
            deletes[0]
        );
        assert!(!deletes[0].contains("id=eq."), "{}", deletes[0]);
    }

    /// Another device re-adds the edge and the pull applies it while the reconcile is judging it
    /// removed: the fresh copy (a new record, a new order) is left alone and its record kept.
    #[tokio::test]
    async fn the_reconcile_leaves_an_edge_a_pull_re_added_while_it_judged() {
        let dir = tempfile::tempdir().unwrap();
        let ns = tasks_with_blocks_edge(dir.path()).await;
        let slot: Arc<std::sync::Mutex<Option<Arc<Mutex<SyncStateManager>>>>> =
            Arc::new(std::sync::Mutex::new(None));
        let slot_for_cloud = slot.clone();
        let script: Arc<CloudScript> = Arc::new(move |method, path| {
            match (method, path.split('?').next().unwrap_or("")) {
                ("GET", "/rest/v1/relationships") => (200, "[]".to_string()),
                ("GET", "/rest/v1/nodes") => {
                    // The realtime apply lands while the reconcile is between its reads: the
                    // edge is recorded again, with the order of the new row.
                    if let Some(state) = slot_for_cloud.lock().unwrap().as_ref() {
                        if let Ok(mut st) = state.try_lock() {
                            st.set_typed_edge(
                                &nodespace_sync::state::TypedEdge::new(
                                    TYPED_A,
                                    TYPED_B,
                                    "blocks",
                                    TypedEdgeState::Synced,
                                )
                                .with_seq(77),
                            );
                        }
                    }
                    (200, r#"[{"count":2}]"#.to_string())
                }
                _ => (200, "[]".to_string()),
            }
        });
        let (base, _seen) = spawn_scripted_cloud(script).await;
        let (ctx, state) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        at_edge_level(&ctx);
        state.lock().await.set_typed_edge(
            &nodespace_sync::state::TypedEdge::new(
                TYPED_A,
                TYPED_B,
                "blocks",
                TypedEdgeState::Synced,
            )
            .with_seq(5),
        );
        *slot.lock().unwrap() = Some(state.clone());
        let done = ctx
            .reconcile_typed_edge_removals("jwt", &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(done.removed_locally, 0);
        assert!(blocks_held(&ns).await, "the fresh copy was not deleted");
        let id = nodespace_sync::push::supabase::edge_id(TYPED_A, TYPED_B, "blocks");
        assert_eq!(
            state.lock().await.typed_edge(&id).unwrap().seq,
            77,
            "its record is kept"
        );
    }

    /// One edge that is withheld (an AI chat's) is skipped; it does not fail the batch, and the
    /// others are still judged.
    #[tokio::test]
    async fn a_withheld_edge_is_skipped_by_the_reconcile_not_fatal_to_it() {
        let dir = tempfile::tempdir().unwrap();
        let (base, _seen) = spawn_scripted_cloud(reconcile_cloud(false, 2)).await;
        let (mut ctx, state, ns) = synced_blocks_edge(dir.path(), &base, true).await;
        let chat = "cccccccc-0000-0000-0000-0000000000b1";
        ns.create_node(nodespace_core::Node::new_with_id(
            chat.into(),
            "ai-chat-native".into(),
            "A chat".into(),
            serde_json::json!({ "agent": "nodespace" }),
        ))
        .await
        .unwrap();
        ctx.chat_gate.note_chat(chat);
        // The writer consults the same gate, as in production.
        ctx.writer = ctx.writer.clone().with_chat_gate(ctx.chat_gate.clone());
        state
            .lock()
            .await
            .set_typed_edge(&nodespace_sync::state::TypedEdge::new(
                TYPED_A,
                chat,
                "blocks",
                TypedEdgeState::Synced,
            ));
        let done = ctx
            .reconcile_typed_edge_removals("jwt", &CancellationToken::new())
            .await
            .expect("a withheld edge does not fail the reconcile");
        assert_eq!(done.removed_locally, 1, "the ordinary edge is still judged");
        assert!(!blocks_held(&ns).await);
        let chat_id = nodespace_sync::push::supabase::edge_id(TYPED_A, chat, "blocks");
        assert!(
            state.lock().await.typed_edge(&chat_id).is_some(),
            "the chat edge is left alone"
        );
    }

    /// More removals made here than the cap are not sent, and the person is told in the status
    /// text (not only the log); a later reconcile within the cap clears the notice.
    #[tokio::test]
    async fn the_held_removals_are_shown_and_the_notice_clears() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _) = local_node_with_edits(dir.path(), &[]).await;
        let held = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let held_for_cloud = held.clone();
        let script: Arc<CloudScript> =
            Arc::new(
                move |method, path| match (method, path.split('?').next().unwrap_or("")) {
                    ("GET", "/rest/v1/relationships") => {
                        if held_for_cloud.load(std::sync::atomic::Ordering::SeqCst) {
                            let rows: Vec<String> = (0..=MAX_INFERRED_CLOUD_REMOVALS)
                                .map(|i| {
                                    cloud_row_item(
                                        &format!("00000000-0000-4000-8000-{:012x}", 0xd10000 + i),
                                        TYPED_B,
                                        "blocks",
                                        5,
                                    )
                                })
                                .collect();
                            (200, format!("[{}]", rows.join(",")))
                        } else {
                            (200, "[]".to_string())
                        }
                    }
                    ("GET", "/rest/v1/nodes") => (200, r#"[{"count":2}]"#.to_string()),
                    _ => (200, "[]".to_string()),
                },
            );
        let (base, _seen) = spawn_scripted_cloud(script).await;
        let (ctx, state) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        at_edge_level(&ctx);
        ns.create_node(nodespace_core::Node::new_with_id(
            TYPED_B.into(),
            "task".into(),
            "t".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        for i in 0..=MAX_INFERRED_CLOUD_REMOVALS {
            let id = format!("00000000-0000-4000-8000-{:012x}", 0xd10000 + i);
            ns.create_node(nodespace_core::Node::new_with_id(
                id.clone(),
                "task".into(),
                "t".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
            state
                .lock()
                .await
                .set_typed_edge(&nodespace_sync::state::TypedEdge::new(
                    &id,
                    TYPED_B,
                    "blocks",
                    TypedEdgeState::Synced,
                ));
        }
        ctx.reconcile_typed_edge_removals("jwt", &CancellationToken::new())
            .await
            .unwrap();
        let notice = state.lock().await.status_notice().unwrap();
        assert!(notice.contains("21 relationship(s)"), "{notice}");
        // The workspace no longer holds them: nothing is held back any more.
        held.store(false, std::sync::atomic::Ordering::SeqCst);
        ctx.reconcile_typed_edge_removals("jwt", &CancellationToken::new())
            .await
            .unwrap();
        assert!(state.lock().await.status_notice().is_none());
    }

    /// The sweep pass runs the reconcile at connect (`reconcile_pending`), before it offers the
    /// typed edges: an edge another device removed is not sent back as a new one.
    #[tokio::test]
    async fn the_sweep_pass_reconciles_typed_edge_removals_at_connect_before_offering_edges() {
        let dir = tempfile::tempdir().unwrap();
        let (base, seen) = spawn_scripted_cloud(reconcile_cloud(false, 2)).await;
        let (ctx, state, ns) = synced_blocks_edge(dir.path(), &base, true).await;
        let mut pending = true;
        ctx.run_pass("jwt", &CancellationToken::new(), "test", &mut pending)
            .await;
        assert!(
            !blocks_held(&ns).await,
            "removed here, as the workspace removed it"
        );
        let id = nodespace_sync::push::supabase::edge_id(TYPED_A, TYPED_B, "blocks");
        assert!(state.lock().await.typed_edge(&id).is_none());
        assert!(
            relationship_posts(&seen.lock().unwrap())
                .iter()
                .all(|p| p["relationship_type"] != "blocks"),
            "and not sent back"
        );
    }

    /// A removal reconcile whose workspace read failed (a slow database timing out) is not
    /// rerun on the very next pass: it waits out its backoff, stays pending (the membership
    /// sweep it guards waits too) and runs again once the wait is over.
    #[tokio::test]
    async fn a_failed_removal_reconcile_waits_before_it_reads_the_workspace_again() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let slow = Arc::new(AtomicBool::new(true));
        let slow_cloud = slow.clone();
        let healthy = reconcile_cloud(false, 2);
        let script: Arc<CloudScript> = Arc::new(move |method, path| {
            let typed_read = method == "GET"
                && path.starts_with("/rest/v1/relationships?")
                && path.contains("or=");
            if typed_read && slow_cloud.load(Ordering::SeqCst) {
                (
                    500,
                    r#"{"code":"57014","message":"canceling statement due to statement timeout"}"#
                        .to_string(),
                )
            } else {
                healthy(method, path)
            }
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, _state, ns) = synced_blocks_edge(dir.path(), &base, true).await;
        let typed_reads = |seen: &[SeenRequest]| {
            seen.iter()
                .filter(|(m, p, _)| {
                    m == "GET" && p.starts_with("/rest/v1/relationships?") && p.contains("or=")
                })
                .count()
        };
        let cancel = CancellationToken::new();
        let mut pending = true;

        assert!(ctx.run_pass("jwt", &cancel, "test", &mut pending).await);
        assert!(pending, "not judged: still pending");
        assert_eq!(typed_reads(&seen.lock().unwrap()), 1);

        // The next pass comes before the wait is over: the workspace is not read again.
        assert!(ctx.run_pass("jwt", &cancel, "test", &mut pending).await);
        assert!(pending);
        assert_eq!(typed_reads(&seen.lock().unwrap()), 1, "not read again yet");

        // The wait is over and the database answers: the reconcile runs and judges.
        slow.store(false, Ordering::SeqCst);
        ctx.reconcile_backoff.lock().await.not_before = Some(tokio::time::Instant::now());
        ctx.run_pass("jwt", &cancel, "test", &mut pending).await;
        assert!(!pending, "judged");
        assert!(typed_reads(&seen.lock().unwrap()) >= 2);
        assert!(!blocks_held(&ns).await, "the removal made elsewhere landed");
        {
            let backoff = ctx.reconcile_backoff.lock().await;
            assert_eq!(backoff.failures, 0, "a success clears the wait");
            assert_eq!(backoff.not_before, None);
        }
    }

    /// The reconcile's wait doubles per failure in a row up to its cap, and a success clears it.
    #[test]
    fn the_reconcile_backoff_doubles_to_its_cap_and_clears_on_success() {
        let now = tokio::time::Instant::now();
        let mut b = ReconcileBackoff::default();
        assert!(b.due(now));
        let mut waits = Vec::new();
        for _ in 0..8 {
            b.failed(now);
            let at = b.not_before.unwrap();
            assert!(!b.due(now));
            assert!(b.due(at));
            waits.push(at - now);
        }
        assert_eq!(waits[0], RECONCILE_RETRY_BASE);
        assert_eq!(waits[1], RECONCILE_RETRY_BASE * 2);
        assert_eq!(waits[2], RECONCILE_RETRY_BASE * 4);
        assert!(waits.iter().all(|w| *w <= RECONCILE_RETRY_CAP));
        assert_eq!(*waits.last().unwrap(), RECONCILE_RETRY_CAP);
        b.succeeded();
        assert!(b.due(now));
        b.failed(now);
        assert_eq!(
            b.not_before.unwrap() - now,
            RECONCILE_RETRY_BASE,
            "starts over"
        );
    }

    /// The answer about the refused links stands only for exactly the same records, and only
    /// for a while.
    #[test]
    fn a_refused_link_answer_stands_for_the_same_links_while_recent() {
        let now = tokio::time::Instant::now();
        let a = nodespace_sync::state::TypedEdge::refused(TYPED_A, TYPED_B, "blocks", "r");
        let b = nodespace_sync::state::TypedEdge::refused(TYPED_B, TYPED_A, "blocks", "r");
        let check = RefusedLinkCheck {
            at: now,
            kept: vec![a.clone(), b.clone()],
        };
        assert!(check.answers(&[b.clone(), a.clone()], now));
        assert!(check.answers(
            &[a.clone(), b.clone()],
            now + REFUSED_LINK_RECHECK_AFTER / 2
        ));
        assert!(!check.answers(&[a.clone(), b.clone()], now + REFUSED_LINK_RECHECK_AFTER));
        assert!(
            !check.answers(std::slice::from_ref(&a), now),
            "a link fewer"
        );
        let changed =
            nodespace_sync::state::TypedEdge::refused(TYPED_A, TYPED_B, "blocks", "other");
        assert!(!check.answers(&[changed, b], now), "a record that changed");
    }

    /// The reported bug: a device that loses its realtime connection while another device removes
    /// a typed edge keeps the edge, because the removal reconcile ran only at connect. Once the
    /// channels are re-joined (`recovered`) it judges again: the removed edge goes, and an edge
    /// not delivered yet or refused by the workspace stays though the workspace lacks both.
    #[tokio::test]
    async fn a_typed_edge_removed_while_the_channels_were_down_is_removed_when_they_rejoin() {
        use std::sync::atomic::{AtomicBool, Ordering};
        const TYPED_C: &str = "00000000-0000-4000-8000-000000d00003";
        const TYPED_D: &str = "00000000-0000-4000-8000-000000d00004";
        let dir = tempfile::tempdir().unwrap();
        let ns = tasks_with_blocks_edge(dir.path()).await;
        for id in [TYPED_C, TYPED_D] {
            ns.create_node(nodespace_core::Node::new_with_id(
                id.into(),
                "task".into(),
                "a task".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
            ns.create_relationship(TYPED_A, "blocks", id, serde_json::json!({}))
                .await
                .unwrap();
        }
        // The workspace holds the edge until the other device removes it; it accepts no new
        // edge, so what is owed stays owed.
        let holds = Arc::new(AtomicBool::new(true));
        let script: Arc<CloudScript> = {
            let holds = holds.clone();
            Arc::new(
                move |method, path| match (method, path.split('?').next().unwrap_or("")) {
                    ("GET", "/rest/v1/relationships") if holds.load(Ordering::SeqCst) => {
                        (200, cloud_row(TYPED_A, TYPED_B, "blocks", 5))
                    }
                    ("GET", "/rest/v1/nodes") => (200, r#"[{"count":2}]"#.to_string()),
                    ("POST", "/rest/v1/relationships") => (503, "down".to_string()),
                    _ => (200, "[]".to_string()),
                },
            )
        };
        let (base, _seen) = spawn_scripted_cloud(script).await;
        let (ctx, state) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        at_edge_level(&ctx);
        mark_seeded_roots_synced(&ns, &state).await;
        {
            let mut st = state.lock().await;
            st.set_typed_edge(
                &nodespace_sync::state::TypedEdge::new(
                    TYPED_A,
                    TYPED_B,
                    "blocks",
                    TypedEdgeState::Synced,
                )
                .with_seq(5),
            );
            st.set_typed_edge(&nodespace_sync::state::TypedEdge::new(
                TYPED_A,
                TYPED_C,
                "blocks",
                TypedEdgeState::Owed,
            ));
            st.set_typed_edge(&nodespace_sync::state::TypedEdge::refused(
                TYPED_A,
                TYPED_D,
                "blocks",
                "not accepted",
            ));
        }
        let recovered = Arc::new(Notify::new());
        let (_token_tx, token_rx) = watch::channel("jwt".to_string());
        let events = ns.subscribe_to_events();
        let (_enable_tx, enable_rx) = watch::channel(0u64);
        let cancel = CancellationToken::new();
        let signals = PushRetrySignals {
            push_failed: Arc::new(Notify::new()),
            recovered: recovered.clone(),
            base: Duration::from_secs(3600),
            min_spacing: Duration::ZERO,
        };
        let task = {
            let cancel = cancel.clone();
            tokio::spawn(async move { ctx.run(token_rx, events, enable_rx, signals, cancel).await })
        };
        // The connect heal's reconcile finds the workspace holding the edge.
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(blocks_held(&ns).await);

        // The other device removes it while this one is away; the channels re-join.
        holds.store(false, Ordering::SeqCst);
        recovered.notify_one();
        let id = nodespace_sync::push::supabase::edge_id(TYPED_A, TYPED_B, "blocks");
        for _ in 0..1000 {
            if state.lock().await.typed_edge(&id).is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(!blocks_held(&ns).await, "removed here after the re-join");
        assert!(state.lock().await.typed_edge(&id).is_none());
        for (to, want) in [
            (TYPED_C, TypedEdgeState::Owed),
            (TYPED_D, TypedEdgeState::Refused),
        ] {
            let got = ns
                .get_related_nodes_with_edges(TYPED_A, "blocks", "out")
                .await
                .unwrap()
                .iter()
                .any(|(n, _)| n.id == to);
            assert!(got, "{want:?} edge kept");
            let rec = state
                .lock()
                .await
                .typed_edge(&nodespace_sync::push::supabase::edge_id(
                    TYPED_A, to, "blocks",
                ))
                .unwrap();
            assert_eq!(rec.state, want);
        }
        cancel.cancel();
        let _ = task.await;
    }

    /// The workspace, for the refused link check: the `tasks` links it holds, how many of the
    /// asked nodes it shows, whether a read of the links fails, and what else happens while
    /// one is served.
    #[derive(Default)]
    struct RefusedCloud {
        held: std::sync::Mutex<Vec<(String, String)>>,
        visible: std::sync::atomic::AtomicUsize,
        fails: std::sync::atomic::AtomicBool,
        on_read: std::sync::Mutex<Option<Box<dyn Fn() + Send>>>,
    }

    fn refused_links_cloud(cloud: Arc<RefusedCloud>) -> Arc<CloudScript> {
        use std::sync::atomic::Ordering;
        Arc::new(
            move |method, path| match (method, path.split('?').next().unwrap_or("")) {
                ("GET", "/rest/v1/relationships") => {
                    if cloud.fails.load(Ordering::SeqCst) {
                        return (500, "down".to_string());
                    }
                    if let Some(hook) = cloud.on_read.lock().unwrap().as_ref() {
                        hook();
                    }
                    // The held links among those the read names in its `or` filter.
                    let url = reqwest::Url::parse(&format!("http://cloud{path}")).unwrap();
                    let asked = url
                        .query_pairs()
                        .find(|(k, _)| k == "or")
                        .map(|(_, v)| v.into_owned())
                        .unwrap_or_default();
                    let rows: Vec<String> = cloud
                        .held
                        .lock()
                        .unwrap()
                        .iter()
                        .filter(|(a, b)| {
                            asked.contains(&format!(r#"and(in_node.eq."{a}",out_node.eq."{b}")"#))
                        })
                        .map(|(a, b)| cloud_row_item(a, b, "tasks", 5))
                        .collect();
                    (200, format!("[{}]", rows.join(",")))
                }
                ("GET", "/rest/v1/nodes") => (
                    200,
                    format!(r#"[{{"count":{}}}]"#, cloud.visible.load(Ordering::SeqCst)),
                ),
                _ => (200, "[]".to_string()),
            },
        )
    }

    fn refused_at_apply(a: &str, b: &str, seq: i64) -> nodespace_sync::state::TypedEdge {
        nodespace_sync::state::TypedEdge::not_applied(
            a,
            b,
            "tasks",
            &format!(
                "{}: the relationship is not defined here",
                nodespace_sync::state::APPLY_REFUSAL_PREFIX
            ),
            &serde_json::json!({}),
        )
        .with_seq(seq)
    }

    async fn local_items(ns: &Arc<NodeService>, ids: &[&str]) {
        for id in ids {
            ns.create_node(nodespace_core::Node::new_with_id(
                (*id).into(),
                "task".into(),
                "an item".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        }
    }

    const SPEC_1: &str = "00000000-0000-4000-8000-000000e00001";
    const SPEC_2: &str = "00000000-0000-4000-8000-000000e00002";
    /// Dropped from the workspace, and so from this device.
    const DROPPED: &str = "00000000-0000-4000-8000-000000e00003";
    const TEXT: &str = "00000000-0000-4000-8000-000000e00004";
    const ISSUE: &str = "00000000-0000-4000-8000-000000e00005";
    const HELD_FROM: &str = "00000000-0000-4000-8000-000000e00006";
    const HELD_TO: &str = "00000000-0000-4000-8000-000000e00007";

    /// A sweep context over a local store holding every item but `DROPPED`, with these refused
    /// links recorded.
    async fn refused_links(
        dir: &std::path::Path,
        base: &str,
        edges: &[nodespace_sync::state::TypedEdge],
    ) -> (PushSweepContext, Arc<Mutex<SyncStateManager>>) {
        let (ns, _) = local_node_with_edits(dir, &[]).await;
        local_items(&ns, &[SPEC_1, SPEC_2, TEXT, ISSUE, HELD_FROM, HELD_TO]).await;
        let (ctx, state) = scripted_sweep_ctx(base, ns, dir.join("state.json"));
        at_edge_level(&ctx);
        let mut st = state.lock().await;
        for e in edges {
            st.set_typed_edge(e);
        }
        drop(st);
        (ctx, state)
    }

    /// The case that was seen: two spec -> task links whose task was dropped (gone here too),
    /// and one text -> issue link deleted in the workspace while both items stay there. All
    /// three are forgotten, so the settings and the warning stop listing them. A link the
    /// workspace still holds stays, and so does a link the workspace refused at push.
    #[tokio::test]
    async fn a_link_refused_at_apply_that_the_workspace_lost_is_forgotten() {
        let cloud = Arc::new(RefusedCloud::default());
        cloud
            .held
            .lock()
            .unwrap()
            .push((HELD_FROM.into(), HELD_TO.into()));
        cloud.visible.store(2, std::sync::atomic::Ordering::SeqCst);
        let (base, _seen) = spawn_scripted_cloud(refused_links_cloud(cloud)).await;
        let dir = tempfile::tempdir().unwrap();
        let edges = [
            refused_at_apply(SPEC_1, DROPPED, 3),
            refused_at_apply(SPEC_2, DROPPED, 4),
            refused_at_apply(TEXT, ISSUE, 5),
            refused_at_apply(HELD_FROM, HELD_TO, 6),
            nodespace_sync::state::TypedEdge::refused(TEXT, HELD_TO, "tasks", "not accepted"),
        ];
        let (ctx, state) = refused_links(dir.path(), &base, &edges).await;
        assert!(state
            .lock()
            .await
            .refused_edges_summary()
            .unwrap()
            .starts_with("5 relationship(s)"));

        let forgotten = ctx
            .forget_refused_links_the_workspace_lost("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert_eq!(forgotten, 3);
        let st = state.lock().await;
        for lost in &edges[..3] {
            assert!(st.typed_edge(&lost.id()).is_none(), "{lost:?} forgotten");
        }
        assert!(
            st.typed_edge(&edges[3].id()).unwrap().is_apply_refusal(),
            "a held link stays"
        );
        assert_eq!(
            st.typed_edge(&edges[4].id()).unwrap().state,
            TypedEdgeState::Refused,
            "a push refusal keeps its record"
        );
        assert!(st
            .refused_edges_summary()
            .unwrap()
            .starts_with("2 relationship(s)"));
    }

    /// Both items are here, and the workspace returns neither the link nor one of its ends:
    /// the end is hidden from this person (perhaps for a moment), not deleted. The record
    /// stays, so the link applies once it can.
    #[tokio::test]
    async fn a_refused_link_with_an_end_hidden_in_the_workspace_stays() {
        let cloud = Arc::new(RefusedCloud::default());
        cloud.visible.store(1, std::sync::atomic::Ordering::SeqCst);
        let (base, _seen) = spawn_scripted_cloud(refused_links_cloud(cloud)).await;
        let dir = tempfile::tempdir().unwrap();
        let edge = refused_at_apply(TEXT, ISSUE, 5);
        let (ctx, state) = refused_links(dir.path(), &base, std::slice::from_ref(&edge)).await;
        let forgotten = ctx
            .forget_refused_links_the_workspace_lost("jwt", &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(forgotten, 0);
        assert_eq!(state.lock().await.typed_edge(&edge.id()), Some(edge));
    }

    /// A link given up while its end had not arrived: that end was never here, so its
    /// absence says nothing about a delete. Hidden in the workspace, the record stays; a link
    /// refused because its relationship is not defined here, whose end was here and is gone,
    /// is still forgotten.
    #[tokio::test]
    async fn a_link_given_up_for_an_end_that_never_arrived_stays_while_the_end_is_hidden() {
        let cloud = Arc::new(RefusedCloud::default());
        cloud.visible.store(1, std::sync::atomic::Ordering::SeqCst);
        let (base, _seen) = spawn_scripted_cloud(refused_links_cloud(cloud)).await;
        let dir = tempfile::tempdir().unwrap();
        let not_arrived = nodespace_sync::state::TypedEdge::not_applied(
            SPEC_1,
            DROPPED,
            "tasks",
            &format!(
                "{}: {}",
                nodespace_sync::state::APPLY_REFUSAL_PREFIX,
                super::super::apply::END_NOT_ARRIVED
            ),
            &serde_json::json!({}),
        );
        let not_defined = refused_at_apply(SPEC_2, DROPPED, 4);
        let (ctx, state) = refused_links(
            dir.path(),
            &base,
            &[not_arrived.clone(), not_defined.clone()],
        )
        .await;
        let forgotten = ctx
            .forget_refused_links_the_workspace_lost("jwt", &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(forgotten, 1);
        let st = state.lock().await;
        assert_eq!(st.typed_edge(&not_arrived.id()), Some(not_arrived));
        assert!(st.typed_edge(&not_defined.id()).is_none());
    }

    /// A reconnect soon after another does not ask about the same refused links again: the
    /// workspace still held them a moment ago. A record that changed is asked about at once.
    #[tokio::test]
    async fn the_same_refused_links_are_not_asked_about_again_at_once() {
        let cloud = Arc::new(RefusedCloud::default());
        cloud
            .held
            .lock()
            .unwrap()
            .push((HELD_FROM.into(), HELD_TO.into()));
        cloud.visible.store(2, std::sync::atomic::Ordering::SeqCst);
        let (base, seen) = spawn_scripted_cloud(refused_links_cloud(cloud)).await;
        let dir = tempfile::tempdir().unwrap();
        let edge = refused_at_apply(HELD_FROM, HELD_TO, 6);
        let (ctx, state) = refused_links(dir.path(), &base, std::slice::from_ref(&edge)).await;
        let reads = |seen: &[SeenRequest]| {
            seen.iter()
                .filter(|(m, p, _)| m == "GET" && p.contains("or="))
                .count()
        };
        let cancel = CancellationToken::new();

        ctx.forget_refused_links_the_workspace_lost("jwt", &cancel)
            .await
            .unwrap();
        let first = reads(&seen.lock().unwrap());
        assert!(first > 0, "asked");
        ctx.forget_refused_links_the_workspace_lost("jwt", &cancel)
            .await
            .unwrap();
        assert_eq!(reads(&seen.lock().unwrap()), first, "not asked again");

        state
            .lock()
            .await
            .set_typed_edge(&refused_at_apply(HELD_FROM, HELD_TO, 7));
        ctx.forget_refused_links_the_workspace_lost("jwt", &cancel)
            .await
            .unwrap();
        assert!(
            reads(&seen.lock().unwrap()) > first,
            "a changed record is asked about"
        );
    }

    /// While sync is off nothing is asked and nothing is forgotten.
    #[tokio::test]
    async fn refused_links_are_not_checked_while_sync_is_off() {
        let cloud = Arc::new(RefusedCloud::default());
        let (base, seen) = spawn_scripted_cloud(refused_links_cloud(cloud)).await;
        let dir = tempfile::tempdir().unwrap();
        let lost = refused_at_apply(SPEC_1, DROPPED, 3);
        let (ctx, state) = refused_links(dir.path(), &base, std::slice::from_ref(&lost)).await;
        crate::sync_settings::set_sync_enabled(&ctx.node_service, false)
            .await
            .unwrap();
        let forgotten = ctx
            .forget_refused_links_the_workspace_lost("jwt", &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(forgotten, 0);
        assert!(state.lock().await.typed_edge(&lost.id()).is_some());
        assert!(seen.lock().unwrap().is_empty(), "nothing asked");
    }

    /// Every refused link is asked about, however many sort before it: one past the first
    /// hundreds is still forgotten when the workspace lost it.
    #[tokio::test]
    async fn a_lost_link_past_many_held_ones_is_still_forgotten() {
        let cloud = Arc::new(RefusedCloud::default());
        let held: Vec<(String, String)> = (0..600)
            .map(|i| {
                (
                    format!("00000000-0000-4000-8000-0000000a{i:04}"),
                    HELD_TO.to_string(),
                )
            })
            .collect();
        *cloud.held.lock().unwrap() = held.clone();
        let (base, _seen) = spawn_scripted_cloud(refused_links_cloud(cloud)).await;
        let dir = tempfile::tempdir().unwrap();
        let mut edges: Vec<_> = held
            .iter()
            .map(|(a, b)| refused_at_apply(a, b, 5))
            .collect();
        // Sorts after every held one; its source is gone here.
        let lost = refused_at_apply("ffffffff-0000-4000-8000-000000000001", HELD_TO, 7);
        edges.push(lost.clone());
        let (ctx, state) = refused_links(dir.path(), &base, &edges).await;
        let forgotten = ctx
            .forget_refused_links_the_workspace_lost("jwt", &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(forgotten, 1);
        assert!(state.lock().await.typed_edge(&lost.id()).is_none());
    }

    /// The pull changes the record while the workspace is read (the link refused again with
    /// another row number): the check judged the old record, so the new one stays.
    #[tokio::test]
    async fn a_refused_link_the_pull_changed_during_the_check_stays() {
        let cloud = Arc::new(RefusedCloud::default());
        let (base, _seen) = spawn_scripted_cloud(refused_links_cloud(cloud.clone())).await;
        let dir = tempfile::tempdir().unwrap();
        let edge = refused_at_apply(SPEC_1, DROPPED, 3);
        let (ctx, state) = refused_links(dir.path(), &base, std::slice::from_ref(&edge)).await;
        let newer = refused_at_apply(SPEC_1, DROPPED, 9);
        {
            let state = state.clone();
            let newer = newer.clone();
            *cloud.on_read.lock().unwrap() = Some(Box::new(move || {
                state
                    .try_lock()
                    .expect("the check holds no state lock while it reads")
                    .set_typed_edge(&newer);
            }));
        }
        let forgotten = ctx
            .forget_refused_links_the_workspace_lost("jwt", &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(forgotten, 0);
        assert_eq!(state.lock().await.typed_edge(&edge.id()), Some(newer));
    }

    /// A read of the workspace that does not finish judges nothing: every record stays.
    #[tokio::test]
    async fn a_failed_read_forgets_no_refused_link() {
        let cloud = Arc::new(RefusedCloud::default());
        cloud.fails.store(true, std::sync::atomic::Ordering::SeqCst);
        let (base, _seen) = spawn_scripted_cloud(refused_links_cloud(cloud)).await;
        let dir = tempfile::tempdir().unwrap();
        let edge = refused_at_apply(SPEC_1, DROPPED, 3);
        let (ctx, state) = refused_links(dir.path(), &base, std::slice::from_ref(&edge)).await;
        assert!(ctx
            .forget_refused_links_the_workspace_lost("jwt", &CancellationToken::new())
            .await
            .is_err());
        assert!(state.lock().await.typed_edge(&edge.id()).is_some());
    }

    /// The check runs with the reconnect reconcile (the connect heal and a channel re-join),
    /// not on every pass: a pass with no reconcile owed asks nothing about refused links.
    #[tokio::test]
    async fn refused_links_are_checked_at_reconnect_and_not_on_every_pass() {
        let cloud = Arc::new(RefusedCloud::default());
        let (base, seen) = spawn_scripted_cloud(refused_links_cloud(cloud)).await;
        let dir = tempfile::tempdir().unwrap();
        let lost = refused_at_apply(SPEC_1, DROPPED, 3);
        let (ctx, state) = refused_links(dir.path(), &base, std::slice::from_ref(&lost)).await;
        let asks_about_lost = |seen: &[SeenRequest]| {
            seen.iter().any(|(m, p, _)| {
                m == "GET" && p.starts_with("/rest/v1/relationships") && p.contains("e00003")
            })
        };

        let mut pending = false;
        ctx.run_pass("jwt", &CancellationToken::new(), "test", &mut pending)
            .await;
        assert!(
            !asks_about_lost(&seen.lock().unwrap()),
            "not asked on a plain pass"
        );
        assert!(state.lock().await.typed_edge(&lost.id()).is_some());

        let mut pending = true;
        ctx.run_pass("jwt", &CancellationToken::new(), "test", &mut pending)
            .await;
        assert!(asks_about_lost(&seen.lock().unwrap()));
        assert!(
            state.lock().await.typed_edge(&lost.id()).is_none(),
            "forgotten at reconnect"
        );
    }

    /// An edge hidden by lost access looks removed, but an end is no longer visible: it is not
    /// treated as a removal and stays.
    #[tokio::test]
    async fn the_reconcile_does_not_remove_an_edge_whose_ends_are_not_visible() {
        let dir = tempfile::tempdir().unwrap();
        let (base, _seen) = spawn_scripted_cloud(reconcile_cloud(false, 1)).await;
        let (ctx, state, ns) = synced_blocks_edge(dir.path(), &base, true).await;
        let done = ctx
            .reconcile_typed_edge_removals("jwt", &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(done.removed_locally, 0);
        assert!(blocks_held(&ns).await);
        let id = nodespace_sync::push::supabase::edge_id(TYPED_A, TYPED_B, "blocks");
        assert!(state.lock().await.typed_edge(&id).is_some());
    }

    /// A workspace that is not at the edge level holds no typed edges; that is not "everything
    /// was removed". The read refuses, nothing is judged, and nothing is deleted anywhere.
    #[tokio::test]
    async fn the_reconcile_does_nothing_against_a_workspace_below_the_edge_level() {
        let dir = tempfile::tempdir().unwrap();
        let script: Arc<CloudScript> = Arc::new(|method, path| {
            if path.contains("typed_wire_level") {
                (200, "3".to_string())
            } else if method == "GET" && path.starts_with("/rest/v1/relationships") {
                (200, "[]".to_string())
            } else if method == "GET" {
                (200, r#"[{"count":2}]"#.to_string())
            } else {
                (200, r#"[{"id":"x"}]"#.to_string())
            }
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let ns = tasks_with_blocks_edge(dir.path()).await;
        let (ctx, state) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        state
            .lock()
            .await
            .set_typed_edge(&nodespace_sync::state::TypedEdge::new(
                TYPED_A,
                TYPED_B,
                "blocks",
                TypedEdgeState::Synced,
            ));
        let done = ctx
            .reconcile_typed_edge_removals("jwt", &CancellationToken::new())
            .await
            .unwrap();
        assert!(done.skipped_not_upgraded);
        assert!(blocks_held(&ns).await);
        assert!(!seen.lock().unwrap().iter().any(|(m, _, _)| m == "DELETE"));
    }

    /// A read of the workspace that fails says nothing: no removal is inferred from it.
    #[tokio::test]
    async fn the_reconcile_infers_nothing_from_a_failed_read() {
        let dir = tempfile::tempdir().unwrap();
        let script: Arc<CloudScript> = Arc::new(|_, _| (503, "down".to_string()));
        let (base, _seen) = spawn_scripted_cloud(script).await;
        let (ctx, _state, ns) = synced_blocks_edge(dir.path(), &base, true).await;
        assert!(ctx
            .reconcile_typed_edge_removals("jwt", &CancellationToken::new())
            .await
            .is_err());
        assert!(blocks_held(&ns).await);
    }

    /// More edges look removed here than one reconcile may delete in the workspace (a restored
    /// or rebuilt database looks like this): none is deleted.
    #[tokio::test]
    async fn the_reconcile_deletes_nothing_when_too_many_look_removed_here() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _) = local_node_with_edits(dir.path(), &[]).await;
        let script: Arc<CloudScript> = Arc::new(|method, path| {
            match (method, path.split('?').next().unwrap_or("")) {
                ("GET", "/rest/v1/relationships") => {
                    // The workspace holds every edge asked for.
                    let ids: Vec<String> = (0..=MAX_INFERRED_CLOUD_REMOVALS)
                        .map(|i| {
                            cloud_row_item(
                                &format!("00000000-0000-4000-8000-{:012x}", 0xd10000 + i),
                                TYPED_B,
                                "blocks",
                                5,
                            )
                        })
                        .collect();
                    (200, format!("[{}]", ids.join(",")))
                }
                ("GET", "/rest/v1/nodes") => (200, r#"[{"count":2}]"#.to_string()),
                ("DELETE", _) => (200, r#"[{"id":"x"}]"#.to_string()),
                _ => (200, "[]".to_string()),
            }
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, state) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        at_edge_level(&ctx);
        ns.create_node(nodespace_core::Node::new_with_id(
            TYPED_B.into(),
            "task".into(),
            "t".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        for i in 0..=MAX_INFERRED_CLOUD_REMOVALS {
            let id = format!("00000000-0000-4000-8000-{:012x}", 0xd10000 + i);
            ns.create_node(nodespace_core::Node::new_with_id(
                id.clone(),
                "task".into(),
                "t".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
            state
                .lock()
                .await
                .set_typed_edge(&nodespace_sync::state::TypedEdge::new(
                    &id,
                    TYPED_B,
                    "blocks",
                    TypedEdgeState::Synced,
                ));
        }
        let done = ctx
            .reconcile_typed_edge_removals("jwt", &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(done.removed_in_cloud, 0);
        assert!(!seen.lock().unwrap().iter().any(|(m, _, _)| m == "DELETE"));
    }

    /// A removal the workspace refuses in the reconcile is recorded and shown, not lost.
    #[tokio::test]
    async fn a_removal_the_workspace_refuses_in_the_reconcile_is_shown() {
        let dir = tempfile::tempdir().unwrap();
        let script: Arc<CloudScript> =
            Arc::new(
                |method, path| match (method, path.split('?').next().unwrap_or("")) {
                    ("DELETE", _) => (200, "[]".to_string()),
                    ("GET", "/rest/v1/relationships") => {
                        (200, cloud_row(TYPED_A, TYPED_B, "blocks", 5))
                    }
                    _ => (200, r#"[{"count":2}]"#.to_string()),
                },
            );
        let (base, _seen) = spawn_scripted_cloud(script).await;
        let (ctx, state, _ns) = synced_blocks_edge(dir.path(), &base, false).await;
        ctx.reconcile_typed_edge_removals("jwt", &CancellationToken::new())
            .await
            .unwrap();
        assert!(state
            .lock()
            .await
            .status_notice()
            .unwrap()
            .contains("refused the removal"));
    }

    /// A removal the live push could not send is sent by the sweep, then forgotten; an edge
    /// that exists again is no longer a removal.
    #[tokio::test]
    async fn the_typed_edge_sweep_sends_an_owed_removal() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _) = local_node_with_edits(dir.path(), &[]).await;
        let script: Arc<CloudScript> = Arc::new(|_, _| (200, r#"[{"id":"x"}]"#.to_string()));
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, state) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        at_edge_level(&ctx);
        state
            .lock()
            .await
            .set_typed_edge(&nodespace_sync::state::TypedEdge::new(
                TYPED_A,
                TYPED_B,
                "blocks",
                TypedEdgeState::RemovalOwed,
            ));
        ctx.push_unsynced_typed_edges_once("jwt", &CancellationToken::new())
            .await
            .unwrap();
        let id = nodespace_sync::push::supabase::edge_id(TYPED_A, TYPED_B, "blocks");
        assert!(seen.lock().unwrap().iter().any(|(m, path, _)| m == "DELETE"
            && path.contains(&format!("in_node=eq.{TYPED_A}"))
            && path.contains("relationship_type=eq.blocks")));
        assert!(state.lock().await.typed_edge(&id).is_none());
    }

    /// An edge whose endpoint is not in the cloud yet is held, not settled: it goes out
    /// on the pass after the endpoint exists, and the pass does not ask for a retry timer.
    #[tokio::test]
    async fn the_mention_sweep_holds_an_edge_until_both_endpoints_exist() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let ns = imported_mention(dir.path()).await;
        let target_in_cloud = Arc::new(AtomicBool::new(false));
        let flag = target_in_cloud.clone();
        let script: Arc<CloudScript> = Arc::new(move |_, _| {
            if flag.load(Ordering::SeqCst) {
                (201, String::new())
            } else {
                (
                    409,
                    r#"{"code":"23503","details":"Key (out_node)=(x) is not present in table \"nodes\".","message":"violates foreign key constraint \"relationships_out_node_fkey\""}"#.to_string(),
                )
            }
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let cancel = CancellationToken::new();
        let id = nodespace_sync::push::supabase::edge_id(MENTION_SRC, MENTION_TGT, "mentions");

        let retry = ctx
            .push_unsynced_mentions_once("jwt", &cancel)
            .await
            .unwrap();
        assert!(!retry, "a held edge waits for the node sweep, not a timer");
        assert!(sync_state.lock().await.edge_endpoints(&id).is_none());

        target_in_cloud.store(true, Ordering::SeqCst);
        ctx.push_unsynced_mentions_once("jwt", &cancel)
            .await
            .unwrap();

        assert_eq!(relationship_posts(&seen.lock().unwrap()).len(), 2);
        assert!(sync_state.lock().await.edge_endpoints(&id).is_some());
    }

    /// An edge recorded as held by the cloud (by an earlier session's push or by the pull)
    /// is not sent again by a new session, whose settled set starts empty.
    #[tokio::test]
    async fn the_mention_sweep_does_not_resend_an_edge_recorded_as_held() {
        let dir = tempfile::tempdir().unwrap();
        let ns = imported_mention(dir.path()).await;
        let script: Arc<CloudScript> = Arc::new(|_, _| (201, String::new()));
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let id = nodespace_sync::push::supabase::edge_id(MENTION_SRC, MENTION_TGT, "mentions");
        sync_state
            .lock()
            .await
            .record_edge_endpoints(&id, MENTION_SRC, MENTION_TGT);

        ctx.push_unsynced_mentions_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert!(seen.lock().unwrap().is_empty(), "nothing is sent");
    }

    fn mention_edge_id() -> String {
        nodespace_sync::push::supabase::edge_id(MENTION_SRC, MENTION_TGT, "mentions")
    }

    fn denied_body() -> String {
        r#"{"code":"42501","details":null,"hint":null,"message":"new row violates row-level security policy for table \"relationships\""}"#.to_string()
    }

    /// An edge the pull applied while a pass was running is recorded and held here by the
    /// time its delete would go out: it is not a removal. (The pass reads the record
    /// first and judges each candidate again against the live store and the record.)
    #[tokio::test]
    async fn a_mention_edge_held_here_is_not_retired_as_removed() {
        let dir = tempfile::tempdir().unwrap();
        let ns = imported_mention(dir.path()).await;
        let script: Arc<CloudScript> = Arc::new(|_, _| (200, "[]".to_string()));
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let id = mention_edge_id();
        sync_state
            .lock()
            .await
            .record_edge_endpoints(&id, MENTION_SRC, MENTION_TGT);
        // The pass's early read said "gone"; the live store has the edge.
        let stale = vec![(id.clone(), MENTION_SRC.to_string(), MENTION_TGT.to_string())];
        assert_eq!(ns.get_mentions(MENTION_SRC).await.unwrap().len(), 1);

        ctx.retire_removed_mentions("jwt", &CancellationToken::new(), stale)
            .await
            .unwrap();

        assert!(seen.lock().unwrap().iter().all(|(m, _, _)| m != "DELETE"));
        assert!(sync_state.lock().await.edge_endpoints(&id).is_some());
    }

    /// An edge that stopped being recorded (the pull's delete took it out) is not
    /// deleted again by a pass that read it earlier.
    #[tokio::test]
    async fn a_mention_edge_no_longer_recorded_is_not_deleted_by_a_stale_pass() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, gone_source) = local_node_with_edits(dir.path(), &[]).await;
        let script: Arc<CloudScript> = Arc::new(|_, _| (200, "[]".to_string()));
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, _sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let id = nodespace_sync::push::supabase::edge_id(&gone_source, MENTION_TGT, "mentions");
        let stale = vec![(id, gone_source.clone(), MENTION_TGT.to_string())];

        ctx.retire_removed_mentions("jwt", &CancellationToken::new(), stale)
            .await
            .unwrap();

        assert!(seen.lock().unwrap().is_empty(), "nothing was sent");
    }

    /// The cloud checks access before the foreign key, so a refusal for an edge whose
    /// endpoint is not in the cloud yet says nothing: the edge stays unsettled and goes
    /// out again once both nodes are there.
    #[tokio::test]
    async fn an_access_refusal_before_the_nodes_are_in_the_cloud_is_not_final() {
        let dir = tempfile::tempdir().unwrap();
        let ns = imported_mention(dir.path()).await;
        let script: Arc<CloudScript> = Arc::new(|_, _| (403, denied_body()));
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let cancel = CancellationToken::new();

        let retry = ctx
            .push_unsynced_mentions_once("jwt", &cancel)
            .await
            .unwrap();
        assert!(!retry);
        ctx.push_unsynced_mentions_once("jwt", &cancel)
            .await
            .unwrap();
        assert_eq!(
            relationship_posts(&seen.lock().unwrap()).len(),
            2,
            "offered again while the nodes are not known to be in the cloud"
        );

        {
            let mut st = sync_state.lock().await;
            st.mark_synced(MENTION_SRC, 1);
            st.mark_synced(MENTION_TGT, 1);
        }
        ctx.push_unsynced_mentions_once("jwt", &cancel)
            .await
            .unwrap();
        assert_eq!(relationship_posts(&seen.lock().unwrap()).len(), 3);
        ctx.push_unsynced_mentions_once("jwt", &cancel)
            .await
            .unwrap();
        assert_eq!(
            relationship_posts(&seen.lock().unwrap()).len(),
            3,
            "a refusal with both nodes in the cloud is final"
        );
    }

    /// Before the cloud takes `mentions` it answers every such row with a CHECK
    /// violation: settled for the session, no retry timer.
    #[tokio::test]
    async fn a_cloud_that_does_not_take_mentions_yet_settles_the_edge() {
        let dir = tempfile::tempdir().unwrap();
        let ns = imported_mention(dir.path()).await;
        let script: Arc<CloudScript> = Arc::new(|_, _| {
            (
                400,
                r#"{"code":"23514","details":null,"hint":null,"message":"new row for relation \"relationships\" violates check constraint"}"#.to_string(),
            )
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, _sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let cancel = CancellationToken::new();

        let retry = ctx
            .push_unsynced_mentions_once("jwt", &cancel)
            .await
            .unwrap();
        assert!(!retry, "no retry timer for a cloud that is behind");
        ctx.push_unsynced_mentions_once("jwt", &cancel)
            .await
            .unwrap();

        assert_eq!(relationship_posts(&seen.lock().unwrap()).len(), 1);
    }

    /// An edge to a device-only item (a native tool) is withheld by the writer: nothing
    /// goes out and the pass asks for no retry.
    #[tokio::test]
    async fn the_mention_sweep_sends_nothing_for_a_device_only_endpoint() {
        let dir = tempfile::tempdir().unwrap();
        let ns = imported_mention(dir.path()).await;
        let v = ns.get_node(MENTION_TGT).await.unwrap().unwrap().version;
        ns.update_node(
            MENTION_TGT,
            v,
            nodespace_core::NodeUpdate {
                node_type: Some("tool-native".into()),
                properties: Some(serde_json::json!({
                    "_seed": {"key": "k", "config_version": "v"},
                    "tool-native": {"handler": "h"}
                })),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let script: Arc<CloudScript> = Arc::new(|_, _| (201, String::new()));
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (mut ctx, _sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        ctx.writer = ctx.writer.clone().with_built_in_gate(
            nodespace_sync::built_in_policy::BuiltInGate::new(ns.clone()),
        );

        let retry = ctx
            .push_unsynced_mentions_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert!(!retry);
        assert!(seen.lock().unwrap().is_empty(), "nothing was sent");
    }

    /// A mention of a seeded root a member's bind held back (the workspace's copy has not
    /// arrived, so the cloud may not hold the row) is not sent: the edge would fail the
    /// cloud's foreign key and stay stuck. The pass asks for no retry; the edge goes once a
    /// pull lands the root.
    #[tokio::test]
    async fn the_mention_sweep_holds_an_edge_to_a_root_the_cloud_may_not_hold() {
        let dir = tempfile::tempdir().unwrap();
        let ns = imported_mention(dir.path()).await;
        let v = ns.get_node(MENTION_TGT).await.unwrap().unwrap().version;
        ns.update_node(
            MENTION_TGT,
            v,
            nodespace_core::NodeUpdate::new()
                .with_properties(serde_json::json!({"_seed": {"key": "k", "config_version": "v"}})),
        )
        .await
        .unwrap();
        let script: Arc<CloudScript> = Arc::new(|_, _| (201, String::new()));
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (mut ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        sync_state
            .lock()
            .await
            .hold_unconfirmed_roots([&MENTION_TGT.to_string()]);
        let handle = sync_state.lock().await.unconfirmed_roots_handle();
        ctx.writer = ctx.writer.clone().with_built_in_gate(
            nodespace_sync::built_in_policy::BuiltInGate::new(ns.clone())
                .with_unconfirmed_roots(handle),
        );

        let retry = ctx
            .push_unsynced_mentions_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert!(!retry, "a held edge is not a failure to retry");
        assert!(seen.lock().unwrap().is_empty(), "nothing was sent");
    }

    /// A seeded root a member's bind held back (the workspace's copy has not arrived) is
    /// one the writer refuses to send, so the sweep does not count it as owed either: a
    /// sweep with nothing else pending sends nothing and asks for no retry. Counted as
    /// owed, every pass offered it, the writer refused it, and the pass asked to run again
    /// for ever.
    #[tokio::test]
    async fn the_node_sweep_settles_with_only_a_held_back_seeded_root_unsynced() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _) = local_node_with_edits(dir.path(), &[]).await;
        let script: Arc<CloudScript> =
            Arc::new(|_, path| (500, format!("unexpected request: {path}")));
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (mut ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        // Everything already in the database (the note, the seeded person, the seeded
        // roots) is in the cloud as it is here.
        mark_every_listed_node_synced(&ns, &sync_state).await;
        let held = ns
            .create_node(nodespace_core::Node::new(
                "text".into(),
                "a skill the workspace does not hold yet".into(),
                serde_json::json!({"_seed": {"key": "k", "config_version": "v"}}),
            ))
            .await
            .unwrap();
        sync_state.lock().await.hold_unconfirmed_roots([&held]);
        let handle = sync_state.lock().await.unconfirmed_roots_handle();
        ctx.writer = ctx.writer.clone().with_built_in_gate(
            nodespace_sync::built_in_policy::BuiltInGate::new(ns.clone())
                .with_unconfirmed_roots(handle),
        );

        let cancel = CancellationToken::new();
        for pass in 0..2 {
            let retry = ctx.push_unsynced_once("jwt", &cancel).await.unwrap();
            assert!(!retry, "pass {pass}: nothing real is pending");
        }
        assert!(seen.lock().unwrap().is_empty(), "nothing was sent");
    }

    /// Notes core's listing never shows (a comment, a date container) that the cloud was
    /// seen to hold are not deletes this device lost: a sweep with nothing else pending
    /// parks none, sends nothing and asks for no retry, pass after pass. Read from the
    /// listing, each was parked every pass, dropped by the drain as existing, and parked
    /// again, so the sweep never settled.
    #[tokio::test]
    async fn the_node_sweep_settles_when_the_record_holds_notes_the_listing_leaves_out() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, own) = local_node_with_edits(dir.path(), &[]).await;
        let comment = ns.create_comment(&own, "a comment", None).await.unwrap();
        let date = "2026-12-15".to_string();
        let script: Arc<CloudScript> =
            Arc::new(|_, path| (500, format!("unexpected request: {path}")));
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (mut ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        mark_every_listed_node_synced(&ns, &sync_state).await;
        {
            let mut st = sync_state.lock().await;
            let v = ns.get_node(&comment).await.unwrap().unwrap().version as u64;
            st.mark_synced(&comment, v);
            st.confirm_local(&comment, v);
            for id in [&own, &comment, &date] {
                st.record_synced_id(id);
            }
            st.begin_db_stamp(None, "stamp-1");
            st.commit_db_stamp();
            st.set_lost_delete_confirm_after(Duration::ZERO);
        }
        ctx.writer = ctx.writer.clone().with_built_in_gate(
            nodespace_sync::built_in_policy::BuiltInGate::new(ns.clone()),
        );

        let cancel = CancellationToken::new();
        for pass in 0..3 {
            let retry = ctx.push_unsynced_once("jwt", &cancel).await.unwrap();
            assert!(!retry, "pass {pass}: nothing real is pending");
            assert!(sync_state.lock().await.pending_deletes().is_empty());
        }
        assert!(seen.lock().unwrap().is_empty(), "nothing was sent");
    }

    /// An edge touching an AI chat never leaves the device.
    #[tokio::test]
    async fn the_mention_sweep_never_sends_an_edge_touching_a_chat() {
        let dir = tempfile::tempdir().unwrap();
        let ns = imported_mention(dir.path()).await;
        let script: Arc<CloudScript> = Arc::new(|_, _| (201, String::new()));
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, _sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        ctx.chat_gate.note_chat(MENTION_TGT);

        let retry = ctx
            .push_unsynced_mentions_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert!(!retry);
        assert!(seen.lock().unwrap().is_empty(), "nothing was sent");
    }

    /// A source that is archived keeps its edges here, so the cloud's are not retired.
    #[tokio::test]
    async fn an_archived_source_keeps_its_mention_edges_and_the_sweep_leaves_them() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _) = local_node_with_edits(dir.path(), &[]).await;
        ns.create_node(nodespace_core::Node::new_with_id(
            MENTION_TGT.into(),
            "text".into(),
            "the target".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_node_with_parent(nodespace_core::services::CreateNodeParams {
            id: Some(MENTION_SRC.to_string()),
            node_type: "text".into(),
            content: format!("see [t](nodespace://{MENTION_TGT})"),
            parent_id: None,
            position: nodespace_core::services::InsertPositionOwned::End,
            properties: serde_json::json!({}),
            lifecycle_status: Some("archived".to_string()),
        })
        .await
        .unwrap();
        assert_eq!(
            ns.get_node(MENTION_SRC)
                .await
                .unwrap()
                .unwrap()
                .lifecycle_status,
            "archived"
        );
        assert_eq!(
            ns.get_mentions(MENTION_SRC).await.unwrap(),
            vec![MENTION_TGT.to_string()],
            "an archived source keeps its edge"
        );
        let script: Arc<CloudScript> = Arc::new(|_, _| (200, "[]".to_string()));
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        sync_state
            .lock()
            .await
            .record_edge_endpoints(&mention_edge_id(), MENTION_SRC, MENTION_TGT);

        ctx.push_unsynced_mentions_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert!(seen.lock().unwrap().iter().all(|(m, _, _)| m != "DELETE"));
    }

    /// An edge made through the API has no marker in the source's text; it is still the
    /// device's edge, not a removal.
    #[tokio::test]
    async fn an_edge_made_without_a_marker_is_not_retired() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _) = local_node_with_edits(dir.path(), &[]).await;
        for id in [MENTION_SRC, MENTION_TGT] {
            ns.create_node(nodespace_core::Node::new_with_id(
                id.into(),
                "text".into(),
                "no marker here".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        }
        ns.create_mention(MENTION_SRC, MENTION_TGT).await.unwrap();
        let script: Arc<CloudScript> = Arc::new(|_, _| (200, "[]".to_string()));
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        sync_state
            .lock()
            .await
            .record_edge_endpoints(&mention_edge_id(), MENTION_SRC, MENTION_TGT);

        ctx.push_unsynced_mentions_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert!(seen.lock().unwrap().iter().all(|(m, _, _)| m != "DELETE"));
    }

    /// A settled edge the device no longer holds is forgotten, so it is offered afresh
    /// if it comes back.
    #[tokio::test]
    async fn a_settled_mention_edge_that_goes_away_is_offered_again_when_it_returns() {
        let dir = tempfile::tempdir().unwrap();
        let ns = imported_mention(dir.path()).await;
        let script: Arc<CloudScript> = Arc::new(|_, _| (403, denied_body()));
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        {
            let mut st = sync_state.lock().await;
            st.mark_synced(MENTION_SRC, 1);
            st.mark_synced(MENTION_TGT, 1);
        }
        let cancel = CancellationToken::new();
        ctx.push_unsynced_mentions_once("jwt", &cancel)
            .await
            .unwrap();
        ctx.push_unsynced_mentions_once("jwt", &cancel)
            .await
            .unwrap();
        assert_eq!(
            relationship_posts(&seen.lock().unwrap()).len(),
            1,
            "settled"
        );

        ns.delete_mention(MENTION_SRC, MENTION_TGT).await.unwrap();
        ctx.push_unsynced_mentions_once("jwt", &cancel)
            .await
            .unwrap();
        ns.create_mention(MENTION_SRC, MENTION_TGT).await.unwrap();
        ctx.push_unsynced_mentions_once("jwt", &cancel)
            .await
            .unwrap();

        assert_eq!(relationship_posts(&seen.lock().unwrap()).len(), 2);
    }

    /// A mention recorded as held by the cloud that this device no longer has (the marker
    /// left the text) is deleted there by its id.
    #[tokio::test]
    async fn the_mention_sweep_deletes_a_recorded_edge_the_device_removed() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, gone_source) = local_node_with_edits(dir.path(), &[]).await;
        let script: Arc<CloudScript> = Arc::new(|method, _| match method {
            "DELETE" => (200, "[]".to_string()),
            _ => (201, String::new()),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let id = nodespace_sync::push::supabase::edge_id(&gone_source, MENTION_TGT, "mentions");
        sync_state
            .lock()
            .await
            .record_edge_endpoints(&id, &gone_source, MENTION_TGT);

        ctx.push_unsynced_mentions_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let deletes: Vec<_> = seen
            .lock()
            .unwrap()
            .iter()
            .filter(|(m, _, _)| m == "DELETE")
            .map(|(_, path, _)| path.clone())
            .collect();
        assert_eq!(deletes.len(), 1, "{deletes:?}");
        assert!(deletes[0].contains(&format!("id=eq.{id}")), "{deletes:?}");
        assert!(sync_state.lock().await.edge_endpoints(&id).is_none());
    }

    /// More recorded edges gone at once than an edit explains is a restored or rebuilt
    /// database: none is deleted in the cloud.
    #[tokio::test]
    async fn the_mention_sweep_deletes_nothing_when_too_many_recorded_edges_are_gone() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _) = local_node_with_edits(dir.path(), &[]).await;
        let script: Arc<CloudScript> = Arc::new(|_, _| (200, "[]".to_string()));
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        for n in 0..=MAX_INFERRED_CLOUD_REMOVALS {
            let source = format!("00000000-0000-4000-8000-{n:012}");
            let id = nodespace_sync::push::supabase::edge_id(&source, MENTION_TGT, "mentions");
            sync_state
                .lock()
                .await
                .record_edge_endpoints(&id, &source, MENTION_TGT);
        }

        ctx.push_unsynced_mentions_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert!(
            seen.lock().unwrap().iter().all(|(m, _, _)| m != "DELETE"),
            "no delete is sent"
        );
        assert_eq!(
            sync_state.lock().await.edge_endpoints_snapshot().len(),
            MAX_INFERRED_CLOUD_REMOVALS + 1,
            "the records stay"
        );
    }

    /// A cloud that takes edge deletes and answers the read of which nodes are deleted
    /// (`is_deleted=eq.true`) with every id asked about when `deleted`, else with none.
    fn cloud_with_probe(deleted: bool) -> Arc<CloudScript> {
        Arc::new(move |method, path| match method {
            "DELETE" => (200, r#"[{"id":"x"}]"#.to_string()),
            "GET" if path.starts_with("/rest/v1/nodes") && deleted => {
                let rows: Vec<String> = path
                    .replace("%22", " ")
                    .split(|c: char| !(c.is_ascii_hexdigit() || c == '-'))
                    .filter(|t| t.len() == 36)
                    .map(|t| format!(r#"{{"id":"{t}"}}"#))
                    .collect();
                (200, format!("[{}]", rows.join(",")))
            }
            _ => (200, "[]".to_string()),
        })
    }

    fn deletes_of(seen: &Arc<std::sync::Mutex<Vec<SeenRequest>>>) -> Vec<String> {
        seen.lock()
            .unwrap()
            .iter()
            .filter(|(m, _, _)| m == "DELETE")
            .map(|(_, path, _)| path.clone())
            .collect()
    }

    /// The other device deleted a note this device mentions or is mentioned by: the
    /// pulled delete removed the edge rows locally with no edge event, and the cloud
    /// confirms the note is deleted, so the recorded edge is deleted by id (once).
    #[tokio::test]
    async fn a_note_deleted_on_the_other_device_has_its_recorded_mention_edge_deleted() {
        for deleted in [MENTION_SRC, MENTION_TGT] {
            let dir = tempfile::tempdir().unwrap();
            let ns = imported_mention(dir.path()).await;
            let (base, seen) = spawn_scripted_cloud(cloud_with_probe(true)).await;
            let (ctx, sync_state) =
                scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
            let id = mention_edge_id();
            sync_state
                .lock()
                .await
                .record_edge_endpoints(&id, MENTION_SRC, MENTION_TGT);
            // what applying the other device's tombstone does to this device
            let node = ns.get_node(deleted).await.unwrap().unwrap();
            ns.delete_node(deleted, node.version).await.unwrap();

            let retry = ctx
                .retire_mentions_of_deleted_notes(
                    "jwt",
                    &CancellationToken::new(),
                    &[deleted.to_string()],
                )
                .await;
            assert!(!retry);
            let deletes = deletes_of(&seen);
            assert_eq!(deletes.len(), 1, "{deleted}: {deletes:?}");
            assert!(deletes[0].contains(&format!("id=eq.{id}")), "{deletes:?}");
            assert!(sync_state.lock().await.edge_endpoints(&id).is_none());

            // asked again (the same delete seen twice): nothing recorded, nothing sent
            ctx.retire_mentions_of_deleted_notes(
                "jwt",
                &CancellationToken::new(),
                &[deleted.to_string()],
            )
            .await;
            assert_eq!(deletes_of(&seen).len(), 1, "once");
        }
    }

    /// The same pulled delete, arriving as an event on the sweep loop's channel: the loop
    /// notes the note (it has recorded edges), settles the burst once it is quiet, and the
    /// cloud then receives the edge delete. A delete the person made here (no sync origin
    /// tag) is not a trigger.
    #[tokio::test]
    async fn a_pulled_delete_event_reaches_the_cloud_through_the_sweep_loop() {
        let dir = tempfile::tempdir().unwrap();
        let ns = imported_mention(dir.path()).await;
        let (base, seen) = spawn_scripted_cloud(cloud_with_probe(true)).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let id = mention_edge_id();
        let (events_tx, events_rx) = broadcast::channel::<EventEnvelope>(16);
        let (cancel, task) = spawn_sweep_loop(ctx, events_rx);
        // Past the connect-time passes, which would retire the edge themselves if it were
        // recorded and its note gone by now.
        tokio::time::sleep(Duration::from_millis(300)).await;
        sync_state
            .lock()
            .await
            .record_edge_endpoints(&id, MENTION_SRC, MENTION_TGT);
        let node = ns.get_node(MENTION_TGT).await.unwrap().unwrap();
        ns.delete_node(MENTION_TGT, node.version).await.unwrap();
        let before = deletes_of(&seen).len();
        let deleted = || DomainEvent::NodeDeleted {
            id: MENTION_TGT.to_string(),
            node_type: "text".to_string(),
        };

        events_tx
            .send(envelope(deleted(), Some("tauri-main")))
            .unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(
            deletes_of(&seen).len(),
            before,
            "a local delete is not a trigger"
        );

        events_tx
            .send(envelope(
                deleted(),
                Some(nodespace_sync::echo::SYNC_SERVICE_CLIENT_ID),
            ))
            .unwrap();
        let landed = until_true(|| deletes_of(&seen).len() > before).await;
        cancel.cancel();
        let _ = task.await;

        assert!(
            landed,
            "the flush sent the edge delete: {:?}",
            deletes_of(&seen)
        );
        let deletes = deletes_of(&seen);
        assert!(
            deletes.iter().any(|d| d.contains(&format!("id=eq.{id}"))),
            "{deletes:?}"
        );
        assert!(sync_state.lock().await.edge_endpoints(&id).is_none());
    }

    /// A recorded mention edge the gate holds for good (an admitted chat's edge while the
    /// workspace is not typed) must not keep a retry going: the sweep pass sends nothing,
    /// leaves the edge recorded and owes no retry, so the backoff is reset rather than
    /// escalated and nothing re-arms a timer after each pass. The pulled-delete path is
    /// the same (the held ids are not even asked about).
    #[tokio::test]
    async fn a_permanently_held_mention_edge_owes_no_retry_pass_after_pass() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _) = local_node_with_edits(dir.path(), &[]).await;
        let (base, seen) = spawn_scripted_cloud(cloud_with_probe(true)).await;
        let (mut ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let setting = nodespace_sync::chat_policy::ChatSyncSetting::unknown();
        setting.set_read(Some(true));
        setting.set_private_collection(Some("eeeeeeee-0000-0000-0000-00000000000a"));
        setting.record_created_here("chat-1");
        setting.record_created_here("msg-1");
        let gate = ChatGate::by_type_only().with_setting(setting);
        gate.note_chat("chat-1");
        gate.note_chat("msg-1");
        ctx.writer = ctx.writer.clone().with_chat_gate(gate);
        ctx.writer.typed_wire().set_level(0);
        assert!(!ctx.writer.typed_wire().is_upgraded());
        let id = nodespace_sync::push::supabase::edge_id("chat-1", "msg-1", "mentions");
        sync_state
            .lock()
            .await
            .record_edge_endpoints(&id, "chat-1", "msg-1");

        for pass in 0..3 {
            let retry = ctx
                .push_unsynced_mentions_once("jwt", &CancellationToken::new())
                .await
                .unwrap();
            assert!(!retry, "pass {pass}: a held edge asks for no retry");
        }
        let retry = ctx
            .retire_mentions_of_deleted_notes("jwt", &CancellationToken::new(), &["chat-1".into()])
            .await;
        assert!(!retry, "the pulled-delete path asks for none either");
        assert!(sync_state.lock().await.edge_endpoints(&id).is_some());
        assert!(deletes_of(&seen).is_empty(), "nothing was sent");
    }

    /// A note gone from this device while the cloud still holds it live (access lost,
    /// a reset) is not a delete: the workspace's edge stays.
    #[tokio::test]
    async fn a_note_dropped_from_the_device_but_live_in_the_cloud_keeps_its_cloud_edge() {
        let dir = tempfile::tempdir().unwrap();
        let ns = imported_mention(dir.path()).await;
        let (base, seen) = spawn_scripted_cloud(cloud_with_probe(false)).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let id = mention_edge_id();
        sync_state
            .lock()
            .await
            .record_edge_endpoints(&id, MENTION_SRC, MENTION_TGT);
        let node = ns.get_node(MENTION_SRC).await.unwrap().unwrap();
        ns.delete_node(MENTION_SRC, node.version).await.unwrap();

        ctx.retire_mentions_of_deleted_notes(
            "jwt",
            &CancellationToken::new(),
            &[MENTION_SRC.to_string()],
        )
        .await;

        assert!(deletes_of(&seen).is_empty());
        assert!(sync_state.lock().await.edge_endpoints(&id).is_some());
    }

    /// The sweep's safety stays for an unexplained mass loss, but edges of notes the
    /// cloud holds as deleted are removed even when there are more than the cap (a bulk
    /// delete of linked notes).
    #[tokio::test]
    async fn the_mention_sweep_deletes_the_edges_of_deleted_notes_even_past_the_cap() {
        for (probe, expect) in [(true, MAX_INFERRED_CLOUD_REMOVALS + 5), (false, 0)] {
            let dir = tempfile::tempdir().unwrap();
            let (ns, _) = local_node_with_edits(dir.path(), &[]).await;
            let (base, seen) = spawn_scripted_cloud(cloud_with_probe(probe)).await;
            let (ctx, sync_state) =
                scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
            let total = MAX_INFERRED_CLOUD_REMOVALS + 5;
            for n in 0..total {
                let source = format!("00000000-0000-4000-8000-{n:012}");
                let id = nodespace_sync::push::supabase::edge_id(&source, MENTION_TGT, "mentions");
                sync_state
                    .lock()
                    .await
                    .record_edge_endpoints(&id, &source, MENTION_TGT);
            }

            ctx.push_unsynced_mentions_once("jwt", &CancellationToken::new())
                .await
                .unwrap();

            assert_eq!(deletes_of(&seen).len(), expect, "probe {probe}");
            assert_eq!(
                sync_state.lock().await.edge_endpoints_snapshot().len(),
                total - expect
            );
        }
    }

    #[test]
    fn only_a_delete_applied_from_the_cloud_is_a_pulled_node_delete() {
        let env = |event: DomainEvent, source: Option<&str>| EventEnvelope {
            event,
            metadata: nodespace_core::EventMetadata {
                source_client_id: source.map(str::to_string),
                playbook_context: None,
            },
        };
        let deleted = || DomainEvent::NodeDeleted {
            id: "n".into(),
            node_type: "text".into(),
        };
        assert!(is_pulled_node_delete(&env(
            deleted(),
            Some(nodespace_sync::echo::SYNC_SERVICE_CLIENT_ID)
        )));
        assert!(!is_pulled_node_delete(&env(deleted(), None)));
        assert!(!is_pulled_node_delete(&env(deleted(), Some("desktop-ui"))));
    }

    /// An archived document root is workspace content like any other: archiving is a
    /// synced state, not a reason to keep a node home. The sweep sends the root, its
    /// children and the edges, so no child reaches the cloud without its parent.
    #[tokio::test]
    async fn push_sweep_sends_an_archived_root_with_its_children() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let params = |parent: Option<String>, content: &str, lifecycle: Option<&str>| {
            nodespace_core::services::CreateNodeParams {
                id: None,
                node_type: "text".into(),
                content: content.into(),
                parent_id: parent,
                position: nodespace_core::services::InsertPositionOwned::End,
                properties: serde_json::json!({}),
                lifecycle_status: lifecycle.map(str::to_string),
            }
        };
        let root = ns
            .create_node_with_parent(params(None, "archived document", Some("archived")))
            .await
            .unwrap();
        let child = ns
            .create_node_with_parent(params(Some(root.clone()), "a line under it", None))
            .await
            .unwrap();
        assert_eq!(
            ns.get_node(&root).await.unwrap().unwrap().lifecycle_status,
            "archived"
        );

        let script: Arc<CloudScript> = Arc::new(|method, _path| match method {
            "POST" => (201, String::new()),
            "PATCH" => (200, r#"[{"version":1}]"#.to_string()),
            _ => (200, "[]".to_string()),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, _sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));

        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        assert!(
            requests.iter().any(|(m, path, body)| m == "POST"
                && path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                && body.contains(&root)),
            "the archived root is sent: {requests:?}"
        );
        assert!(
            requests.iter().any(|(m, path, body)| m == "POST"
                && path.starts_with("/rest/v1/rpc/insert_node_with_parent")
                && body.contains(&child)),
            "its child is sent with its parent link: {requests:?}"
        );
        assert!(
            requests.iter().any(|(m, path, body)| m == "POST"
                && path.starts_with("/rest/v1/relationships")
                && body.contains(&root)
                && body.contains(&child)),
            "the edge between them is sent: {requests:?}"
        );
        // The atomic insert does not carry the state, so it is set by an update.
        assert!(
            requests.iter().any(|(m, path, body)| m == "PATCH"
                && path.contains(&root)
                && body.contains("\"lifecycle_status\":\"archived\"")),
            "the root keeps its archived state in the cloud: {requests:?}"
        );
    }

    /// Core's default listing hides archived nodes; the scan every push decision starts
    /// from must not.
    #[tokio::test]
    async fn every_local_node_scan_includes_an_archived_node() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let root = ns
            .create_node_with_parent(nodespace_core::services::CreateNodeParams {
                id: None,
                node_type: "text".into(),
                content: "archived".into(),
                parent_id: None,
                position: nodespace_core::services::InsertPositionOwned::End,
                properties: serde_json::json!({}),
                lifecycle_status: Some("archived".into()),
            })
            .await
            .unwrap();
        let default_scan = ns.query_nodes(NodeFilter::default()).await.unwrap();
        assert!(
            default_scan.iter().all(|n| n.id != root),
            "core's default listing hides archived nodes (the trap this guards)"
        );
        let scan = ns
            .query_nodes(nodespace_sync::built_in_policy::every_local_node())
            .await
            .unwrap();
        assert!(scan.iter().any(|n| n.id == root));
    }

    fn create_params(
        parent: Option<String>,
        node_type: &str,
        content: &str,
    ) -> nodespace_core::services::CreateNodeParams {
        nodespace_core::services::CreateNodeParams {
            id: None,
            node_type: node_type.into(),
            content: content.into(),
            parent_id: parent,
            position: nodespace_core::services::InsertPositionOwned::End,
            properties: serde_json::json!({}),
            lifecycle_status: None,
        }
    }

    /// A note that was refused and is then pushed successfully (after an edit) leaves
    /// the poisoned map.
    #[tokio::test]
    async fn a_poisoned_note_that_then_lands_is_forgotten() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, id) = local_node_with_edits(dir.path(), &[]).await;
        let refuse = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let r = refuse.clone();
        let script: Arc<CloudScript> = Arc::new(move |method, path| match method {
            "POST"
                if (path.starts_with("/rest/v1/nodes")
                    || path.starts_with("/rest/v1/rpc/insert_node"))
                    && r.load(std::sync::atomic::Ordering::SeqCst) =>
            {
                (400, CHECK_REFUSAL.to_string())
            }
            "POST" => (201, String::new()),
            _ => (200, "[]".to_string()),
        });
        let (base, _seen) = spawn_scripted_cloud(script).await;
        let (ctx, _state) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let cancel = CancellationToken::new();
        ctx.push_unsynced_once("jwt", &cancel).await.unwrap();
        assert!(ctx.poisoned.lock().await.contains_key(&id));

        refuse.store(false, std::sync::atomic::Ordering::SeqCst);
        let current = ns.get_node(&id).await.unwrap().unwrap();
        ns.update_node(
            &id,
            current.version,
            nodespace_core::NodeUpdate {
                content: Some("fixed".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        ctx.push_unsynced_once("jwt", &cancel).await.unwrap();

        assert!(!ctx.poisoned.lock().await.contains_key(&id));
    }

    /// A parent the cloud permanently refused has no row there, so its children's
    /// edges could only fail on the foreign key: they are not attempted, a child waits
    /// (it goes only with its parent link, which the cloud refuses on the foreign key),
    /// and the sweep does not ask for a retry on their account.
    #[tokio::test]
    async fn push_sweep_skips_the_edges_of_a_parent_that_cannot_be_pushed() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let create =
            |parent: Option<String>, content: &str| nodespace_core::services::CreateNodeParams {
                id: None,
                node_type: "text".into(),
                content: content.into(),
                parent_id: parent,
                position: nodespace_core::services::InsertPositionOwned::End,
                properties: serde_json::json!({}),
                lifecycle_status: None,
            };
        let parent = ns
            .create_node_with_parent(create(None, "refused parent"))
            .await
            .unwrap();
        let child = ns
            .create_node_with_parent(create(Some(parent.clone()), "its child"))
            .await
            .unwrap();

        let script: Arc<CloudScript> = Arc::new(|method, path| match method {
            "POST"
                if path.starts_with("/rest/v1/relationships")
                    || path.starts_with("/rest/v1/rpc/insert_node_with_parent") =>
            {
                (409, FK_IN_NODE.to_string())
            }
            "POST" => (201, String::new()),
            _ => (200, "[]".to_string()),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, _sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let refused_at = ns.get_node(&parent).await.unwrap().unwrap().version as u64;
        ctx.poisoned.lock().await.insert(parent.clone(), refused_at);

        let retry = ctx
            .push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        assert!(
            requests.iter().any(|(_, path, body)| path
                .starts_with("/rest/v1/rpc/insert_node_with_parent")
                && body.contains(&child)),
            "the child is offered with its parent link: {requests:?}"
        );
        assert!(
            requests
                .iter()
                .all(|(_, path, body)| !(path.starts_with("/rest/v1/nodes")
                    && body.contains(&child))),
            "the child is never sent without its parent: {requests:?}"
        );
        assert!(
            requests.iter().all(
                |(_, path, body)| !(path.starts_with("/rest/v1/relationships")
                    && body.contains(&parent))
            ),
            "no edge from the refused parent is attempted: {requests:?}"
        );
        assert!(!retry, "nothing here is worth another attempt");
    }

    /// A foreign-key refusal of an edge (the parent row is not in the cloud) is an
    /// answer, not a fault: the sweep does not keep retrying on it.
    #[tokio::test]
    async fn push_sweep_does_not_retry_an_edge_the_cloud_refuses_on_its_foreign_key() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let parent = ns
            .create_node_with_parent(nodespace_core::services::CreateNodeParams {
                id: None,
                node_type: "text".into(),
                content: "parent".into(),
                parent_id: None,
                position: nodespace_core::services::InsertPositionOwned::End,
                properties: serde_json::json!({}),
                lifecycle_status: None,
            })
            .await
            .unwrap();
        ns.create_node_with_parent(nodespace_core::services::CreateNodeParams {
            id: None,
            node_type: "text".into(),
            content: "child".into(),
            parent_id: Some(parent.clone()),
            position: nodespace_core::services::InsertPositionOwned::End,
            properties: serde_json::json!({}),
            lifecycle_status: None,
        })
        .await
        .unwrap();

        let script: Arc<CloudScript> = Arc::new(|method, path| match method {
            "POST" if path.starts_with("/rest/v1/relationships") => (409, FK_IN_NODE.to_string()),
            "POST" => (201, String::new()),
            _ => (200, "[]".to_string()),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, _sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));

        let retry = ctx
            .push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert!(
            seen.lock()
                .unwrap()
                .iter()
                .any(|(_, path, _)| path.starts_with("/rest/v1/relationships")),
            "the edge was attempted and refused"
        );
        assert!(!retry, "a foreign-key refusal is not retried by the sweep");
    }

    /// A lock timeout on the edge insert (PostgreSQL 55P03, answered as HTTP 500) is
    /// retried: the next pass sends the edge again, and the log says it landed after
    /// the retry.
    #[tokio::test]
    async fn push_sweep_retries_an_edge_that_hit_a_lock_timeout_and_logs_when_it_lands() {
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
        let _guard = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_writer(logs.clone())
                .with_ansi(false)
                .with_max_level(tracing::Level::INFO)
                .finish(),
        );

        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let create =
            |parent: Option<String>, content: &str| nodespace_core::services::CreateNodeParams {
                id: None,
                node_type: "text".into(),
                content: content.into(),
                parent_id: parent,
                position: nodespace_core::services::InsertPositionOwned::End,
                properties: serde_json::json!({}),
                lifecycle_status: None,
            };
        let parent = ns
            .create_node_with_parent(create(None, "parent"))
            .await
            .unwrap();
        ns.create_node_with_parent(create(Some(parent.clone()), "child"))
            .await
            .unwrap();

        let edge_posts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = edge_posts.clone();
        let script: Arc<CloudScript> = Arc::new(move |method, path| match method {
            "POST" if path.starts_with("/rest/v1/relationships") => {
                if counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                    (
                        500,
                        r#"{"code":"55P03","message":"canceling statement due to lock timeout"}"#
                            .to_string(),
                    )
                } else {
                    (201, String::new())
                }
            }
            "POST" => (201, String::new()),
            _ => (200, "[]".to_string()),
        });
        let (base, _seen) = spawn_scripted_cloud(script).await;
        let (ctx, _sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let cancel = CancellationToken::new();

        let retry = ctx.push_unsynced_once("jwt", &cancel).await.unwrap();
        assert!(retry, "a lock timeout asks for another pass");
        let after_first = edge_posts.load(std::sync::atomic::Ordering::SeqCst);
        assert_eq!(after_first, 1, "the edge was sent once and refused");

        ctx.push_unsynced_once("jwt", &cancel).await.unwrap();
        assert!(
            edge_posts.load(std::sync::atomic::Ordering::SeqCst) > after_first,
            "the retry pass sends the edge again"
        );
        let text = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        assert!(
            text.contains("landed after retry") && text.contains(&parent),
            "the log says the edge landed after retry: {text}"
        );
    }

    #[derive(Clone, Default)]
    struct CapturedLogs(Arc<std::sync::Mutex<Vec<u8>>>);
    impl std::io::Write for CapturedLogs {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for CapturedLogs {
        type Writer = CapturedLogs;
        fn make_writer(&'a self) -> CapturedLogs {
            self.clone()
        }
    }
    impl CapturedLogs {
        fn text(&self) -> String {
            String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
        }
    }
    /// Capture this thread's log lines (info and above) until the guard drops.
    fn capture_logs() -> (CapturedLogs, tracing::subscriber::DefaultGuard) {
        crate::test_log::keep_every_callsite_enabled();
        let logs = CapturedLogs::default();
        let guard = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_writer(logs.clone())
                .with_ansi(false)
                .with_max_level(tracing::Level::INFO)
                .finish(),
        );
        (logs, guard)
    }

    /// A retry entry whose parent has no edges to send answers with an empty batch: the
    /// entry is cleared, and no "landed after retry" line is written for nothing sent.
    #[tokio::test]
    async fn an_empty_edge_batch_clears_the_retry_entry_without_a_landed_line() {
        super::super::tests::libsql_first();
        let (logs, _guard) = capture_logs();
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let parent = ns
            .create_node_with_parent(nodespace_core::services::CreateNodeParams {
                id: None,
                node_type: "text".into(),
                content: "childless".into(),
                parent_id: None,
                position: nodespace_core::services::InsertPositionOwned::End,
                properties: serde_json::json!({}),
                lifecycle_status: None,
            })
            .await
            .unwrap();
        let script: Arc<CloudScript> = Arc::new(|method, _| match method {
            "POST" => (201, String::new()),
            _ => (200, "[]".to_string()),
        });
        let (base, _seen) = spawn_scripted_cloud(script).await;
        let (ctx, _sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        ctx.edge_retry.lock().await.insert(parent.clone(), 1);

        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert!(
            ctx.edge_retry.lock().await.is_empty(),
            "the entry is cleared"
        );
        assert!(
            !logs.text().contains("landed after retry"),
            "nothing was sent, so nothing landed: {}",
            logs.text()
        );
    }

    /// An edge whose push keeps failing leaves the retry set after the bounded number of
    /// attempts, with one warning; a later edit to it queues it again.
    #[tokio::test]
    async fn an_edge_that_keeps_failing_is_dropped_after_the_bound_and_a_fresh_edit_requeues_it() {
        super::super::tests::libsql_first();
        let (logs, _guard) = capture_logs();
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let create =
            |parent: Option<String>, content: &str| nodespace_core::services::CreateNodeParams {
                id: None,
                node_type: "text".into(),
                content: content.into(),
                parent_id: parent,
                position: nodespace_core::services::InsertPositionOwned::End,
                properties: serde_json::json!({}),
                lifecycle_status: None,
            };
        let parent = ns
            .create_node_with_parent(create(None, "parent"))
            .await
            .unwrap();
        ns.create_node_with_parent(create(Some(parent.clone()), "child"))
            .await
            .unwrap();
        let edge_posts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = edge_posts.clone();
        let script: Arc<CloudScript> = Arc::new(move |method, path| match method {
            "POST" if path.starts_with("/rest/v1/relationships") => {
                counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                (
                    500,
                    r#"{"code":"55P03","message":"canceling statement due to lock timeout"}"#
                        .to_string(),
                )
            }
            "POST" => (201, String::new()),
            _ => (200, "[]".to_string()),
        });
        let (base, _seen) = spawn_scripted_cloud(script).await;
        let (ctx, _sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let cancel = CancellationToken::new();

        for pass in 1..EDGE_RETRY_MAX_ATTEMPTS {
            let retry = ctx.push_unsynced_once("jwt", &cancel).await.unwrap();
            assert!(retry, "pass {pass} still asks for another");
            assert!(ctx.edge_retry.lock().await.contains_key(&parent));
        }
        ctx.push_unsynced_once("jwt", &cancel).await.unwrap();
        assert!(
            ctx.edge_retry.lock().await.is_empty(),
            "the entry is dropped at the bound"
        );
        let sent = edge_posts.load(std::sync::atomic::Ordering::SeqCst);
        assert_eq!(sent, EDGE_RETRY_MAX_ATTEMPTS as usize);
        let dropped = logs.text().matches("no longer retried").count();
        assert_eq!(dropped, 1, "logged once: {}", logs.text());
        assert!(logs.text().contains(&parent), "names the parent");

        // Nothing queues it by itself ...
        ctx.push_unsynced_once("jwt", &cancel).await.unwrap();
        assert_eq!(edge_posts.load(std::sync::atomic::Ordering::SeqCst), sent);
        // ... a fresh edit to its edges does.
        ns.create_node_with_parent(create(Some(parent.clone()), "another child"))
            .await
            .unwrap();
        ctx.push_unsynced_once("jwt", &cancel).await.unwrap();
        assert!(edge_posts.load(std::sync::atomic::Ordering::SeqCst) > sent);
        assert_eq!(ctx.edge_retry.lock().await.get(&parent), Some(&1));
    }

    /// Refusals for an expired sign-in say nothing about the edge: they do not use up its
    /// attempts, so it is still queued once the sign-in is back.
    #[tokio::test]
    async fn expired_sign_in_refusals_do_not_use_up_an_edges_attempts() {
        super::super::tests::libsql_first();
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let create =
            |parent: Option<String>, content: &str| nodespace_core::services::CreateNodeParams {
                id: None,
                node_type: "text".into(),
                content: content.into(),
                parent_id: parent,
                position: nodespace_core::services::InsertPositionOwned::End,
                properties: serde_json::json!({}),
                lifecycle_status: None,
            };
        let parent = ns
            .create_node_with_parent(create(None, "parent"))
            .await
            .unwrap();
        ns.create_node_with_parent(create(Some(parent.clone()), "child"))
            .await
            .unwrap();
        let script: Arc<CloudScript> = Arc::new(|method, path| match method {
            "POST" if path.starts_with("/rest/v1/relationships") => (
                401,
                r#"{"code":"PGRST303","message":"JWT expired"}"#.to_string(),
            ),
            "POST" => (201, String::new()),
            _ => (200, "[]".to_string()),
        });
        let (base, _seen) = spawn_scripted_cloud(script).await;
        let (ctx, _sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let cancel = CancellationToken::new();
        for _ in 0..(EDGE_RETRY_MAX_ATTEMPTS + 2) {
            ctx.push_unsynced_once("jwt", &cancel).await.unwrap();
        }
        assert_eq!(
            ctx.edge_retry.lock().await.get(&parent),
            Some(&0),
            "kept, with no attempt counted"
        );
    }

    #[test]
    fn the_retry_count_drops_the_entry_at_the_bound_only() {
        let mut retrying = HashMap::new();
        for _ in 1..EDGE_RETRY_MAX_ATTEMPTS {
            assert!(note_edge_retry_failure(&mut retrying, "p"));
        }
        assert_eq!(retrying.get("p"), Some(&(EDGE_RETRY_MAX_ATTEMPTS - 1)));
        assert!(!note_edge_retry_failure(&mut retrying, "p"));
        assert!(retrying.is_empty());
        assert!(note_edge_retry_failure(&mut retrying, "p"), "starts over");
    }

    /// Cloud body for a `23503` on the edge's parent endpoint.
    const FK_IN_NODE: &str = r#"{"code":"23503","details":"Key (in_node)=(x) is not present in table \"nodes\".","message":"insert or update on table \"relationships\" violates foreign key constraint \"relationships_in_node_fkey\""}"#;

    /// Cloud body for a `23505` duplicate-PK on the atomic node insert.
    const DUPLICATE_PK: &str = r#"{"code":"23505","message":"duplicate key value violates unique constraint \"nodes_pkey\""}"#;

    /// Picks the `(status, body)` for a request, given its method and full path
    /// (query string included, so a probe GET and an OCC PATCH are separable).
    type CloudScript = dyn Fn(&str, &str) -> (u16, String) + Send + Sync;

    /// One request the stand-in served: method, full path, and request body. The
    /// body matters — a canned response can echo any version back, so asserting on
    /// it would not prove what the sweep actually WROTE into the row.
    type SeenRequest = (String, String, String);

    /// Scripted PostgREST stand-in for the sweep tests. Records every request it
    /// served, so a test can assert which writes the sweep actually issued — not
    /// merely what it reported. One request per connection (`Connection: close`),
    /// so no keep-alive parsing is needed.
    async fn spawn_scripted_cloud(
        script: Arc<CloudScript>,
    ) -> (String, Arc<std::sync::Mutex<Vec<SeenRequest>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen: Arc<std::sync::Mutex<Vec<SeenRequest>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen_srv = seen.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let script = script.clone();
                let seen = seen_srv.clone();
                tokio::spawn(async move {
                    // Read the head, then drain the declared body so the client
                    // never sees a reset mid-request.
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
                    let mut request_line = head.lines().next().unwrap_or("").split_whitespace();
                    let method = request_line.next().unwrap_or("").to_string();
                    let path = request_line.next().unwrap_or("").to_string();
                    let body = String::from_utf8_lossy(&buf[head_end..]).to_string();
                    seen.lock()
                        .expect("seen lock")
                        .push((method.clone(), path.clone(), body));
                    let (status, body) = script(&method, &path);
                    // A read by key pages as PostgREST does: the rows the script serves are
                    // the whole answer, in `id` order, and a page after `id=gt.<id>` holds
                    // those past it.
                    let after = reqwest::Url::parse(&format!("http://cloud{path}"))
                        .ok()
                        .and_then(|u| {
                            u.query_pairs()
                                .find(|(k, _)| k == "id")
                                .and_then(|(_, v)| v.strip_prefix("gt.").map(str::to_string))
                        });
                    let by_key = method == "GET" && path.contains("order=id.asc");
                    let body = match serde_json::from_str::<Vec<serde_json::Value>>(&body) {
                        Ok(mut rows) if by_key => {
                            rows.sort_by(|a, b| a["id"].as_str().cmp(&b["id"].as_str()));
                            rows.retain(|r| {
                                after.as_deref().is_none_or(|after| {
                                    r["id"].as_str().is_some_and(|id| id > after)
                                })
                            });
                            serde_json::Value::Array(rows).to_string()
                        }
                        _ => body,
                    };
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

    /// A sweep context wired to `base_url`, with an empty sync state the caller can
    /// seed. Returns the context alongside the shared state handle so a test can
    /// both prime `mark_synced` and read back what the sweep recorded.
    fn scripted_sweep_ctx(
        base_url: &str,
        ns: Arc<NodeService>,
        state_path: std::path::PathBuf,
    ) -> (PushSweepContext, Arc<Mutex<SyncStateManager>>) {
        let sync_state = Arc::new(Mutex::new(SyncStateManager::load(state_path).unwrap()));
        // One guard shared by the writer and the context, as in production — the
        // self-echo check only sees the writer's records if they are the same cache.
        let echo = Arc::new(EchoGuard::new());
        let ctx = PushSweepContext {
            writer: PostgrestWriter::new(
                PostgrestConfig::new(base_url, "anon", "tenant_test").with_typed_wire(
                    nodespace_sync::typed_wire::TypedWire::with_level(
                        nodespace_sync::typed_wire::REQUIRED_LEVEL,
                    ),
                ),
                echo.clone(),
            )
            .with_known_edges(sync_state.clone()),
            node_service: ns,
            sync_state: sync_state.clone(),
            cloud_time: Arc::new(CloudTimeCache::new()),
            echo,
            collection: "c0000000-0000-0000-0000-000000000001".to_string(),
            catch_up: Arc::new(Notify::new()),
            poisoned: Arc::new(Mutex::new(HashMap::new())),
            swept_memberships: Default::default(),
            swept_mentions: Default::default(),
            edge_retry: Default::default(),
            settled_at_local_version: Default::default(),
            conflicts: None,
            chat_gate: ChatGate::by_type_only(),
            reconcile_backoff: Default::default(),
            refused_links_checked: Default::default(),
        };
        (ctx, sync_state)
    }

    /// What a member's bind records for the seeded roots its database was created with
    /// (ADR-106): they count as already synced, so a sweep only sends what the test made.
    async fn mark_seeded_roots_synced(ns: &Arc<NodeService>, state: &Arc<Mutex<SyncStateManager>>) {
        let all = ns
            .query_nodes(nodespace_sync::built_in_policy::every_local_node())
            .await
            .unwrap();
        let mut st = state.lock().await;
        for n in all
            .iter()
            .filter(|n| nodespace_sync::built_in_policy::is_seed_root(n))
        {
            let v = n.version.max(0) as u64;
            st.mark_synced(&n.id, v);
            st.confirm_local(&n.id, v);
        }
    }

    /// Record every node the listing holds as synced at its local version: the cloud
    /// holds the database as it is, so a sweep has nothing of it to send.
    async fn mark_every_listed_node_synced(
        ns: &Arc<NodeService>,
        state: &Arc<Mutex<SyncStateManager>>,
    ) {
        let all = ns
            .query_nodes(nodespace_sync::built_in_policy::every_local_node())
            .await
            .unwrap();
        let mut st = state.lock().await;
        for n in &all {
            let v = n.version.max(0) as u64;
            st.mark_synced(&n.id, v);
            st.confirm_local(&n.id, v);
        }
    }

    /// A local NodeService with sync opted in, plus one text node carrying
    /// `edits` successive content revisions (so its local version advances past 1).
    /// The `SqliteStore` is kept alive by the caller's `TempDir`.
    async fn local_node_with_edits(
        dir: &std::path::Path,
        edits: &[&str],
    ) -> (Arc<NodeService>, String) {
        use nodespace_core::{Node, NodeUpdate, SqliteStore};

        let mut store = Arc::new(
            SqliteStore::new(dir.join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        let id = ns
            .create_node(Node::new(
                "text".into(),
                "created before the outage".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        for content in edits {
            let current = ns.get_node(&id).await.unwrap().unwrap();
            ns.update_node(
                &id,
                current.version,
                NodeUpdate {
                    content: Some((*content).to_string()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        }
        (ns, id)
    }

    /// Reconnect after an outage, on a node this device HAD synced and then edited
    /// offline while a peer advanced the cloud row. The atomic insert comes back
    /// `23505`, which used to be reported as a successful push: the sweep marked the
    /// node synced at its LOCAL version, hiding it from every later sweep while the
    /// cloud kept the peer's content and the pull replay overwrote the offline edits.
    ///
    /// The sweep must instead probe the live row and rebase the offline edit onto the
    /// version the cloud actually holds — an OCC `PATCH … version=eq.<cloud>` — and
    /// record the push. The sweep mark is the lower of the two counters (here the local
    /// one, the cloud having gone past it), as a pull records it: the content the cloud
    /// now holds is recorded as the base, so the next edit here is offered again and
    /// pushed, where a mark at the cloud's version would hide every edit until the local
    /// counter caught up.
    #[tokio::test]
    async fn push_sweep_rebases_an_offline_edit_onto_an_already_present_cloud_row() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, id) =
            local_node_with_edits(dir.path(), &["offline edit one", "offline edit two"]).await;
        let local = ns.get_node(&id).await.unwrap().unwrap();
        assert_eq!(
            local.version, 3,
            "two offline edits past the synced version"
        );

        // The cloud row: a peer advanced it to v7, last written long before the
        // offline edits — so true LWW keeps the local text.
        let script: Arc<CloudScript> = Arc::new(|method, path| {
            match method {
            "POST" if path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                || path == "/rest/v1/nodes"
                || path.starts_with("/rest/v1/rpc/insert_node_with_parent") => {
                (409, DUPLICATE_PK.to_string())
            }
            "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
            "GET" => (
                200,
                r#"[{"version":7,"modified_at":"2020-01-01T00:00:00Z","is_deleted":false,"relationships":[]}]"#
                    .to_string(),
            ),
            "PATCH" => (200, r#"[{"version":8}]"#.to_string()),
            _ => (500, format!("unexpected {method} {path}")),
        }
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        // This device had synced the node at cloud v1 before going offline.
        {
            let mut st = sync_state.lock().await;
            st.mark_synced(&id, 1);
            st.save().unwrap();
        }

        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        let rebase = requests
            .iter()
            .find(|(method, path, _)| method == "PATCH" && path.contains(&format!("id=eq.{id}")))
            .expect("the offline edit is written to the already-present cloud row");
        assert!(
            rebase.1.contains("version=eq.7"),
            "the OCC base is the version the cloud actually holds, not the local one: {}",
            rebase.1
        );
        // The payload, not the canned reply. `classify_mutation` reads the version
        // back out of the response body, so asserting only on the recorded sync
        // version would pass even if the sweep wrote the local counter into the
        // cloud's version column.
        assert!(
            rebase.2.contains("\"version\":8"),
            "the row is written at cloud+1, so the two counters are not conflated: {}",
            rebase.2
        );
        assert!(
            rebase.2.contains("offline edit two"),
            "the content written is the local edit, not the row the insert failed on: {}",
            rebase.2
        );
        assert_eq!(
            sync_state
                .lock()
                .await
                .get_node_state(&id)
                .map(|s| (s.last_synced_cloud_version, s.synced_cloud_version)),
            Some((3, 8)),
            "the mark is the lower counter; the base is the row the rebase produced"
        );
        // The pushed edit is not offered again; the next local edit is.
        let st = sync_state.lock().await;
        assert!(st
            .find_unsynced_nodes(&HashMap::from([(id.clone(), 3)]))
            .is_empty());
        assert_eq!(
            st.find_unsynced_nodes(&HashMap::from([(id.clone(), 4)])),
            vec![id.clone()],
            "an edit made after the push is offered to the next sweep"
        );
    }

    /// A local note whose cloud row is a tombstone (the late edit that re-created it came
    /// after the guard window, or after a restart) is not pushed and is not delivered the
    /// tombstone again by the pull. The sweep holds its removal and asks for a catch-up,
    /// which retires it as a pulled tombstone is retired: the unsynced text is journaled
    /// with cause `delete_wins` and the note goes.
    #[tokio::test]
    async fn push_sweep_retires_a_local_note_whose_cloud_row_is_a_tombstone() {
        use nodespace_sync::conflict_journal::{ConflictCause, ConflictJournal};
        use nodespace_sync::pull::supabase::{RemoteApply, SupabaseNode};

        let dir = tempfile::tempdir().unwrap();
        let (ns, id) = local_node_with_edits(dir.path(), &["unsynced text after the delete"]).await;
        // Only this note's cloud row is a tombstone; the seeded person is not on the cloud.
        let tombstoned = id.clone();
        let script: Arc<CloudScript> = Arc::new(move |method, path| {
            match method {
            "POST" if path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                || path == "/rest/v1/nodes"
                || path.starts_with("/rest/v1/rpc/insert_node_with_parent") =>
            {
                (409, DUPLICATE_PK.to_string())
            }
            "GET" if path.contains(&tombstoned) => (
                200,
                r#"[{"version":4,"modified_at":"2020-01-01T00:00:00Z","is_deleted":true,"relationships":[]}]"#
                    .to_string(),
            ),
            "GET" => (200, "[]".to_string()),
            _ => (500, format!("unexpected {method} {path}")),
        }
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));

        assert!(
            !catch_up_owed(&*sync_state.lock().await),
            "nothing is owed before the sweep"
        );
        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert!(
            seen.lock().unwrap().iter().all(|(m, _, _)| m != "PATCH"),
            "a tombstoned cloud row is never written over"
        );
        assert_eq!(
            sync_state.lock().await.held_tombstones(),
            std::slice::from_ref(&id),
            "the removal is held, durably, for the catch-up"
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(200), ctx.catch_up.notified())
                .await
                .is_ok(),
            "and a catch-up is asked for"
        );
        // The gap catch-up task wakes on that signal and runs a cycle only when
        // `catch_up_owed`: a held tombstone alone must make it true, or the cycle that
        // retries the removal never runs in a live session.
        assert!(
            catch_up_owed(&*sync_state.lock().await),
            "a held tombstone alone makes the catch-up task run a cycle"
        );

        // The catch-up fetches the tombstone and applies it as a pulled one.
        let tombstone = RemoteApply::NodeUpsert {
            node: Box::new(SupabaseNode {
                id: id.clone(),
                node_type: "text".into(),
                content: "created before the outage".into(),
                properties: serde_json::json!({}),
                title: None,
                lifecycle_status: "active".into(),
                version: 4,
                created_at: ts("2020-01-01T00:00:00Z"),
                modified_at: ts("2020-01-01T00:00:00Z"),
                sync_seq: 9,
                is_deleted: true,
                created_by_person: None,
                modified_by_person: None,
            }),
        };
        let live = LiveEdges::new(
            Arc::new(Mutex::new(Default::default())),
            Arc::new(Mutex::new(EdgeCache::default())),
        );
        let journal = Arc::new(ConflictJournal::at(
            dir.path().join("journal.jsonl"),
            ConflictJournal::DEFAULT_MAX_BYTES,
            nodespace_sync::conflict_journal::notice_channel(),
        ));
        let done = super::super::apply::with_task_journal(
            journal.clone(),
            super::super::reconnect::retry_held_tombstones(
                &ns,
                &sync_state,
                &live,
                |ids| async move {
                    assert_eq!(ids.len(), 1);
                    Ok(vec![tombstone])
                },
            ),
        )
        .await;

        assert!(done, "nothing is left held");
        assert!(
            ns.get_node(&id).await.unwrap().is_none(),
            "the local copy is retired"
        );
        assert!(sync_state.lock().await.held_tombstones().is_empty());
        assert!(
            !catch_up_owed(&*sync_state.lock().await),
            "and nothing is owed once it is retired"
        );
        let rows = journal.read_all();
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].cause, ConflictCause::DeleteWins);
        assert_eq!(rows[0].node_id, id);
        assert_eq!(
            rows[0].losing_content.as_deref(),
            Some("unsynced text after the delete")
        );
    }

    async fn journal_wipe(
        ns: &Arc<NodeService>,
        sync_state: &Arc<Mutex<SyncStateManager>>,
        dir: &std::path::Path,
    ) -> Vec<nodespace_sync::conflict_journal::UnsyncedNoteAtRemoval> {
        let journal = Arc::new(nodespace_sync::conflict_journal::ConflictJournal::at(
            dir.join("journal.jsonl"),
            nodespace_sync::conflict_journal::ConflictJournal::DEFAULT_MAX_BYTES,
            nodespace_sync::conflict_journal::notice_channel(),
        ));
        super::super::status::wipe_workspace_data(ns, sync_state, &journal)
            .await
            .unwrap();
        journal.read_unsynced_notes()
    }

    /// REVIEW REPRO (A): offline edits pushed by the connect-heal sweep. The sweep
    /// writes the cloud row at cloud+1 and records THAT (cloud-space) number, so
    /// `confirmed_local_version` (max with it) sits far below the local row, which
    /// holds exactly the text the cloud just accepted. A removal now journals it.
    #[tokio::test]
    async fn journal_sweep_pushed_offline_edits_are_not_journaled_at_removal() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, id) = local_node_with_edits(
            dir.path(),
            &["e1", "e2", "e3", "e4", "offline text the cloud now holds"],
        )
        .await;
        assert_eq!(ns.get_node(&id).await.unwrap().unwrap().version, 6);
        // Cloud row still at the base this device last synced (v1): a plain fast-forward.
        let script: Arc<CloudScript> = Arc::new(|method, path| {
            match method {
            "POST"
                if path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                    || path == "/rest/v1/nodes"
                    || path.starts_with("/rest/v1/rpc/insert_node_with_parent") =>
            {
                (409, DUPLICATE_PK.to_string())
            }
            "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
            "GET" => (
                200,
                r#"[{"version":1,"modified_at":"2020-01-01T00:00:00Z","is_deleted":false,"relationships":[]}]"#
                    .to_string(),
            ),
            "PATCH" => (200, r#"[{"version":2}]"#.to_string()),
            _ => (500, format!("unexpected {method} {path}")),
        }
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        {
            let mut st = sync_state.lock().await;
            st.mark_synced(&id, 1);
            st.save().unwrap();
        }
        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();
        let patched =
            seen.lock().unwrap().iter().any(|(m, _, body)| {
                m == "PATCH" && body.contains("offline text the cloud now holds")
            });
        assert!(patched, "the sweep pushed the offline text to the cloud");
        let st = sync_state
            .lock()
            .await
            .get_node_state(&id)
            .cloned()
            .unwrap();
        eprintln!(
            "after sweep: last_synced={} confirmed={} local=6",
            st.last_synced_cloud_version, st.confirmed_local_version
        );

        let saved = journal_wipe(&ns, &sync_state, dir.path()).await;
        assert!(
            saved.is_empty(),
            "the text the cloud holds was journaled: {saved:?}"
        );
    }

    /// An offline edit the sweep pushes to a note the cloud already held is kept on this
    /// device as the latest pushed text (#793), so a delete by a device that never saw it
    /// cannot take it silently.
    #[tokio::test]
    async fn the_sweep_keeps_the_text_of_an_edit_it_pushed() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, id) = local_node_with_edits(
            dir.path(),
            &["e1", "e2", "e3", "e4", "offline text the cloud now holds"],
        )
        .await;
        let script: Arc<CloudScript> = Arc::new(|method, path| {
            match method {
            "POST"
                if path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                    || path == "/rest/v1/nodes"
                    || path.starts_with("/rest/v1/rpc/insert_node_with_parent") =>
            {
                (409, DUPLICATE_PK.to_string())
            }
            "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
            "GET" => (
                200,
                r#"[{"version":1,"modified_at":"2020-01-01T00:00:00Z","is_deleted":false,"relationships":[]}]"#
                    .to_string(),
            ),
            "PATCH" => (200, r#"[{"version":2}]"#.to_string()),
            _ => (500, format!("unexpected {method} {path}")),
        }
        });
        let (base, _seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        {
            let mut st = sync_state.lock().await;
            st.mark_synced(&id, 1);
            st.save().unwrap();
        }
        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();
        let st = sync_state.lock().await;
        let kept = st.pushed_edits_of(std::slice::from_ref(&id));
        assert_eq!(
            kept.get(&id).map(|e| (e.content.as_str(), e.cloud_version)),
            Some(("offline text the cloud now holds", 2))
        );
    }

    /// REVIEW REPRO (B): a rebase onto a cloud row a peer advanced records cloud+1 as
    /// the confirmed version although the local row is BELOW it. Every later local
    /// edit up to that number then looks cloud-held and is wiped without a record.
    #[tokio::test]
    async fn journal_edits_after_a_rebase_onto_a_higher_cloud_version_are_journaled() {
        use nodespace_core::NodeUpdate;
        let dir = tempfile::tempdir().unwrap();
        let (ns, id) =
            local_node_with_edits(dir.path(), &["offline edit one", "offline edit two"]).await;
        let script: Arc<CloudScript> = Arc::new(|method, path| {
            match method {
            "POST"
                if path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                    || path == "/rest/v1/nodes"
                    || path.starts_with("/rest/v1/rpc/insert_node_with_parent") =>
            {
                (409, DUPLICATE_PK.to_string())
            }
            "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
            "GET" => (
                200,
                r#"[{"version":7,"modified_at":"2020-01-01T00:00:00Z","is_deleted":false,"relationships":[]}]"#
                    .to_string(),
            ),
            "PATCH" => (200, r#"[{"version":8}]"#.to_string()),
            _ => (500, format!("unexpected {method} {path}")),
        }
        });
        let (base, _seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        {
            let mut st = sync_state.lock().await;
            st.mark_synced(&id, 1);
            st.save().unwrap();
        }
        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();
        // The person then types offline (or after the cloud stopped taking writes).
        let v = ns.get_node(&id).await.unwrap().unwrap().version; // 3
        ns.update_node(
            &id,
            v,
            NodeUpdate {
                content: Some("typed after the rebase, never pushed".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let st = sync_state
            .lock()
            .await
            .get_node_state(&id)
            .cloned()
            .unwrap();
        eprintln!(
            "after rebase: last_synced={} confirmed={} local={}",
            st.last_synced_cloud_version,
            st.confirmed_local_version,
            v + 1
        );

        let saved = journal_wipe(&ns, &sync_state, dir.path()).await;
        assert!(
            saved
                .iter()
                .any(|n| n.content == "typed after the rebase, never pushed"),
            "the unsynced edit escaped the journal: {saved:?}"
        );
    }

    /// The cloud's `nodes` probe answer for a row holding exactly `node` at cloud
    /// version `version`.
    fn probe_body_of(node: &nodespace_core::Node, version: u64) -> String {
        let row = nodespace_sync::migration::push::node_row(node);
        serde_json::json!([{
            "version": version,
            "modified_at": "2020-01-01T00:00:00Z",
            "is_deleted": false,
            "content": row["content"],
            "properties": row["properties"],
            "node_type": row["node_type"],
            "lifecycle_status": row["lifecycle_status"],
            "relationships": [],
        }])
        .to_string()
    }

    /// A cloud that already holds every node the device has, with the same text.
    fn identical_cloud(node: nodespace_core::Node, cloud_version: u64) -> Arc<CloudScript> {
        let probe = probe_body_of(&node, cloud_version);
        Arc::new(move |method, path| match method {
            "POST"
                if path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                    || path == "/rest/v1/nodes"
                    || path.starts_with("/rest/v1/rpc/insert_node_with_parent") =>
            {
                (409, DUPLICATE_PK.to_string())
            }
            "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
            "GET" if path.starts_with("/rest/v1/nodes") => (200, probe.clone()),
            "GET" => (200, "[]".to_string()),
            _ => (500, format!("unexpected {method} {path}")),
        })
    }

    /// #734: a row this device only ever pulled sits a step above the version it was
    /// recorded synced at (a landed pull leaves the local counter ahead of the
    /// cloud's), so a restart reads it as unsynced. The cloud already holds exactly its
    /// text: the sweep must not write it again (a write bumps the cloud row's sequence
    /// number and every peer applies it), must record that the two match, and a second
    /// start must not even look at it.
    #[tokio::test]
    async fn push_sweep_writes_nothing_when_the_cloud_already_holds_the_content() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, id) = local_node_with_edits(dir.path(), &["pulled text"]).await;
        let node = ns.get_node(&id).await.unwrap().unwrap();
        assert_eq!(
            node.version, 2,
            "the local counter is one above the cloud's"
        );
        let (base, seen) = spawn_scripted_cloud(identical_cloud(node, 1)).await;
        let state_path = dir.path().join("state.json");
        let (ctx, sync_state) = scripted_sweep_ctx(&base, ns.clone(), state_path.clone());
        {
            let mut st = sync_state.lock().await;
            st.mark_synced_landed(&id, 1, 1);
            st.save().unwrap();
        }
        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        assert!(
            !requests
                .iter()
                .any(|(m, p, _)| (m == "PATCH" || m == "PUT") && p.starts_with("/rest/v1/nodes")),
            "the cloud already holds this text, so no row is written: {requests:?}"
        );
        assert!(
            !requests.iter().any(|(m, p, body)| m == "POST"
                && (p.contains("insert_node") || p == "/rest/v1/nodes")
                && body.contains(&id)),
            "a synced row the cloud already holds is not even re-inserted (the failed insert is \
             followed by a membership request per node): {requests:?}"
        );
        assert!(
            requests.iter().any(|(m, p, _)| m == "GET"
                && p.contains("select=content%2Cproperties%2Cnode_type%2Clifecycle_status")),
            "the probe asks for the content columns: {requests:?}"
        );
        let st = sync_state
            .lock()
            .await
            .get_node_state(&id)
            .cloned()
            .unwrap();
        assert_eq!(
            st.confirmed_local_version, 2,
            "the match is recorded at the current local version"
        );
        assert_eq!(
            st.last_synced_cloud_version, 1,
            "the mark stays in the lower counter, so a later edit reads as unsynced"
        );
        assert_eq!(
            st.converged_local_version, 2,
            "the match is recorded for the next start"
        );

        // A restart: a fresh context over the persisted state does no network work for it.
        let before = seen.lock().unwrap().len();
        let (ctx2, _state2) = scripted_sweep_ctx(&base, ns.clone(), state_path);
        ctx2.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();
        let after = seen.lock().unwrap().clone();
        assert!(
            !after[before..].iter().any(|(_, p, _)| p.contains(&id)),
            "a restart does not look at a row that has not changed: {:?}",
            &after[before..]
        );

        // A real edit after that is still found and pushed.
        let current = ns.get_node(&id).await.unwrap().unwrap();
        ns.update_node(
            &id,
            current.version,
            nodespace_core::NodeUpdate {
                content: Some("edited after the restart".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let (ctx3, _s3) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let before = seen.lock().unwrap().len();
        ctx3.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();
        assert!(
            seen.lock().unwrap()[before..]
                .iter()
                .any(|(_, p, _)| p.contains(&id)),
            "an edit made after the match is still swept"
        );
    }

    // ── The Sync subtypes in the push sweep ───────────────────────────────────

    /// A database with the Sync subtypes registered, sync opted in and bound to a
    /// workspace, with `SqliteStore` kept alive by the caller's `TempDir`.
    async fn typed_local(dir: &std::path::Path) -> Arc<NodeService> {
        use nodespace_core::SqliteStore;
        let mut store = Arc::new(SqliteStore::new(dir.join("db")).await.unwrap());
        let ns = Arc::new(
            NodeService::new_with_extensions(
                &mut store,
                crate::sync_settings::daemon_extensions().data(),
            )
            .await
            .unwrap(),
        );
        crate::sync_settings::set_bound_tenant(&ns, "tenant_test", "")
            .await
            .unwrap();
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        ns
    }

    /// A cloud row that holds the same content as the local `collection` (the owner under
    /// `owner_person_id`) is not written again by the sweep.
    #[tokio::test]
    async fn a_cloud_row_with_the_same_content_is_not_rewritten() {
        for level in [nodespace_sync::typed_wire::REQUIRED_LEVEL] {
            let dir = tempfile::tempdir().unwrap();
            let ns = typed_local(dir.path()).await;
            let id = ns
                .maintaining_system_fields(
                    ns.create_node(nodespace_core::Node::new(
                        "collection".into(),
                        "Team".into(),
                        nodespace_sync::node_kinds::with_owner_person_id(
                            &serde_json::json!({}),
                            "p-1",
                        )
                        .unwrap(),
                    )),
                )
                .await
                .unwrap();
            // This device pushed it at its creation version; a write of the same text
            // since (a version bump and no change of content) makes it a candidate again.
            let created = ns.get_node(&id).await.unwrap().unwrap();
            ns.update_node(
                &id,
                created.version,
                nodespace_core::NodeUpdate::new().with_content("Team".into()),
            )
            .await
            .unwrap();
            let node = ns.get_node(&id).await.unwrap().unwrap();
            assert!(node.version > created.version);
            let cloud_probe = probe_body_of(&node, 1);
            let probe: serde_json::Value = serde_json::from_str(&cloud_probe).unwrap();
            assert_eq!(
                probe[0]["properties"]["collection"]["owner_person_id"], "p-1",
                "the row holds the owner under its bare key"
            );
            let script: Arc<CloudScript> = Arc::new(move |method, path| match method {
                "GET" if path.starts_with("/rest/v1/nodes") => (200, cloud_probe.clone()),
                "GET" => (200, "[]".to_string()),
                "POST" | "PATCH" | "PUT" | "DELETE" => (
                    500,
                    format!("the sweep must write nothing: {method} {path}"),
                ),
                _ => (500, format!("unexpected {method} {path}")),
            });
            let (base, seen) = spawn_scripted_cloud(script).await;
            let (ctx, sync_state) =
                scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
            mark_seeded_roots_synced(&ns, &sync_state).await;
            sync_state
                .lock()
                .await
                .mark_synced(&id, created.version as u64);
            ctx.writer.typed_wire().set_level(level);

            ctx.push_unsynced_once("jwt", &CancellationToken::new())
                .await
                .unwrap();

            let requests = seen.lock().unwrap().clone();
            assert!(
                requests
                    .iter()
                    .any(|(m, p, _)| m == "GET" && p.contains(&id)),
                "level {level}: the cloud row was read: {requests:?}"
            );
            assert!(
                requests.iter().all(|(m, _, _)| m == "GET"),
                "level {level}: equal content writes nothing: {requests:?}"
            );
            assert_eq!(
                ns.get_node(&id).await.unwrap().unwrap().version,
                node.version
            );
        }
    }

    /// The session start asks the workspace for its level and records the answer (the
    /// required level, a lower one, the function absent, unreachable), with one probe and
    /// nothing else, and the database is not touched. Only the required level lets the
    /// session start; the others park it with a message on the pill.
    #[tokio::test]
    async fn the_probe_records_the_level_at_the_session_start() {
        use nodespace_sync::typed_wire::Standing;
        for (label, status, body, standing, pauses) in [
            ("level three", 200u16, "3", Standing::Upgraded, false),
            ("level two", 200, "2", Standing::Behind(2), true),
            ("level one", 200, "1", Standing::Behind(1), true),
            ("level zero", 200, "0", Standing::Behind(0), true),
            (
                "function absent",
                404,
                r#"{"code":"PGRST202"}"#,
                Standing::Behind(0),
                true,
            ),
            ("unreachable", 503, "", Standing::Unknown, true),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let ns = typed_local(dir.path()).await;
            let id = ns
                .create_node(nodespace_core::Node::new(
                    "collection".into(),
                    "Team".into(),
                    serde_json::json!({}),
                ))
                .await
                .unwrap();
            let before = ns.get_node(&id).await.unwrap().unwrap();
            let script: Arc<CloudScript> = Arc::new(move |_, path| {
                if path == "/rest/v1/rpc/typed_wire_level" {
                    (status, body.to_string())
                } else {
                    (500, format!("unexpected {path}"))
                }
            });
            let (base, seen) = spawn_scripted_cloud(script).await;
            let config = SyncConfig {
                base_url: base,
                anon_key: "anon".into(),
                schema: "tenant_test".into(),
                collection: String::new(),
                user_id: "alice".into(),
                worker_host: "sync.test.invalid".into(),
                #[cfg(debug_assertions)]
                access_token: String::new(),
            };
            let wire = nodespace_sync::typed_wire::TypedWire::default();

            settle_typed_wire(&config, "jwt", &wire).await;

            let node = ns.get_node(&id).await.unwrap().unwrap();
            assert_eq!(wire.standing(), standing, "{label}");
            assert_eq!(
                workspace_pause_detail(wire.standing()).is_some(),
                pauses,
                "{label}"
            );
            assert_eq!(node.node_type, "collection", "{label}");
            assert_eq!(node.version, before.version, "{label}: untouched");
            let requests = seen.lock().unwrap().clone();
            assert_eq!(requests.len(), 1, "{label}: one probe, nothing else");
            assert_eq!(requests[0].0, "POST");
            assert!(requests[0].1.ends_with("/rpc/typed_wire_level"));
        }
    }

    /// A collection made here, never pushed, goes out as a `collection` with its owner under
    /// `owner_person_id` of its own bucket; locally it stays a `collection` and no schema is
    /// created.
    #[tokio::test]
    async fn a_collection_goes_out_as_a_collection_with_its_owner_in_its_own_bucket() {
        for level in [nodespace_sync::typed_wire::REQUIRED_LEVEL] {
            let dir = tempfile::tempdir().unwrap();
            let ns = typed_local(dir.path()).await;
            let id = ns
                .maintaining_system_fields(
                    ns.create_node(nodespace_core::Node::new(
                        "collection".into(),
                        "Team".into(),
                        nodespace_sync::node_kinds::with_owner_person_id(
                            &serde_json::json!({}),
                            "p-1",
                        )
                        .unwrap(),
                    )),
                )
                .await
                .unwrap();
            let script: Arc<CloudScript> = Arc::new(|method, path| match method {
                "POST" if path.starts_with("/rest/v1/rpc/insert_node_with_member_of") => {
                    (201, String::new())
                }
                "POST" if path == "/rest/v1/nodes" => (201, String::new()),
                "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
                "GET" => (200, "[]".to_string()),
                _ => (200, String::new()),
            });
            let (base, seen) = spawn_scripted_cloud(script).await;
            let (ctx, _state) =
                scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
            ctx.writer.typed_wire().set_level(level);

            ctx.push_unsynced_once("jwt", &CancellationToken::new())
                .await
                .unwrap();

            let local = ns.get_node(&id).await.unwrap().unwrap();
            let requests = seen.lock().unwrap().clone();
            let insert = requests
                .iter()
                .find(|(m, p, b)| {
                    m == "POST" && p.contains("insert_node_with_member_of") && b.contains(&id)
                })
                .unwrap_or_else(|| panic!("the collection is pushed: {requests:?}"));
            let body: serde_json::Value = serde_json::from_str(&insert.2).unwrap();
            assert_eq!(local.node_type, "collection", "level {level}");
            assert_eq!(body["p_node"]["node_type"], "collection", "level {level}");
            assert_eq!(
                body["p_node"]["properties"]["collection"]["owner_person_id"], "p-1",
                "level {level}"
            );
            assert!(
                !insert
                    .2
                    .contains(nodespace_sync::node_kinds::LEGACY_SYNC_COLLECTION)
                    && !insert.2.contains("plugin:"),
                "level {level}: {}",
                insert.2
            );
            assert_eq!(
                local.properties["collection"]["owner_person_id"], "p-1",
                "the device keeps the state field"
            );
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
    }

    /// The live-push resolver builds a collection's row under its device name with the
    /// owner under `owner_person_id`, whether or not this device pushed it before.
    #[tokio::test]
    async fn the_push_resolver_builds_the_row_under_the_device_name() {
        let dir = tempfile::tempdir().unwrap();
        let ns = typed_local(dir.path()).await;
        let sync_state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        let make = |name: &'static str| {
            let ns = ns.clone();
            async move {
                ns.maintaining_system_fields(
                    ns.create_node(nodespace_core::Node::new(
                        "collection".into(),
                        name.into(),
                        nodespace_sync::node_kinds::with_owner_person_id(
                            &serde_json::json!({}),
                            "p-1",
                        )
                        .unwrap(),
                    )),
                )
                .await
                .unwrap()
            }
        };
        let fresh = make("Fresh").await;
        let pushed = make("Pushed").await;
        sync_state.lock().await.mark_synced(&pushed, 1);
        let fetch = build_fetch(ns.clone(), String::new(), Some(sync_state.clone()));

        for id in [fresh.clone(), pushed.clone()] {
            let push = fetch(id.clone()).await.unwrap().unwrap();
            assert_eq!(push.row["node_type"], "collection");
            assert_eq!(
                push.row["properties"]["collection"]["owner_person_id"],
                "p-1"
            );
            assert_eq!(
                ns.get_node(&id).await.unwrap().unwrap().version,
                1,
                "building the row writes nothing locally"
            );
        }
    }

    /// An RLS refusal of the bound person (or a contact) is an answer, never a
    /// lost-access drop: the node stays a `person`, nothing is journaled, and the row
    /// goes out as a plain `person` row, not through the collection RPC.
    #[tokio::test]
    async fn rls_rejection_never_drops_a_bound_person() {
        let dir = tempfile::tempdir().unwrap();
        let ns = typed_local(dir.path()).await;
        let person = ns
            .create_node(nodespace_core::Node::new(
                "person".into(),
                String::new(),
                serde_json::json!({ "person": { "first_name": "Ada" } }),
            ))
            .await
            .unwrap();
        let script: Arc<CloudScript> = Arc::new(|method, path| match method {
            "POST" if path == "/rest/v1/nodes" => (
                403,
                r#"{"code":"42501","message":"new row violates row-level security policy"}"#
                    .to_string(),
            ),
            _ => (200, "[]".to_string()),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (mut ctx, _state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let journal = test_journal(dir.path());
        let local = Arc::new(RecordingLocal {
            active: true,
            calls: Default::default(),
        });
        ctx.conflicts = Some(
            ConflictHandling::new(journal.clone(), local.clone())
                .with_repeat_gap(std::time::Duration::ZERO),
        );
        for _ in 0..3 {
            ctx.push_unsynced_once("jwt", &CancellationToken::new())
                .await
                .unwrap();
        }
        assert!(local
            .calls
            .lock()
            .unwrap()
            .iter()
            .all(|(n, _)| *n != person));
        assert!(journal.read_all().iter().all(|e| e.node_id != person));
        assert_eq!(
            ns.get_node(&person).await.unwrap().unwrap().node_type,
            "person"
        );
        let requests = seen.lock().unwrap().clone();
        assert!(
            requests
                .iter()
                .filter(|(_, p, _)| p.contains("insert_node_with_member_of"))
                .all(|(_, _, b)| !b.contains(&person)),
            "never through the collection RPC: {requests:?}"
        );
        let plain = requests
            .iter()
            .find(|(m, p, b)| m == "POST" && p == "/rest/v1/nodes" && b.contains(&person))
            .unwrap_or_else(|| panic!("a plain row is sent: {requests:?}"));
        let body: serde_json::Value = serde_json::from_str(&plain.2).unwrap();
        assert_eq!(body["node_type"], "person");
        assert_eq!(body["properties"]["person"]["first_name"], "Ada");
    }

    /// The match is on the content, not on the id: a cloud row whose text, properties or
    /// type differs is still reconciled (the rebase write is made).
    #[tokio::test]
    async fn push_sweep_still_writes_when_the_cloud_content_differs() {
        for differs in ["text", "properties", "type"] {
            let dir = tempfile::tempdir().unwrap();
            let (ns, id) = local_node_with_edits(dir.path(), &["my newer text"]).await;
            let mut theirs = ns.get_node(&id).await.unwrap().unwrap();
            match differs {
                "text" => theirs.content = "the older text the cloud holds".into(),
                "properties" => theirs.properties = serde_json::json!({"text": {"x": 1}}),
                _ => theirs.node_type = "task".into(),
            }
            let probe = probe_body_of(&theirs, 1);
            let script: Arc<CloudScript> = Arc::new(move |method, path| match method {
                "POST"
                    if path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                        || path == "/rest/v1/nodes"
                        || path.starts_with("/rest/v1/rpc/insert_node_with_parent") =>
                {
                    (409, DUPLICATE_PK.to_string())
                }
                "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
                "GET" if path.starts_with("/rest/v1/nodes") => (200, probe.clone()),
                "PATCH" => (200, r#"[{"version":2}]"#.to_string()),
                "GET" => (200, "[]".to_string()),
                _ => (500, format!("unexpected {method} {path}")),
            });
            let (base, seen) = spawn_scripted_cloud(script).await;
            let (ctx, sync_state) =
                scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
            sync_state.lock().await.mark_synced(&id, 1);
            ctx.push_unsynced_once("jwt", &CancellationToken::new())
                .await
                .unwrap();
            assert!(
                seen.lock()
                    .unwrap()
                    .iter()
                    .any(|(m, _, body)| m == "PATCH" && body.contains("my newer text")),
                "cloud {differs} differs, so the device's row is still written"
            );
        }
    }

    /// #735: a row this device never recorded a sync mark for (`base == 0`) and that
    /// the cloud already holds with the same text is not a lost edit: nothing is set
    /// aside in the journal.
    #[tokio::test]
    async fn first_contact_with_identical_cloud_text_journals_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, id) = local_node_with_edits(dir.path(), &["same text on both sides"]).await;
        let node = ns.get_node(&id).await.unwrap().unwrap();
        assert!(node.version > 1);
        let (base, _seen) = spawn_scripted_cloud(identical_cloud(node, 2)).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let journal = Arc::new(nodespace_sync::conflict_journal::ConflictJournal::at(
            dir.path().join("journal.jsonl"),
            nodespace_sync::conflict_journal::ConflictJournal::DEFAULT_MAX_BYTES,
            nodespace_sync::conflict_journal::notice_channel(),
        ));
        with_task_journal(journal.clone(), async {
            ctx.push_unsynced_once("jwt", &CancellationToken::new())
                .await
                .unwrap();
        })
        .await;
        assert!(
            journal.read_all().is_empty(),
            "identical text is not a superseded edit: {:?}",
            journal.read_all()
        );
        assert_eq!(
            sync_state
                .lock()
                .await
                .get_node_state(&id)
                .map(|s| s.converged_local_version),
            Some(2),
            "the match is recorded, so the next start does not look at the row again"
        );
    }

    /// #734 (edges): the edge sweep rewrote every child edge of every parent it visited,
    /// bumping each cloud row's sequence number for peers to apply again. An edge the
    /// cloud already holds (same parent, same sibling order) is left alone; one whose
    /// order differs, or that is missing, is still written.
    #[tokio::test]
    async fn push_sweep_leaves_a_parent_edge_the_cloud_already_holds() {
        use nodespace_core::{InsertPosition, Node};
        use nodespace_sync::push::supabase::edge_id;

        for (cloud_order, expect_write) in [(1.0, false), (7.0, true)] {
            let dir = tempfile::tempdir().unwrap();
            let (ns, parent) = local_node_with_edits(dir.path(), &[]).await;
            let child = ns
                .create_node(Node::new(
                    "text".into(),
                    "a child".into(),
                    serde_json::json!({}),
                ))
                .await
                .unwrap();
            ns.create_parent_edge(&child, &parent, InsertPosition::End)
                .await
                .unwrap();
            let mut probes = std::collections::HashMap::new();
            for id in [&parent, &child] {
                let n = ns.get_node(id).await.unwrap().unwrap();
                probes.insert(id.clone(), probe_body_of(&n, 1));
            }
            let (p2, c2) = (parent.clone(), child.clone());
            let script: Arc<CloudScript> = Arc::new(move |method, path| match method {
                "POST"
                    if path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                        || path == "/rest/v1/nodes"
                        || path.starts_with("/rest/v1/rpc/insert_node_with_parent") =>
                {
                    (409, DUPLICATE_PK.to_string())
                }
                "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
                "GET" if path.starts_with("/rest/v1/nodes") => {
                    let id = if path.contains(&c2) { &c2 } else { &p2 };
                    (200, probes[id].clone())
                }
                "GET" if path.starts_with("/rest/v1/relationships") => (
                    200,
                    format!(
                        r#"[{{"in_node":"{p2}","created_at":"2020-01-01T00:00:00Z","sync_seq":4,"properties":{{"order":{cloud_order}}}}}]"#
                    ),
                ),
                _ => (500, format!("unexpected {method} {path}")),
            });
            let (base, seen) = spawn_scripted_cloud(script).await;
            let (ctx, _state) =
                scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
            ctx.push_unsynced_once("jwt", &CancellationToken::new())
                .await
                .unwrap();
            let requests = seen.lock().unwrap().clone();
            let wrote = requests.iter().any(|(m, p, body)| {
                m == "POST"
                    && p.starts_with("/rest/v1/relationships")
                    && body.contains(&edge_id(&parent, &child, "has_child"))
            });
            assert_eq!(
                wrote, expect_write,
                "cloud order {cloud_order}: edge written = {wrote}: {requests:?}"
            );
        }
    }

    /// The first sweep of a workspace bound by sign-in (the binding stores no
    /// collection) sends every local root unfiled: the atomic insert carries an explicit
    /// JSON null collection (the key present), never an id and never an empty string.
    #[tokio::test]
    async fn first_sweep_without_a_stored_collection_sends_the_node_unfiled() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, id) = local_node_with_edits(dir.path(), &[]).await;
        let script: Arc<CloudScript> = Arc::new(|method, path| match method {
            "POST" if path.starts_with("/rest/v1/rpc/insert_node_with_member_of") => {
                (201, String::new())
            }
            "GET" => (200, "[]".to_string()),
            _ => (200, "[]".to_string()),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (mut ctx, _sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        ctx.collection = String::new();

        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        let inserts: Vec<serde_json::Value> = requests
            .iter()
            .filter(|(m, p, _)| {
                m == "POST" && p.starts_with("/rest/v1/rpc/insert_node_with_member_of")
            })
            .map(|(_, _, body)| serde_json::from_str(body).expect("JSON body"))
            .collect();
        let ours = inserts
            .iter()
            .find(|b| b["p_node"]["id"] == id.as_str())
            .unwrap_or_else(|| panic!("the local node is pushed: {requests:?}"));
        assert!(
            ours.as_object().unwrap().contains_key("p_collection_id"),
            "the key must be present: {ours}"
        );
        assert!(ours["p_collection_id"].is_null(), "unfiled: {ours}");
        assert!(
            inserts.iter().all(|b| b["p_collection_id"].is_null()),
            "every node of the first sweep goes in unfiled: {inserts:?}"
        );
    }

    /// The live-push resolver names no collection for a node when the binding stores
    /// none (or still stores the retired default id), and keeps a stored collection
    /// otherwise.
    #[tokio::test]
    async fn the_push_resolver_names_no_collection_when_the_binding_stores_none() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, id) = local_node_with_edits(dir.path(), &[]).await;

        let fetch = build_fetch(ns.clone(), String::new(), None);
        let push = fetch(id.clone()).await.unwrap().expect("node exists");
        assert_eq!(push.collection_id, None);

        let fetch = build_fetch(
            ns.clone(),
            nodespace_sync::push::LEGACY_DEFAULT_COLLECTION_ID.to_string(),
            None,
        );
        let push = fetch(id.clone()).await.unwrap().expect("node exists");
        assert_eq!(push.collection_id, None, "the retired id is no collection");

        let fetch = build_fetch(ns, "c-own".to_string(), None);
        let push = fetch(id).await.unwrap().expect("node exists");
        assert_eq!(push.collection_id.as_deref(), Some("c-own"));
    }

    /// A note filed into a collection here goes to the cloud filed in it, in the one atomic
    /// insert: the resolver names the note's own collection, so no unfiled copy is ever visible
    /// to a member the collection excludes. The configured collection is kept when the note is
    /// filed there, and used when the note is filed nowhere.
    #[tokio::test]
    async fn the_push_resolver_files_a_note_into_its_own_collection() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, id) = local_node_with_edits(dir.path(), &[]).await;
        let coll = ns
            .create_node(nodespace_core::Node::new(
                "collection".into(),
                "Restricted".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        ns.store()
            .add_to_collection(&id, &coll, &serde_json::json!({}))
            .await
            .unwrap();

        let fetch = build_fetch(ns.clone(), String::new(), None);
        let push = fetch(id.clone()).await.unwrap().expect("node exists");
        assert_eq!(push.collection_id.as_deref(), Some(coll.as_str()));

        // the configured collection wins only when the note is filed there too
        let fetch = build_fetch(ns.clone(), "c-other".to_string(), None);
        let push = fetch(id.clone()).await.unwrap().expect("node exists");
        assert_eq!(push.collection_id.as_deref(), Some(coll.as_str()));
        let fetch = build_fetch(ns, coll.clone(), None);
        let push = fetch(id).await.unwrap().expect("node exists");
        assert_eq!(push.collection_id.as_deref(), Some(coll.as_str()));
    }

    /// A field a user-defined type declares localOnly never reaches the push row the live
    /// resolver builds (the chain is resolved from the schema when the node is read), and the
    /// row's fingerprint does not move with it.
    #[tokio::test]
    async fn the_push_resolver_scrubs_a_user_types_local_only_field() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _id) = local_node_with_edits(dir.path(), &[]).await;
        nodespace_core::schema::handle_create_schema(
            &ns,
            serde_json::json!({
                "name": "vault-note-push",
                "fields": [
                    { "name": "secret_path", "type": "text", "protection": "user", "indexed": false, "localOnly": true },
                    { "name": "label", "type": "text", "protection": "user", "indexed": false }
                ]
            }),
        )
        .await
        .unwrap();
        let node = ns
            .create_node(nodespace_core::Node::new_with_id(
                "7c1b6f0e-3a52-4f55-9a63-1088a0000001".into(),
                "vault-note-push".into(),
                "n".into(),
                serde_json::json!({ "vault-note-push": { "secret_path": "/home/me/key", "label": "kept" } }),
            ))
            .await
            .unwrap();

        let fetch = build_fetch(ns.clone(), String::new(), None);
        let push = fetch(node).await.unwrap().expect("node exists");

        let props = &push.row["properties"];
        assert!(
            !props.to_string().contains("secret_path"),
            "the localOnly field must not be pushed: {props}"
        );
        assert!(props.to_string().contains("kept"), "{props}");
        // The fingerprint of the node as it is pushed does not move with the localOnly value.
        let node = ns
            .get_node("7c1b6f0e-3a52-4f55-9a63-1088a0000001")
            .await
            .unwrap()
            .unwrap();
        let before = nodespace_sync::merge::fingerprint_of_node(&node);
        let mut changed = node.clone();
        changed.properties = serde_json::json!({ "vault-note-push": { "secret_path": "/elsewhere", "label": "kept" } });
        assert_eq!(before, nodespace_sync::merge::fingerprint_of_node(&changed));
    }

    /// A legacy cloud person row still holding the retired bare status is the same person as
    /// the local one (which never carries it): no verdict, not a take-cloud.
    #[test]
    fn the_content_verdict_ignores_the_retired_status_a_legacy_person_row_holds() {
        let node = nodespace_core::Node::new_with_id(
            "p1".into(),
            "person".into(),
            String::new(),
            serde_json::json!({ "person": { "first_name": "Ada" } }),
        );
        let base = nodespace_sync::merge::fingerprint_of_node(&node);
        let body = nodespace_sync::push::postgrest::CloudNodeBody {
            content: String::new(),
            properties: serde_json::json!({ "person": { "first_name": "Ada", "auth_status": "bound" } }),
            node_type: "person".into(),
            lifecycle_status: node.lifecycle_status.clone(),
        };
        assert_eq!(cloud_content_verdict(&base, &node, &body), None);
    }

    /// The live-push resolver reports when the note was MOVED under its parent, not the
    /// time of a later reorder of the same edge, so the conflict check it feeds does not
    /// take a reorder for a newer move.
    #[tokio::test]
    async fn the_push_resolver_reports_the_move_time_not_the_reorder_time() {
        use nodespace_core::InsertPosition;

        let dir = tempfile::tempdir().unwrap();
        let (ns, ids, state_path) = merge_sweep_fixture(dir.path()).await;
        let [_old_parent, new_parent, moved] = ids.clone();
        let sync_state = Arc::new(Mutex::new(SyncStateManager::load(state_path).unwrap()));
        sync_state.lock().await.mark_synced(&moved, 1);
        let version = ns.get_node(&moved).await.unwrap().unwrap().version;
        ns.move_node(&moved, version, Some(&new_parent), InsertPosition::End)
            .await
            .unwrap();
        let moved_at = Utc::now();
        sync_state
            .lock()
            .await
            .note_local_parent_edge(&moved, &new_parent, false, moved_at);
        tokio::time::sleep(Duration::from_millis(30)).await;
        let version = ns.get_node(&moved).await.unwrap().unwrap().version;
        ns.move_node(&moved, version, Some(&new_parent), InsertPosition::End)
            .await
            .unwrap();
        sync_state
            .lock()
            .await
            .note_local_parent_edge(&moved, &new_parent, false, Utc::now());

        let fetch = build_fetch(ns.clone(), String::new(), Some(sync_state));
        let push = fetch(moved.clone()).await.unwrap().expect("node exists");
        let reorder_stamp = ns
            .get_parent_edge_modified_at(&moved)
            .await
            .unwrap()
            .unwrap();
        assert!(
            reorder_stamp > moved_at,
            "the reorder stamped the edge later"
        );
        assert_eq!(
            push.local_parent_edge_modified_at,
            Some(moved_at.min(reorder_stamp)),
            "the move's own time"
        );
    }

    /// A fresh install regenerates scaffolding — date pages, core-schema slugs —
    /// under ids a peer's tenant already holds, stamped `modified_at: now`. Those
    /// local rows never descended from the cloud rows, so LWW must not be applied to
    /// them: being "newer", an empty local date page would win and clobber a peer's
    /// day of notes. First contact (no `last_synced_cloud_version`) must therefore
    /// issue no content write at all.
    ///
    /// It must also record NO sync mark. Yielding is not adopting: the local row
    /// still holds its own content, and `last_synced_cloud_version` is the evidence
    /// the reconcile later reads as "this row descends from the cloud row" before it
    /// will fast-forward a write onto it. The node is kept out of the next sweep by
    /// `settled_at_local_version` (keyed on the local version at the decision), not by a
    /// mark it did not earn — asserted by the second pass issuing no network work.
    #[tokio::test]
    async fn push_sweep_never_overwrites_a_cloud_row_this_device_never_synced() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, id) = local_node_with_edits(dir.path(), &[]).await;

        let script: Arc<CloudScript> = Arc::new(|method, path| {
            match method {
            "POST" if path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                || path == "/rest/v1/nodes"
                || path.starts_with("/rest/v1/rpc/insert_node_with_parent") => {
                (409, DUPLICATE_PK.to_string())
            }
            "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
            "GET" => (
                200,
                r#"[{"version":7,"modified_at":"2020-01-01T00:00:00Z","is_deleted":false,"relationships":[]}]"#
                    .to_string(),
            ),
            _ => (500, format!("unexpected {method} {path}")),
        }
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));

        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        assert!(
            !requests
                .iter()
                .any(|(method, path, _)| method == "PATCH" && path.contains(&format!("id=eq.{id}"))),
            "a never-synced local row must not be written over the cloud row: {requests:?}"
        );
        assert_eq!(
            sync_state
                .lock()
                .await
                .get_node_state(&id)
                .map(|s| s.last_synced_cloud_version),
            None,
            "yielding is not adopting — the local row still holds its own content, so \
             recording a sync point here would hand the next sweep false evidence that \
             it descends from the peer's row"
        );

        // Not marking must not cost convergence: the node stays out of the sweep for
        // this connection, so the unearned mark is not load-bearing.
        let after_first_pass = seen.lock().unwrap().len();
        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(
            seen.lock().unwrap().len(),
            after_first_pass,
            "a node yielded to the cloud is not re-probed until its local version moves"
        );
    }

    /// A seeded (built-in) root the person edited before its first pull is yielded to the
    /// workspace's row at first contact, the edit set aside in the journal. A LATER edit of
    /// the same root is the person's deliberate change on a row the device has now seen:
    /// the sweep writes it at the workspace's version + 1 instead of yielding again.
    /// The workspace row behind the device, tied with it and ahead of it are all
    /// covered.
    #[tokio::test]
    async fn push_sweep_pushes_a_second_edit_of_a_built_in_root_after_the_first_contact_yield() {
        use nodespace_core::NodeUpdate;
        for cloud_version in [1_i64, 2, 7] {
            let dir = tempfile::tempdir().unwrap();
            let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
            let root = ns
                .create_node_with_parent(nodespace_core::services::CreateNodeParams {
                    id: None,
                    node_type: "text".into(),
                    content: "built-in root".into(),
                    parent_id: None,
                    position: nodespace_core::services::InsertPositionOwned::End,
                    properties: serde_json::json!({"_seed": {"key": "k"}}),
                    lifecycle_status: None,
                })
                .await
                .unwrap();
            let edit = |text: &'static str| {
                let ns = ns.clone();
                let root = root.clone();
                async move {
                    let current = ns.get_node(&root).await.unwrap().unwrap();
                    ns.update_node(
                        &root,
                        current.version,
                        NodeUpdate {
                            content: Some(text.to_string()),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
                }
            };
            edit("first edit, before the pull").await;
            let mut theirs = ns.get_node(&root).await.unwrap().unwrap();
            theirs.content = "the workspace's own text".into();
            // The workspace row is also the NEWER write by the clock: only the recorded base, not
            // last-writer-wins, lets the second edit through.
            let probe = probe_body_of(&theirs, cloud_version as u64)
                .replace("2020-01-01T00:00:00Z", "2099-01-01T00:00:00Z");

            let root_in_script = root.clone();
            let script: Arc<CloudScript> = Arc::new(move |method, path| match method {
                "POST"
                    if path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                        || path == "/rest/v1/nodes"
                        || path.starts_with("/rest/v1/rpc/insert_node_with_parent") =>
                {
                    (409, DUPLICATE_PK.to_string())
                }
                "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
                "GET" if path.starts_with("/rest/v1/nodes") && path.contains(&root_in_script) => {
                    (200, probe.clone())
                }
                "GET" => (200, "[]".to_string()),
                "PATCH" => (200, format!(r#"[{{"version":{}}}]"#, cloud_version + 1)),
                _ => (500, format!("unexpected {method} {path}")),
            });
            let (base, seen) = spawn_scripted_cloud(script).await;
            let (ctx, sync_state) =
                scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
            let journal = test_journal(dir.path());
            let wrote_root = |seen: &Arc<std::sync::Mutex<Vec<SeenRequest>>>| {
                seen.lock()
                    .unwrap()
                    .iter()
                    .filter(|(m, p, _)| m == "PATCH" && p.contains(&format!("id=eq.{root}")))
                    .cloned()
                    .collect::<Vec<_>>()
            };

            // First contact: the workspace's row stands and the edit is set aside.
            with_task_journal(journal.clone(), async {
                ctx.push_unsynced_once("jwt", &CancellationToken::new())
                    .await
                    .unwrap();
            })
            .await;
            assert!(
                wrote_root(&seen).is_empty(),
                "cloud v{cloud_version}: the first edit never overwrites the workspace's row"
            );
            assert_eq!(
                journal.read_all().len(),
                1,
                "the first edit is set aside once"
            );
            let recorded = sync_state.lock().await.get_node_state(&root).cloned();
            assert!(
                recorded
                    .as_ref()
                    .is_some_and(|s| s.last_synced_cloud_version > 0),
                "cloud v{cloud_version}: the workspace's row is recorded as the base: {recorded:?}"
            );

            // A further pass with no new edit sends nothing and sets nothing aside.
            let after_first = seen.lock().unwrap().len();
            with_task_journal(journal.clone(), async {
                ctx.push_unsynced_once("jwt", &CancellationToken::new())
                    .await
                    .unwrap();
            })
            .await;
            assert_eq!(seen.lock().unwrap().len(), after_first);

            // A restart (a new sweep context over the persisted state) does not select the
            // edit that was set aside again either: nothing is sent, nothing is journaled twice.
            let (ctx_after_restart, _state) =
                scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
            with_task_journal(journal.clone(), async {
                ctx_after_restart
                    .push_unsynced_once("jwt", &CancellationToken::new())
                    .await
                    .unwrap();
            })
            .await;
            assert!(
                wrote_root(&seen).is_empty(),
                "cloud v{cloud_version}: after a restart the first edit still does not overwrite the workspace's row"
            );
            assert_eq!(
                journal.read_all().len(),
                1,
                "cloud v{cloud_version}: not set aside again after a restart"
            );

            // The second edit is an ordinary push at the workspace's version + 1.
            edit("second edit, after the yield").await;
            with_task_journal(journal.clone(), async {
                ctx.push_unsynced_once("jwt", &CancellationToken::new())
                    .await
                    .unwrap();
            })
            .await;
            let writes = wrote_root(&seen);
            assert_eq!(
                writes.len(),
                1,
                "cloud v{cloud_version}: the second edit is written: {:?}",
                seen.lock().unwrap()
            );
            assert!(
                writes[0].1.contains(&format!("version=eq.{cloud_version}")),
                "written against the workspace's version: {}",
                writes[0].1
            );
            assert!(
                writes[0].2.contains("second edit, after the yield")
                    && writes[0]
                        .2
                        .contains(&format!("\"version\":{}", cloud_version + 1)),
                "written at cloud + 1 with the second edit: {}",
                writes[0].2
            );
            assert_eq!(
                journal
                    .read_all()
                    .into_iter()
                    .map(|e| e.losing_content.unwrap_or_default())
                    .collect::<Vec<_>>(),
                vec!["first edit, before the pull", "the workspace's own text"],
                "the workspace's text the second edit replaced is saved, once"
            );
        }
    }

    /// Two local edits of a built-in root after its first-contact yield both reach the
    /// workspace. The first of them replaces the workspace's text, which this device never
    /// held: that text is saved here once, as a lost edit would be. The second is an
    /// ordinary push over the device's own pushed text and saves nothing. While the root
    /// is held back (after the yield, before the first push) the state says so; the push
    /// ends it. The workspace row behind the device, tied with it and ahead of it are all
    /// covered.
    #[tokio::test]
    async fn two_edits_of_a_built_in_root_after_the_first_contact_yield_both_reach_the_workspace() {
        use nodespace_core::NodeUpdate;
        for cloud_version in [1_i64, 2, 7] {
            let dir = tempfile::tempdir().unwrap();
            let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
            let root = ns
                .create_node_with_parent(nodespace_core::services::CreateNodeParams {
                    id: None,
                    node_type: "text".into(),
                    content: "built-in root".into(),
                    parent_id: None,
                    position: nodespace_core::services::InsertPositionOwned::End,
                    properties: serde_json::json!({"_seed": {"key": "k"}}),
                    lifecycle_status: None,
                })
                .await
                .unwrap();
            let edit = |text: &'static str| {
                let ns = ns.clone();
                let root = root.clone();
                async move {
                    let current = ns.get_node(&root).await.unwrap().unwrap();
                    ns.update_node(
                        &root,
                        current.version,
                        NodeUpdate {
                            content: Some(text.to_string()),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap()
                }
            };
            edit("first edit, before the pull").await;
            let mut theirs = ns.get_node(&root).await.unwrap().unwrap();
            theirs.content = "the workspace's own text".into();
            // What the workspace holds, changed by the test as each push lands.
            let probe = Arc::new(std::sync::Mutex::new(
                probe_body_of(&theirs, cloud_version as u64)
                    .replace("2020-01-01T00:00:00Z", "2099-01-01T00:00:00Z"),
            ));
            let next_version = Arc::new(std::sync::atomic::AtomicI64::new(cloud_version + 1));

            let root_in_script = root.clone();
            let probe_in_script = probe.clone();
            let next_in_script = next_version.clone();
            let script: Arc<CloudScript> = Arc::new(move |method, path| match method {
                "POST"
                    if path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                        || path == "/rest/v1/nodes"
                        || path.starts_with("/rest/v1/rpc/insert_node_with_parent") =>
                {
                    (409, DUPLICATE_PK.to_string())
                }
                "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
                "GET" if path.starts_with("/rest/v1/nodes") && path.contains(&root_in_script) => {
                    (200, probe_in_script.lock().unwrap().clone())
                }
                "GET" => (200, "[]".to_string()),
                "PATCH" => (
                    200,
                    format!(
                        r#"[{{"version":{}}}]"#,
                        next_in_script.load(std::sync::atomic::Ordering::SeqCst)
                    ),
                ),
                _ => (500, format!("unexpected {method} {path}")),
            });
            let (base, seen) = spawn_scripted_cloud(script).await;
            let (ctx, sync_state) =
                scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
            let journal = test_journal(dir.path());
            let wrote_root = |seen: &Arc<std::sync::Mutex<Vec<SeenRequest>>>| {
                seen.lock()
                    .unwrap()
                    .iter()
                    .filter(|(m, p, _)| m == "PATCH" && p.contains(&format!("id=eq.{root}")))
                    .cloned()
                    .collect::<Vec<_>>()
            };
            let sweep = || {
                let ctx = &ctx;
                let journal = journal.clone();
                async move {
                    with_task_journal(journal, async {
                        ctx.push_unsynced_once("jwt", &CancellationToken::new())
                            .await
                            .unwrap();
                    })
                    .await;
                }
            };
            let saved_texts = || {
                journal
                    .read_all()
                    .into_iter()
                    .map(|e| e.losing_content.unwrap_or_default())
                    .collect::<Vec<_>>()
            };

            // First contact: the workspace's row stands, the first edit is set aside and
            // the root is held back.
            sweep().await;
            assert!(wrote_root(&seen).is_empty());
            assert_eq!(saved_texts(), vec!["first edit, before the pull"]);
            assert!(
                sync_state.lock().await.first_contact_text_held_back(&root),
                "cloud v{cloud_version}: the root is held back after the yield"
            );

            // The first edit after the yield is written at the workspace's version + 1, and
            // the workspace's text it replaces is saved on this device.
            let second = edit("second edit, after the yield").await;
            sweep().await;
            let writes = wrote_root(&seen);
            assert_eq!(
                writes.len(),
                1,
                "cloud v{cloud_version}: {:?}",
                seen.lock().unwrap()
            );
            assert!(writes[0].1.contains(&format!("version=eq.{cloud_version}")));
            assert!(writes[0].2.contains("second edit, after the yield"));
            assert_eq!(
                saved_texts(),
                vec!["first edit, before the pull", "the workspace's own text"],
                "cloud v{cloud_version}: the replaced workspace text is saved once"
            );
            assert!(
                !sync_state.lock().await.first_contact_text_held_back(&root),
                "cloud v{cloud_version}: the push ends the hold"
            );

            // The workspace now holds the second edit.
            *probe.lock().unwrap() = probe_body_of(&second, (cloud_version + 1) as u64);
            next_version.store(cloud_version + 2, std::sync::atomic::Ordering::SeqCst);

            // The second edit after the yield is an ordinary push over the device's own
            // pushed text: written at the new workspace version + 1, nothing saved.
            edit("third edit, after the yield").await;
            sweep().await;
            let writes = wrote_root(&seen);
            assert_eq!(
                writes.len(),
                2,
                "cloud v{cloud_version}: the second edit after the yield is written too: {:?}",
                seen.lock().unwrap()
            );
            assert!(
                writes[1]
                    .1
                    .contains(&format!("version=eq.{}", cloud_version + 1)),
                "written against the workspace's new version: {}",
                writes[1].1
            );
            assert!(
                writes[1].2.contains("third edit, after the yield")
                    && writes[1]
                        .2
                        .contains(&format!("\"version\":{}", cloud_version + 2)),
                "written at the new version + 1 with the third edit: {}",
                writes[1].2
            );
            assert_eq!(
                saved_texts().len(),
                2,
                "cloud v{cloud_version}: nothing more is saved for an ordinary push"
            );
        }
    }

    /// The same two edits on a node that is NOT a built-in root keep the first-contact
    /// guard: a regenerated scaffold row never descended from the workspace's row, so the
    /// yield records no base and a later edit yields again instead of overwriting it.
    #[tokio::test]
    async fn a_plain_node_keeps_the_first_contact_guard_after_the_yield() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, id) = local_node_with_edits(dir.path(), &["first edit"]).await;
        let mut theirs = ns.get_node(&id).await.unwrap().unwrap();
        theirs.content = "the workspace's own text".into();
        let probe = probe_body_of(&theirs, 2);
        let id_in_script = id.clone();
        let script: Arc<CloudScript> = Arc::new(move |method, path| match method {
            "POST"
                if path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                    || path == "/rest/v1/nodes"
                    || path.starts_with("/rest/v1/rpc/insert_node_with_parent") =>
            {
                (409, DUPLICATE_PK.to_string())
            }
            "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
            "GET" if path.starts_with("/rest/v1/nodes") && path.contains(&id_in_script) => {
                (200, probe.clone())
            }
            "GET" => (200, "[]".to_string()),
            "PATCH" => (200, r#"[{"version":3}]"#.to_string()),
            _ => (500, format!("unexpected {method} {path}")),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let journal = test_journal(dir.path());
        with_task_journal(journal.clone(), async {
            ctx.push_unsynced_once("jwt", &CancellationToken::new())
                .await
                .unwrap();
        })
        .await;
        assert_eq!(
            sync_state
                .lock()
                .await
                .get_node_state(&id)
                .map(|s| s.last_synced_cloud_version),
            None,
            "a plain node records no base at the yield"
        );
        let current = ns.get_node(&id).await.unwrap().unwrap();
        ns.update_node(
            &id,
            current.version,
            nodespace_core::NodeUpdate {
                content: Some("second edit".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        with_task_journal(journal.clone(), async {
            ctx.push_unsynced_once("jwt", &CancellationToken::new())
                .await
                .unwrap();
        })
        .await;
        assert!(
            !seen
                .lock()
                .unwrap()
                .iter()
                .any(|(m, p, _)| m == "PATCH" && p.contains(&format!("id=eq.{id}"))),
            "the first-contact guard still holds for a plain node"
        );
    }

    /// End-to-end guard on the id-collision hazard, driven through the PULL path
    /// that used to create it rather than through a hand-seeded sync state.
    ///
    /// A fresh install regenerates a deterministic id — a date page, a core-schema
    /// slug — that a peer's tenant already holds, and edits it, so the local row is
    /// AHEAD of the peer's in version. The pull then delivers the peer's row and the
    /// stale/LWW gate declines it: the local row keeps its own content. Recording
    /// `last_synced_cloud_version` at the cloud version it just refused is what made
    /// the two rows look like a clean fast-forward — `detect` sees the cloud sitting
    /// at the base and reports `NoConflict` for two rows that share no ancestor —
    /// and the sweep would then PATCH the peer's content away with no conflict
    /// resolution and no recovery snapshot.
    ///
    /// So: the declined pull records nothing, the sweep sees first contact, and the
    /// peer's row survives.
    #[tokio::test]
    async fn a_declined_pull_records_no_sync_point_so_the_sweep_still_refuses_the_peers_row() {
        use nodespace_sync::pull::supabase::{ApplySupabase, RemoteApply, SupabaseNode};

        let dir = tempfile::tempdir().unwrap();
        let (ns, id) = local_node_with_edits(dir.path(), &["locally regenerated"]).await;
        assert_eq!(ns.get_node(&id).await.unwrap().unwrap().version, 2);

        let sync_state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));

        // The pull delivers the peer's row: older, and BEHIND the local one in
        // version — exactly the shape the gate declines.
        let apply = DaemonApply {
            ns: ns.clone(),
            sync_state: sync_state.clone(),
            pending_edges: Arc::new(Mutex::new(Default::default())),
            order_cache: Arc::new(Mutex::new(EdgeCache::default())),
            gap_catch_up: Arc::new(Notify::new()),
        };
        let peer_row = SupabaseNode {
            id: id.clone(),
            node_type: "text".into(),
            content: "the peer's day of notes".into(),
            properties: serde_json::json!({}),
            title: None,
            lifecycle_status: "active".into(),
            version: 1,
            created_at: ts("2020-01-01T00:00:00Z"),
            modified_at: ts("2020-01-01T00:00:00Z"),
            sync_seq: 1,
            is_deleted: false,
            created_by_person: None,
            modified_by_person: None,
        };
        apply
            .apply(RemoteApply::NodeUpsert {
                node: Box::new(peer_row),
            })
            .await
            .unwrap();

        assert_eq!(
            ns.get_node(&id).await.unwrap().unwrap().content,
            "locally regenerated",
            "the gate declined the write, so the local row kept its own content"
        );
        assert_eq!(
            sync_state
                .lock()
                .await
                .get_node_state(&id)
                .map(|s| s.last_synced_cloud_version),
            None,
            "a row whose upsert the gate REJECTED must record no sync point — the \
             local row never held that cloud content"
        );

        // The sweep now meets the same collision with no recorded sync point, so the
        // first-contact guard fires and the peer's row is left alone.
        let script: Arc<CloudScript> = Arc::new(|method, path| {
            match method {
            "POST" if path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                || path == "/rest/v1/nodes"
                || path.starts_with("/rest/v1/rpc/insert_node_with_parent") => {
                (409, DUPLICATE_PK.to_string())
            }
            "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
            "GET" => (
                200,
                r#"[{"version":1,"modified_at":"2020-01-01T00:00:00Z","is_deleted":false,"relationships":[]}]"#
                    .to_string(),
            ),
            _ => (500, format!("unexpected {method} {path}")),
        }
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let ctx = PushSweepContext {
            writer: PostgrestWriter::new(
                PostgrestConfig::new(&base, "anon", "tenant_test").with_typed_wire(
                    nodespace_sync::typed_wire::TypedWire::with_level(
                        nodespace_sync::typed_wire::REQUIRED_LEVEL,
                    ),
                ),
                Arc::new(EchoGuard::new()),
            ),
            node_service: ns.clone(),
            sync_state: sync_state.clone(),
            cloud_time: Arc::new(CloudTimeCache::new()),
            echo: Arc::new(EchoGuard::new()),
            collection: "c0000000-0000-0000-0000-000000000001".to_string(),
            catch_up: Arc::new(Notify::new()),
            poisoned: Arc::new(Mutex::new(HashMap::new())),
            swept_memberships: Default::default(),
            swept_mentions: Default::default(),
            edge_retry: Default::default(),
            settled_at_local_version: Default::default(),
            conflicts: None,
            chat_gate: ChatGate::by_type_only(),
            reconcile_backoff: Default::default(),
            refused_links_checked: Default::default(),
        };

        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        assert!(
            !requests
                .iter()
                .any(|(method, path, _)| method == "PATCH" && path.contains(&format!("id=eq.{id}"))),
            "no evidence of descent means no write — the peer's row must survive: {requests:?}"
        );

        // And it must not re-probe the same undecidable row on every trigger.
        let after_first_pass = seen.lock().unwrap().len();
        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(
            seen.lock().unwrap().len(),
            after_first_pass,
            "an undecidable node is not re-probed until its local version moves"
        );
    }

    /// A member's seeded root the person edited before the first pull: the pull keeps
    /// the edit and releases the hold, and the workspace's row sits at the same version
    /// as the local one with different content. The bind's mark is not a point where
    /// the two rows held the same content, so the sweep must not fast-forward over the
    /// workspace's row: it yields to it and sets the edit aside as a conflict.
    #[tokio::test]
    async fn a_kept_edit_of_a_baseline_root_is_not_written_over_the_workspaces_row_at_a_version_tie(
    ) {
        use nodespace_core::{Node, NodeUpdate, SqliteStore};
        use nodespace_sync::pull::supabase::{ApplySupabase, RemoteApply, SupabaseNode};

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(SqliteStore::new(dir.path().join("db")).await.unwrap());
        let ns = Arc::new(NodeService::new(&mut store).await.unwrap());
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        let root = "5e1d4c72-9fa0-4b62-8e55-456789abcdef".to_string();
        ns.create_node(Node::new_with_id(
            root.clone(),
            "text".into(),
            "the member's shipped name".into(),
            serde_json::json!({"_seed": {"config_version": "mine"}}),
        ))
        .await
        .unwrap();
        let baseline = ns.get_node(&root).await.unwrap().unwrap();
        let sync_state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        // What a member's bind leaves for a seeded root.
        {
            let mut st = sync_state.lock().await;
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
        ns.update_node(
            &root,
            baseline.version,
            NodeUpdate {
                content: Some("the member's edit".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        // The first pull brings the workspace's row at the same version: the edit is
        // kept and the hold released.
        let apply = DaemonApply {
            ns: ns.clone(),
            sync_state: sync_state.clone(),
            pending_edges: Arc::new(Mutex::new(Default::default())),
            order_cache: Arc::new(Mutex::new(EdgeCache::persistent(&sync_state).await)),
            gap_catch_up: Arc::new(Notify::new()),
        };
        let workspace_row = SupabaseNode {
            id: root.clone(),
            node_type: "text".into(),
            content: "the workspace's name".into(),
            properties: serde_json::json!({"_seed": {"config_version": "theirs"}}),
            title: None,
            lifecycle_status: "active".into(),
            version: baseline.version,
            created_at: ts("2000-01-01T00:00:00Z"),
            modified_at: ts("2000-01-01T00:00:00Z"),
            sync_seq: 1,
            is_deleted: false,
            created_by_person: None,
            modified_by_person: None,
        };
        apply
            .apply(RemoteApply::NodeUpsert {
                node: Box::new(workspace_row),
            })
            .await
            .unwrap();
        assert_eq!(
            ns.get_node(&root).await.unwrap().unwrap().content,
            "the member's edit",
            "the pull keeps the edit"
        );
        assert!(!sync_state.lock().await.is_unconfirmed_root(&root));

        let script: Arc<CloudScript> = Arc::new(move |method, path| {
            match method {
            "POST"
                if path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                    || path == "/rest/v1/nodes"
                    || path.starts_with("/rest/v1/rpc/insert_node_with_parent") =>
            {
                (409, DUPLICATE_PK.to_string())
            }
            "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
            "GET" => (
                200,
                r#"[{"content":"the workspace's name","properties":{"_seed":{"config_version":"theirs"}},"node_type":"text","lifecycle_status":"active","version":1,"modified_at":"2000-01-01T00:00:00Z","is_deleted":false,"relationships":[]}]"#
                    .to_string(),
            ),
            _ => (500, format!("unexpected {method} {path}")),
        }
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let ctx = PushSweepContext {
            writer: PostgrestWriter::new(
                PostgrestConfig::new(&base, "anon", "tenant_test").with_typed_wire(
                    nodespace_sync::typed_wire::TypedWire::with_level(
                        nodespace_sync::typed_wire::REQUIRED_LEVEL,
                    ),
                ),
                Arc::new(EchoGuard::new()),
            ),
            node_service: ns.clone(),
            sync_state: sync_state.clone(),
            cloud_time: Arc::new(CloudTimeCache::new()),
            echo: Arc::new(EchoGuard::new()),
            collection: "c0000000-0000-0000-0000-000000000001".to_string(),
            catch_up: Arc::new(Notify::new()),
            poisoned: Arc::new(Mutex::new(HashMap::new())),
            swept_memberships: Default::default(),
            swept_mentions: Default::default(),
            edge_retry: Default::default(),
            settled_at_local_version: Default::default(),
            conflicts: None,
            chat_gate: ChatGate::by_type_only(),
            reconcile_backoff: Default::default(),
            refused_links_checked: Default::default(),
        };

        let journal = Arc::new(ConflictJournal::at(
            dir.path().join("journal.jsonl"),
            ConflictJournal::DEFAULT_MAX_BYTES,
            nodespace_sync::conflict_journal::notice_channel(),
        ));
        with_task_journal(journal.clone(), async {
            ctx.push_unsynced_once("jwt", &CancellationToken::new())
                .await
                .unwrap();
        })
        .await;

        let requests = seen.lock().unwrap().clone();
        assert!(
            !requests
                .iter()
                .any(|(method, path, _)| method == "PATCH"
                    && path.contains(&format!("id=eq.{root}"))),
            "the workspace's row must not be written over: {requests:?}"
        );
        let recorded: Vec<SupersededEdit> = journal
            .read_all()
            .into_iter()
            .filter(|e| e.node_id == root)
            .collect();
        assert_eq!(
            recorded.len(),
            1,
            "the edit is set aside once: {recorded:?}"
        );
        assert_eq!(
            recorded[0].losing_content.as_deref(),
            Some("the member's edit")
        );
        assert_eq!(
            ns.get_node(&root).await.unwrap().unwrap().content,
            "the member's edit",
            "the edit stays on the device"
        );
    }

    /// The case the conservative `NoConflict`-at-base guard used to cost: a plain
    /// offline fast-forward. This device synced the node at cloud v3, went offline
    /// and edited it to local v5; no peer touched the cloud row, which still sits at
    /// v3. `detect` reports `NoConflict` (only one side moved past the base) with the
    /// cloud sitting exactly AT the base — the same shape an id collision used to
    /// produce, because the pull stamped a sync point for rows it had refused.
    ///
    /// With the pull's mark honest (and a sweep that yields recording nothing), a
    /// recorded base means the two rows genuinely held the same content at that cloud
    /// version, so this is a proven fast-forward and the edit must be PUSHED. Before
    /// the fix it was silently deferred forever and the offline edit never reached
    /// the cloud.
    #[tokio::test]
    async fn push_sweep_fast_forwards_an_offline_edit_the_cloud_never_moved_past() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, id) = local_node_with_edits(
            dir.path(),
            &["edit one", "edit two", "edit three", "offline edit four"],
        )
        .await;
        assert_eq!(
            ns.get_node(&id).await.unwrap().unwrap().version,
            5,
            "four edits past the created version"
        );

        // The cloud row is exactly where this device left it — nobody else wrote.
        let script: Arc<CloudScript> = Arc::new(|method, path| {
            match method {
            "POST" if path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                || path == "/rest/v1/nodes"
                || path.starts_with("/rest/v1/rpc/insert_node_with_parent") => {
                (409, DUPLICATE_PK.to_string())
            }
            "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
            "GET" => (
                200,
                r#"[{"version":3,"modified_at":"2020-01-01T00:00:00Z","is_deleted":false,"relationships":[]}]"#
                    .to_string(),
            ),
            "PATCH" => (200, r#"[{"version":4}]"#.to_string()),
            _ => (500, format!("unexpected {method} {path}")),
        }
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        // Synced at cloud v3 before going offline.
        {
            let mut st = sync_state.lock().await;
            st.mark_synced(&id, 3);
            st.save().unwrap();
        }

        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        let write = requests
            .iter()
            .find(|(method, path, _)| method == "PATCH" && path.contains(&format!("id=eq.{id}")))
            .expect("the offline edit is pushed, not deferred forever");
        assert!(
            write.1.contains("version=eq.3"),
            "the OCC base is the version the cloud actually holds: {}",
            write.1
        );
        assert!(
            write.2.contains("offline edit four"),
            "the content written is the latest local edit: {}",
            write.2
        );
        assert!(
            write.2.contains("\"version\":4"),
            "written at cloud+1, keeping the two version counters separate: {}",
            write.2
        );
        assert_eq!(
            sync_state
                .lock()
                .await
                .get_node_state(&id)
                .map(|s| s.last_synced_cloud_version),
            Some(4),
            "recorded at the version the write produced"
        );

        // The recorded version is the CLOUD's — `cloud + 1`, i.e. 4 — while the local
        // counter is at 5, so `find_unsynced_nodes` hands the node straight back. A
        // second pass must issue no network work, or every trigger would re-push
        // identical content and ratchet the cloud one version at a time (a device
        // that edited through a long outage would need one pass per version, each a
        // write broadcast to every peer).
        let after_first_pass = seen.lock().unwrap().len();
        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(
            seen.lock().unwrap().len(),
            after_first_pass,
            "a node this pass already pushed is not swept again until its local version moves"
        );
    }

    /// The fast-forward branch must not touch the cloud's `has_child` edges when a
    /// PEER moved the node — this test covers that direction; the one below covers
    /// this device's own uncontested move (now repaired).
    ///
    /// A move does not bump `nodes.version` — it replicates as relationship rows — so
    /// a move on either side leaves the cloud row at exactly `base`, which is the
    /// shape this branch now writes. `ConflictResolver::detect` returns before it ever
    /// compares `parent_id` there, so the two directions arrive here with an
    /// identical node-level shape: `cloud.version == base`, `NoConflict`, parents
    /// differ. What separates them is the two `has_child` EDGES' own `modified_at`
    /// (not either node's) — here the cloud edge is newer, so the reconcile reads
    /// that as "a peer moved it" and leaves the edges alone for the relationship
    /// replay to bring the move down naturally.
    ///
    /// Guessing "this device moved it" when a peer did would silently revert the
    /// peer's move, with no conflict detection, no recovery record, and no way back:
    /// the replay is a `sync_seq > cursor` SELECT, and a deleted `relationships` row
    /// is gone. That is exactly the mistake the edge-timestamp comparison exists to
    /// rule out.
    #[tokio::test]
    async fn push_sweep_fast_forward_does_not_move_the_cloud_edge() {
        use nodespace_core::{InsertPosition, Node, NodeUpdate, SqliteStore};
        use nodespace_sync::push::supabase::edge_id;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        let text = |c: &str| Node::new("text".into(), c.into(), serde_json::json!({}));
        // This device still believes the node sits under the parent it synced it at;
        // the peer has since moved it, which never touched the cloud `nodes` row.
        let known_parent = ns
            .create_node(text("the parent this device knows"))
            .await
            .unwrap();
        let peer_parent = ns
            .create_node(text("where the peer moved it"))
            .await
            .unwrap();
        let node = ns.create_node(text("edited offline")).await.unwrap();
        ns.create_parent_edge(&node, &known_parent, InsertPosition::End)
            .await
            .unwrap();
        let current = ns.get_node(&node).await.unwrap().unwrap();
        ns.update_node(
            &node,
            current.version,
            NodeUpdate {
                content: Some("edited offline, content only".to_string()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        // The cloud row sits exactly at this device's recorded sync point (the peer's
        // move never wrote it), and the local row is one edit past it — the shape the
        // fast-forward branch now writes.
        let synced_at = (ns.get_node(&node).await.unwrap().unwrap().version - 1) as u64;
        let cloud_parent = peer_parent.clone();
        let script: Arc<CloudScript> = Arc::new(move |method, path| match method {
            "POST"
                if path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                    || path == "/rest/v1/nodes"
                    || path.starts_with("/rest/v1/rpc/insert_node_with_parent") =>
            {
                (409, DUPLICATE_PK.to_string())
            }
            "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
            "DELETE" if path.starts_with("/rest/v1/relationships") => {
                (200, r#"[{"id":"deleted"}]"#.to_string())
            }
            // The peer's move IS the newer `has_child` edge — 2030 comfortably
            // postdates the local edge this test creates moments ago (real
            // "now"), so the LWW comparison reads this as "a peer moved it".
            "GET" => (
                200,
                format!(
                    r#"[{{"version":{synced_at},"modified_at":"2020-01-01T00:00:00Z","is_deleted":false,"relationships":[{{"in_node":"{cloud_parent}","created_at":"2030-01-01T00:00:00Z"}}]}}]"#
                ),
            ),
            "PATCH" => (200, format!(r#"[{{"version":{}}}]"#, synced_at + 1)),
            _ => (500, format!("unexpected {method} {path}")),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        {
            let mut st = sync_state.lock().await;
            st.mark_synced(&known_parent, 99);
            st.mark_synced(&peer_parent, 99);
            st.mark_synced(&node, synced_at);
            st.save().unwrap();
        }

        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        assert!(
            requests.iter().any(|(method, path, _)| method == "PATCH"
                && path.contains(&format!("version=eq.{synced_at}"))),
            "the content fast-forward still lands: {requests:?}"
        );
        let peer_edge = edge_id(&peer_parent, &node, "has_child");
        assert!(
            !requests.iter().any(|(method, path, _)| method == "DELETE"
                && path.contains(&format!("id=eq.{peer_edge}"))),
            "a CONTENT fast-forward is no warrant to retire the peer's parent edge — \
             the resolver never compared the parents on this branch: {requests:?}"
        );
        assert!(
            !requests.iter().any(|(method, path, _)| method == "DELETE"
                && path.starts_with("/rest/v1/relationships")),
            "no edge is retired at all on the fast-forward branch: {requests:?}"
        );
    }

    /// The other move direction, and the one that used to cost something: this
    /// device moved the node itself while offline and nobody contested it.
    ///
    /// The reconcile sees exactly what the peer-move case above presents —
    /// `cloud.version == base`, `NoConflict`, parents differ — so `detect` alone
    /// cannot separate them. What does is the two `has_child` EDGES' own
    /// `modified_at`: here the LOCAL edge (created moments ago, in this test) is
    /// newer than the cloud's (pinned to 2010), so the reconcile reads that as
    /// "this device moved it" and repairs the cloud edge the same way a resolved
    /// `StructuralAndContent` win does — insert the new-parent edge, then delete
    /// the stale one, so the node never has two live cloud parents.
    #[tokio::test]
    async fn push_sweep_fast_forward_repairs_an_uncontested_local_move() {
        use nodespace_core::{InsertPosition, Node, NodeUpdate, SqliteStore};
        use nodespace_sync::push::supabase::edge_id;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        let text = |c: &str| Node::new("text".into(), c.into(), serde_json::json!({}));
        // The cloud still holds the parent this device synced the node under; this
        // device moved it and edited it while offline, and no peer touched it.
        let cloud_parent = ns
            .create_node(text("the parent the cloud holds"))
            .await
            .unwrap();
        let local_parent = ns
            .create_node(text("where this device moved it"))
            .await
            .unwrap();
        let node = ns
            .create_node(text("moved and edited offline"))
            .await
            .unwrap();
        ns.create_parent_edge(&node, &local_parent, InsertPosition::End)
            .await
            .unwrap();
        let current = ns.get_node(&node).await.unwrap().unwrap();
        ns.update_node(
            &node,
            current.version,
            NodeUpdate {
                content: Some("moved and edited while offline".to_string()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let synced_at = (ns.get_node(&node).await.unwrap().unwrap().version - 1) as u64;
        let stale_parent = cloud_parent.clone();
        let script: Arc<CloudScript> = Arc::new(move |method, path| {
            match method {
                "POST"
                    if path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                        || path == "/rest/v1/nodes"
                        || path.starts_with("/rest/v1/rpc/insert_node_with_parent") =>
                {
                    (409, DUPLICATE_PK.to_string())
                }
                "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
                "DELETE" if path.starts_with("/rest/v1/relationships") => {
                    (200, r#"[{"id":"deleted"}]"#.to_string())
                }
                // Untouched by any peer: still at this device's recorded sync point,
                // still under the parent it was synced beneath. The cloud edge's own
                // created_at (2010) predates the local edge this test just created
                // (real "now"), so the LWW comparison reads this as "this device
                // moved it". sync_seq guards the stale-edge delete below (the
                // repush_parent_move TOCTOU fix).
                "GET" => (
                    200,
                    format!(
                        r#"[{{"version":{synced_at},"modified_at":"2020-01-01T00:00:00Z","is_deleted":false,"relationships":[{{"in_node":"{stale_parent}","created_at":"2010-01-01T00:00:00Z","sync_seq":8}}]}}]"#
                    ),
                ),
                "PATCH" => (200, format!(r#"[{{"version":{}}}]"#, synced_at + 1)),
                _ => (500, format!("unexpected {method} {path}")),
            }
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        {
            let mut st = sync_state.lock().await;
            st.mark_synced(&cloud_parent, 99);
            st.mark_synced(&local_parent, 99);
            st.mark_synced(&node, synced_at);
            st.save().unwrap();
        }

        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        // The content fast-forward lands.
        assert!(
            requests.iter().any(|(method, path, _)| method == "PATCH"
                && path.contains(&format!("version=eq.{synced_at}"))),
            "the offline edit is pushed: {requests:?}"
        );
        let new_edge = edge_id(&local_parent, &node, "has_child");
        let stale_edge = edge_id(&cloud_parent, &node, "has_child");
        let inserted_new = requests
            .iter()
            .position(|(method, path, body)| {
                method == "POST"
                    && path.starts_with("/rest/v1/relationships")
                    && body.contains(&new_edge)
            })
            .unwrap_or_else(|| panic!("the new-parent has_child edge is inserted: {requests:?}"));
        let deleted_stale = requests
            .iter()
            .position(|(method, path, _)| {
                method == "DELETE" && path.contains(&format!("id=eq.{stale_edge}"))
            })
            .unwrap_or_else(|| {
                panic!("the stale has_child edge is deleted — otherwise the node has two cloud parents: {requests:?}")
            });
        assert!(
            inserted_new < deleted_stale,
            "the new edge lands BEFORE the stale one is removed, so the node is never \
             parentless mid-move: {requests:?}"
        );
        assert!(
            requests[deleted_stale].1.contains("sync_seq=eq.8"),
            "the stale-edge delete is guarded on the sync_seq value the probe \
             actually read: {:?}",
            requests[deleted_stale]
        );
        assert_eq!(
            requests
                .iter()
                .filter(|(method, path, _)| method == "DELETE"
                    && path.starts_with("/rest/v1/relationships"))
                .count(),
            1,
            "exactly one edge is retired — the node ends with a single cloud parent: {requests:?}"
        );
    }

    /// #482 regression: same uncontested-offline-move shape as the test above,
    /// but the stale-edge DELETE fails with a genuine transient error (a 5xx,
    /// not a raced-row decline and not an RLS rejection) after the new-parent
    /// edge insert already landed. The child may now carry TWO live `has_child`
    /// edges in the cloud. Before this fix, `repush_parent_move` returned `()`
    /// and `reconcile_already_present` unconditionally reported
    /// `ReconcileOutcome::Pushed`, which records `last_synced_cloud_version` at
    /// the new version and permanently removes the node from
    /// `find_unsynced_nodes` — no later sweep would ever revisit it, so the
    /// duplicate edge would linger forever. The fix must report `Deferred`
    /// instead, leaving the OLD sync mark in place so the node stays eligible
    /// for the `push_children_edges_limited` backstop to retire the duplicate on a
    /// later pass — proved by
    /// `stale_edge_may_remain_is_retired_by_push_children_edges_on_a_reconnect`
    /// below, which actually runs that later pass. (Not by `repush_parent_move`
    /// retrying the delete itself on a later attempt: `probe_node`'s
    /// `created_at DESC LIMIT 1` ordering means it would just see the new edge
    /// as the node's only parent and short-circuit to `Converged`.) This test
    /// only proves the necessary precondition — the mark is not prematurely
    /// advanced — not that the duplicate is ever actually cleaned up.
    #[tokio::test]
    async fn push_sweep_defers_the_sync_mark_when_the_stale_edge_delete_errors() {
        use nodespace_core::{InsertPosition, Node, NodeUpdate, SqliteStore};
        use nodespace_sync::push::supabase::edge_id;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        let text = |c: &str| Node::new("text".into(), c.into(), serde_json::json!({}));
        let cloud_parent = ns
            .create_node(text("the parent the cloud holds"))
            .await
            .unwrap();
        let local_parent = ns
            .create_node(text("where this device moved it"))
            .await
            .unwrap();
        let node = ns
            .create_node(text("moved and edited offline"))
            .await
            .unwrap();
        ns.create_parent_edge(&node, &local_parent, InsertPosition::End)
            .await
            .unwrap();
        let current = ns.get_node(&node).await.unwrap().unwrap();
        ns.update_node(
            &node,
            current.version,
            NodeUpdate {
                content: Some("moved and edited while offline".to_string()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let synced_at = (ns.get_node(&node).await.unwrap().unwrap().version - 1) as u64;
        let stale_parent = cloud_parent.clone();
        let script: Arc<CloudScript> = Arc::new(move |method, path| match method {
            "POST"
                if path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                    || path == "/rest/v1/nodes"
                    || path.starts_with("/rest/v1/rpc/insert_node_with_parent") =>
            {
                (409, DUPLICATE_PK.to_string())
            }
            // The new-parent edge insert lands cleanly.
            "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
            // The stale-edge delete: a genuine transient failure (5xx) — not a
            // raced-row decline (which would be a 200 with 0 rows) and not an
            // RLS rejection. This is the exact "insert lands, delete errors"
            // shape #482 is about.
            "DELETE" if path.starts_with("/rest/v1/relationships") => {
                (500, r#"{"message":"internal error"}"#.to_string())
            }
            "GET" if path.starts_with("/rest/v1/nodes") => (
                200,
                format!(
                    r#"[{{"version":{synced_at},"modified_at":"2020-01-01T00:00:00Z","is_deleted":false,"relationships":[{{"in_node":"{stale_parent}","created_at":"2010-01-01T00:00:00Z","sync_seq":8}}]}}]"#
                ),
            ),
            // The unrelated has_child-edges backstop pass also probes for OTHER
            // stale parent edges after the reconcile above — answer "none" so
            // it takes the plain `Write` path and cannot interfere with the
            // assertions below.
            "GET" if path.starts_with("/rest/v1/relationships") => (200, "[]".to_string()),
            "PATCH" => (200, format!(r#"[{{"version":{}}}]"#, synced_at + 1)),
            _ => (500, format!("unexpected {method} {path}")),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        {
            let mut st = sync_state.lock().await;
            st.mark_synced(&cloud_parent, 99);
            st.mark_synced(&local_parent, 99);
            st.mark_synced(&node, synced_at);
            st.save().unwrap();
        }

        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        // The content fast-forward still lands...
        assert!(
            requests.iter().any(|(method, path, _)| method == "PATCH"
                && path.contains(&format!("version=eq.{synced_at}"))),
            "the offline edit is still pushed even though the edge move will fail \
             to converge: {requests:?}"
        );
        // ...the new-parent edge is still inserted first (never parentless
        // mid-move)...
        let new_edge = edge_id(&local_parent, &node, "has_child");
        assert!(
            requests.iter().any(|(method, path, body)| method == "POST"
                && path.starts_with("/rest/v1/relationships")
                && body.contains(&new_edge)),
            "the new-parent has_child edge is still inserted: {requests:?}"
        );
        // ...and the stale-edge delete really was attempted, guarded on the
        // sync_seq the probe read, before it errored.
        assert!(
            requests
                .iter()
                .any(|(method, path, _)| method == "DELETE" && path.contains("sync_seq=eq.8")),
            "the stale-edge delete is attempted with the snapshot sync_seq: {requests:?}"
        );

        // The load-bearing assertion: because the delete errored, the child may
        // now have TWO live has_child edges in the cloud, so this pass must NOT
        // advance the sync mark. A `Pushed` outcome here would drop the node out
        // of `find_unsynced_nodes` and leave the duplicate edge with no sweep
        // left to ever retire it.
        let recorded = sync_state
            .lock()
            .await
            .get_node_state(&node)
            .map(|s| s.last_synced_cloud_version);
        assert_eq!(
            recorded,
            Some(synced_at),
            "the sync mark must stay at the OLD synced version — the reconcile \
             must defer, not report Pushed, when the stale-edge delete failed: \
             {recorded:?}"
        );
    }

    /// #493: closes the gap #492 left — none of its four new tests ran more
    /// than one pass, so none actually proved the "a later pass retries the
    /// delete" framing its own comments and log lines used. An independent
    /// review of #492 found that framing imprecise for `repush_parent_move`
    /// itself: `PostgrestWriter::probe_node`'s `created_at DESC LIMIT 1`
    /// ordering means that once the new edge has landed, ANY later probe
    /// reports it as *the* parent, so a second pass's `repush_parent_move`
    /// sees `old_parent == new_parent` and short-circuits to `Converged` with
    /// ZERO network calls — it never re-attempts the failed delete. What
    /// actually retires the duplicate is the separate, pre-existing
    /// `push_children_edges_limited` backstop (`crate::migration::push`, from
    /// #481/#484), which probes ALL of the child's live cloud parent edges —
    /// not just the newest one `probe_node` embeds — and retires whichever it
    /// has evidence for. This test proves that mechanism directly, on a
    /// genuine second pass, using real evidence — not `repush_parent_move`
    /// re-attempting anything.
    ///
    /// Two real, separate sweep passes, the second against a FRESH
    /// `PushSweepContext` (same persisted sync-state file — simulating a
    /// reconnect): `settled_at_local_version` lives only in memory on
    /// `PushSweepContext`, and the node's local version never changes between
    /// passes here, so reusing the same context would filter the node out of
    /// a second same-connection pass entirely (zero requests — not a repair).
    ///
    /// - Pass 1: identical shape to
    ///   `push_sweep_defers_the_sync_mark_when_the_stale_edge_delete_errors`
    ///   above — the new-parent edge insert lands, the stale-edge delete
    ///   errors, `StaleEdgeMayRemain` withholds the sync mark. The
    ///   has_child-edges backstop is scripted to see no OTHER stale edge this
    ///   pass (matching that sibling test), isolating "does not settle
    ///   prematurely" from "eventually settles correctly" — what this test
    ///   proves.
    /// - Pass 2 (fresh context): the node is still unsynced, so it is
    ///   reconsidered. `probe_node` now honestly reports the NEW parent as the
    ///   node's only parent (the real ordering, now that the new edge is the
    ///   newer of the two) — so `reconcile_already_present` finds
    ///   `cloud_info.parent_id == local.parent_id` and never calls
    ///   `repush_parent_move` at all this pass. The has_child-edges backstop
    ///   is scripted with the honest evidence instead — BOTH edges still
    ///   live — and it is what retires the stale one.
    #[tokio::test]
    async fn stale_edge_may_remain_is_retired_by_push_children_edges_on_a_reconnect() {
        use nodespace_core::{InsertPosition, Node, NodeUpdate, SqliteStore};
        use nodespace_sync::push::supabase::edge_id;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        let text = |c: &str| Node::new("text".into(), c.into(), serde_json::json!({}));
        let cloud_parent = ns
            .create_node(text("the parent the cloud holds"))
            .await
            .unwrap();
        let local_parent = ns
            .create_node(text("where this device moved it"))
            .await
            .unwrap();
        let node = ns
            .create_node(text("moved and edited offline"))
            .await
            .unwrap();
        ns.create_parent_edge(&node, &local_parent, InsertPosition::End)
            .await
            .unwrap();
        let current = ns.get_node(&node).await.unwrap().unwrap();
        ns.update_node(
            &node,
            current.version,
            NodeUpdate {
                content: Some("moved and edited while offline".to_string()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let synced_at = (ns.get_node(&node).await.unwrap().unwrap().version - 1) as u64;
        let state_path = dir.path().join("state.json");
        let new_edge = edge_id(&local_parent, &node, "has_child");
        let stale_edge = edge_id(&cloud_parent, &node, "has_child");

        // ── Pass 1: the new edge lands, the stale-edge delete errors ───────────
        let stale_parent = cloud_parent.clone();
        let script: Arc<CloudScript> = Arc::new(move |method, path| match method {
            "POST"
                if path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                    || path == "/rest/v1/nodes"
                    || path.starts_with("/rest/v1/rpc/insert_node_with_parent") =>
            {
                (409, DUPLICATE_PK.to_string())
            }
            "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
            "DELETE" if path.starts_with("/rest/v1/relationships") => {
                (500, r#"{"message":"internal error"}"#.to_string())
            }
            "GET" if path.starts_with("/rest/v1/nodes") => (
                200,
                format!(
                    r#"[{{"version":{synced_at},"modified_at":"2020-01-01T00:00:00Z","is_deleted":false,"relationships":[{{"in_node":"{stale_parent}","created_at":"2010-01-01T00:00:00Z","sync_seq":8}}]}}]"#
                ),
            ),
            // No other stale parent edge visible yet this pass — isolates
            // "does not settle prematurely" (already covered by the sibling
            // test above) from "eventually settles correctly" (pass 2 below).
            "GET" if path.starts_with("/rest/v1/relationships") => (200, "[]".to_string()),
            "PATCH" => (200, format!(r#"[{{"version":{}}}]"#, synced_at + 1)),
            _ => (500, format!("unexpected {method} {path}")),
        });
        let (base1, seen1) = spawn_scripted_cloud(script).await;
        let (ctx1, sync_state1) = scripted_sweep_ctx(&base1, ns.clone(), state_path.clone());
        {
            let mut st = sync_state1.lock().await;
            st.mark_synced(&cloud_parent, 99);
            st.mark_synced(&local_parent, 99);
            st.mark_synced(&node, synced_at);
            st.save().unwrap();
        }

        ctx1.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests1 = seen1.lock().unwrap().clone();
        assert!(
            requests1.iter().any(|(method, path, body)| method == "POST"
                && path.starts_with("/rest/v1/relationships")
                && body.contains(&new_edge)),
            "pass 1: the new-parent edge is inserted: {requests1:?}"
        );
        assert!(
            requests1
                .iter()
                .any(|(method, path, _)| method == "DELETE" && path.contains("sync_seq=eq.8")),
            "pass 1: the stale-edge delete is attempted and fails: {requests1:?}"
        );
        let recorded_after_pass1 = sync_state1
            .lock()
            .await
            .get_node_state(&node)
            .map(|s| s.last_synced_cloud_version);
        assert_eq!(
            recorded_after_pass1,
            Some(synced_at),
            "pass 1: the sync mark must stay withheld (StaleEdgeMayRemain): \
             {recorded_after_pass1:?}"
        );

        // ── Pass 2 (fresh context — a simulated reconnect): the duplicate is
        // retired via push_children_edges_limited, using real evidence ─────────────────
        let cloud_v_after_pass1 = synced_at + 1;
        let stale_parent = cloud_parent.clone();
        let new_parent = local_parent.clone();
        let script2: Arc<CloudScript> = Arc::new(move |method, path| match method {
            "POST"
                if path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                    || path == "/rest/v1/nodes"
                    || path.starts_with("/rest/v1/rpc/insert_node_with_parent") =>
            {
                (409, DUPLICATE_PK.to_string())
            }
            // push_children_edges_limited re-affirming this device's own (already-live)
            // edge — a harmless idempotent UPSERT via the same deterministic id.
            "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
            // The stale edge's guarded retire.
            "DELETE" if path.starts_with("/rest/v1/relationships") => {
                (200, r#"[{"id":"deleted"}]"#.to_string())
            }
            // probe_node: honest `created_at DESC LIMIT 1` behavior — the NEW
            // edge (inserted in pass 1) is now the newer of the two, so it is
            // the only one this embed reports. `repush_parent_move` is never
            // even invoked this pass because of this: `cloud_info.parent_id`
            // already equals the local parent, so the structural-repair branch
            // is not taken at all.
            "GET" if path.starts_with("/rest/v1/nodes") => (
                200,
                format!(
                    r#"[{{"version":{cloud_v_after_pass1},"modified_at":"2020-01-01T00:00:00Z","is_deleted":false,"relationships":[{{"in_node":"{new_parent}","created_at":"2026-09-17T00:00:00Z","sync_seq":20}}]}}]"#
                ),
            ),
            // The has_child-edges backstop's own UN-capped probe: honestly
            // reports BOTH live edges — the new one AND the stale one pass 1's
            // delete failed to retire.
            "GET" if path.starts_with("/rest/v1/relationships") => (
                200,
                format!(
                    r#"[{{"in_node":"{new_parent}","created_at":"2026-09-17T00:00:00Z","sync_seq":20}},{{"in_node":"{stale_parent}","created_at":"2010-01-01T00:00:00Z","sync_seq":8}}]"#
                ),
            ),
            "PATCH" => (
                200,
                format!(r#"[{{"version":{}}}]"#, cloud_v_after_pass1 + 1),
            ),
            _ => (500, format!("unexpected {method} {path}")),
        });
        let (base2, seen2) = spawn_scripted_cloud(script2).await;
        let (ctx2, sync_state2) = scripted_sweep_ctx(&base2, ns.clone(), state_path.clone());

        ctx2.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests2 = seen2.lock().unwrap().clone();
        // The load-bearing assertion: the stale edge is actually gone now,
        // guarded on the exact sync_seq the backstop's OWN `parent_edges` probe
        // read — proving `push_children_edges_limited`, not `repush_parent_move`
        // re-attempting the delete (which never ran this pass at all: see the
        // `GET /rest/v1/nodes` script arm above).
        assert!(
            requests2.iter().any(|(method, path, _)| method == "DELETE"
                && path.contains(&format!("id=eq.{stale_edge}"))
                && path.contains("sync_seq=eq.8")),
            "pass 2: push_children_edges_limited retires the stale edge using its own \
             parent_edges evidence: {requests2:?}"
        );
        // Exactly one DELETE of the stale edge this pass — there is no SECOND,
        // redundant delete attempt from `repush_parent_move` re-running, which the
        // old "a later pass retries the delete" framing would have implied. Counted
        // per edge: the store now seeds the core schema nodes at construction, so
        // the sweep also pushes those, and their edge traffic is not this test's
        // concern.
        let delete_count = requests2
            .iter()
            .filter(|(method, path, _)| {
                method == "DELETE" && path.contains(&format!("id=eq.{stale_edge}"))
            })
            .count();
        assert_eq!(
            delete_count, 1,
            "pass 2: the retire comes from push_children_edges_limited alone: {requests2:?}"
        );
        // Bonus confirmation that the system as a whole now genuinely
        // converges (not just "doesn't prematurely settle"): the duplicate
        // gone, the node's sync mark can advance past the pass-1 value.
        let recorded_after_pass2 = sync_state2
            .lock()
            .await
            .get_node_state(&node)
            .map(|s| s.last_synced_cloud_version);
        assert!(
            recorded_after_pass2.is_some_and(|v| v > synced_at),
            "pass 2: the node eventually settles once the duplicate is retired: \
             {recorded_after_pass2:?}"
        );
    }

    /// A direct reproduction of the repro shape from the LWW-on-the-structural-axis
    /// issue: device B moves a node from P1 to P2 while offline AND edits it (the
    /// edit is what puts the node in the unsynced set at all — a pure move leaves
    /// `local.version == base`, so the sweep never even selects it). B reconnects,
    /// nobody contested the move, and afterward the node must have exactly ONE
    /// incoming `has_child` edge in the cloud: the newer one (P2's), not both.
    #[tokio::test]
    async fn connect_heal_sweep_repairs_the_uncontested_offline_move_repro() {
        use nodespace_core::{InsertPosition, Node, NodeUpdate, SqliteStore};
        use nodespace_sync::push::supabase::edge_id;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        let text = |c: &str| Node::new("text".into(), c.into(), serde_json::json!({}));

        // Synced state before B goes offline: X lives under P1.
        let p1 = ns.create_node(text("P1")).await.unwrap();
        let p2 = ns.create_node(text("P2")).await.unwrap();
        let x = ns.create_node(text("X")).await.unwrap();
        ns.create_parent_edge(&x, &p1, InsertPosition::End)
            .await
            .unwrap();

        // Step 1: offline, move X from P1 to P2 AND edit it.
        ns.move_node_unchecked(&x, Some(&p2), InsertPosition::End)
            .await
            .unwrap();
        let current = ns.get_node(&x).await.unwrap().unwrap();
        ns.update_node(
            &x,
            current.version,
            NodeUpdate {
                content: Some("X, edited offline after the move".to_string()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        // Step 2: B reconnects. The cloud row X is exactly where this device's
        // recorded sync point left it — still under P1, untouched by any peer.
        let synced_at = (ns.get_node(&x).await.unwrap().unwrap().version - 1) as u64;
        let cloud_p1 = p1.clone();
        let script: Arc<CloudScript> = Arc::new(move |method, path| match method {
            "POST"
                if path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                    || path == "/rest/v1/nodes"
                    || path.starts_with("/rest/v1/rpc/insert_node_with_parent") =>
            {
                (409, DUPLICATE_PK.to_string())
            }
            "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
            "DELETE" if path.starts_with("/rest/v1/relationships") => {
                (200, r#"[{"id":"deleted"}]"#.to_string())
            }
            // Step 3: the probe reports version == base, parent P1, an edge
            // timestamp from well before B's offline move, and its sync_seq
            // (needed to guard the stale-edge delete below, the
            // repush_parent_move TOCTOU fix).
            "GET" => (
                200,
                format!(
                    r#"[{{"version":{synced_at},"modified_at":"2020-01-01T00:00:00Z","is_deleted":false,"relationships":[{{"in_node":"{cloud_p1}","created_at":"2020-01-01T00:00:00Z","sync_seq":3}}]}}]"#
                ),
            ),
            "PATCH" => (200, format!(r#"[{{"version":{}}}]"#, synced_at + 1)),
            _ => (500, format!("unexpected {method} {path}")),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        {
            let mut st = sync_state.lock().await;
            st.mark_synced(&p1, 99);
            st.mark_synced(&p2, 99);
            st.mark_synced(&x, synced_at);
            st.save().unwrap();
        }

        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        // Step 4 (content fast-forward) lands.
        assert!(
            requests.iter().any(|(method, path, _)| method == "PATCH"
                && path.contains(&format!("version=eq.{synced_at}"))),
            "the offline edit is fast-forwarded onto the cloud row: {requests:?}"
        );
        // Step 5 used to leave both edges live. Now: exactly one survives, and it is
        // the newer one (P2's) — the has_child(P1 → X) edge the peer never touched
        // is retired, not preserved as a permanent duplicate.
        let p2_edge = edge_id(&p2, &x, "has_child");
        let p1_edge = edge_id(&p1, &x, "has_child");
        assert!(
            requests.iter().any(|(method, path, body)| method == "POST"
                && path.starts_with("/rest/v1/relationships")
                && body.contains(&p2_edge)),
            "has_child(P2 -> X) is (re-)written to the cloud: {requests:?}"
        );
        assert!(
            requests.iter().any(|(method, path, _)| method == "DELETE"
                && path.contains(&format!("id=eq.{p1_edge}"))
                // Guarded on sync_seq: this
                // reconcile branch's delete used to be a bare, unconditional
                // `delete_relationship(id)` with no compare-and-delete guard at
                // all — see `repush_parent_move`'s doc comment.
                && path.contains("sync_seq=eq.3")),
            "has_child(P1 -> X) is retired — otherwise X would sit under two cloud \
             parents forever — via a delete guarded on the sync_seq the probe \
             actually read: {requests:?}"
        );
    }

    /// This device's edit wins a conflict through the live push (the rebase lands one past
    /// the other device's version, above the local counter); its NEXT edit is made while
    /// the cloud cannot be reached, so its live push fails. The next sweep sends that edit,
    /// rebased onto the cloud's version: the win must leave the sweep mark at the local
    /// counter, or the sweep would not offer the node until the local counter caught up.
    #[tokio::test]
    async fn an_edit_after_a_won_conflict_whose_live_push_failed_is_sent_by_the_next_sweep() {
        use nodespace_core::{Node, NodeUpdate, SqliteStore};
        use nodespace_sync::built_in_policy::BuiltInGate;
        use nodespace_sync::push::supabase::{SupabasePushConsumer, SupabasePushConsumerParams};

        super::super::tests::libsql_first();
        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        let x = ns
            .create_node(Node::new("text".into(), "X".into(), serde_json::json!({})))
            .await
            .unwrap();

        // The cloud row: another device's edit at v5, written long before this device's.
        // A write keyed on the version it holds lands one past it; while `down`, every
        // request fails as an unreachable cloud's would.
        struct Cloud {
            version: i64,
            content: String,
            down: bool,
        }
        let cloud = Arc::new(std::sync::Mutex::new(Cloud {
            version: 5,
            content: "the other device's edit".into(),
            down: false,
        }));
        let row = cloud.clone();
        let script: Arc<CloudScript> = Arc::new(move |method, path| {
            let mut c = row.lock().unwrap();
            if c.down {
                return (503, "unavailable".to_string());
            }
            match method {
                "GET" if path.starts_with("/rest/v1/nodes") => (
                    200,
                    format!(
                        r#"[{{"content":"{}","properties":{{}},"node_type":"text","lifecycle_status":"active","version":{},"modified_at":"2020-01-01T00:00:00+00:00","is_deleted":false,"relationships":[]}}]"#,
                        c.content, c.version
                    ),
                ),
                "PATCH" if path.starts_with("/rest/v1/nodes") => {
                    if path.contains(&format!("version=eq.{}&", c.version)) {
                        c.version += 1;
                        // Only the live rebase lands before the sweep: its text.
                        c.content = "the winning edit".into();
                        (200, format!(r#"[{{"version":{}}}]"#, c.version))
                    } else {
                        (200, "[]".to_string())
                    }
                }
                "POST" if path.starts_with("/rest/v1/rpc/insert_node_with_member_of") => {
                    (409, DUPLICATE_PK.to_string())
                }
                "POST" => (201, String::new()),
                _ => (200, "[]".to_string()),
            }
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        {
            // Synced at v1 on both sides before the two devices edited.
            let mut s = st.lock().await;
            s.mark_synced(&x, 1);
            s.confirm_local(&x, 1);
            let node = ns.get_node(&x).await.unwrap().unwrap();
            s.record_synced_content(&x, nodespace_sync::merge::fingerprint_of_node(&node), 1);
        }
        let (_token_tx, token_rx) = watch::channel("jwt".to_string());
        let (_gate_tx, gate_rx) = watch::channel(true);
        let cancel = CancellationToken::new();
        let consumer = SupabasePushConsumer::new(SupabasePushConsumerParams {
            rx: ns.subscribe_to_events(),
            echo: ctx.echo.clone(),
            cloud_time: ctx.cloud_time.clone(),
            writer: ctx.writer.clone(),
            token_rx,
            sync_enabled_rx: gate_rx,
            fetch: build_fetch(ns.clone(), String::new(), Some(st.clone())),
            cancel: cancel.clone(),
            sync_state: Some(st.clone()),
            conflicts: None,
            rls_rejection: None,
            push_failed: None,
            built_in_gate: BuiltInGate::new(ns.clone()),
        });
        let run = tokio::spawn(consumer.run());
        let edit = |content: &'static str| {
            let ns = ns.clone();
            let x = x.clone();
            async move {
                let current = ns.get_node(&x).await.unwrap().unwrap();
                ns.update_node(
                    &x,
                    current.version,
                    NodeUpdate {
                        content: Some(content.to_string()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            }
        };

        // The conflict: the live write keyed on v1 misses, this device's edit is the
        // later one, and the rebase lands at v6.
        edit("the winning edit").await;
        for _ in 0..200 {
            if cloud.lock().unwrap().version == 6 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(cloud.lock().unwrap().version, 6, "the live rebase landed");
        for _ in 0..200 {
            if st
                .lock()
                .await
                .get_node_state(&x)
                .map(|n| n.synced_cloud_version)
                == Some(6)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        // The next edit, made while the cloud cannot be reached: its live push fails.
        cloud.lock().unwrap().down = true;
        let before = seen.lock().unwrap().len();
        edit("an edit after the win").await;
        for _ in 0..200 {
            if seen.lock().unwrap().len() > before {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(
            seen.lock().unwrap().len() > before,
            "the live push of the edit was tried"
        );
        cancel.cancel();
        let _ = run.await;
        assert_eq!(
            cloud.lock().unwrap().version,
            6,
            "the failed push wrote nothing"
        );

        // The cloud is back: the next sweep sends the edit.
        cloud.lock().unwrap().down = false;
        let from = seen.lock().unwrap().len();
        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests: Vec<SeenRequest> = seen.lock().unwrap()[from..].to_vec();
        let written = requests
            .iter()
            .find(|(method, path, _)| {
                method == "PATCH"
                    && path.starts_with("/rest/v1/nodes")
                    && path.contains("version=eq.6&")
            })
            .unwrap_or_else(|| panic!("the sweep sends the edit: {requests:?}"));
        let body: serde_json::Value = serde_json::from_str(&written.2).unwrap();
        assert_eq!(body["content"], "an edit after the win", "{body}");
        assert_eq!(body["version"], 7, "one past the cloud's version: {body}");
        assert_eq!(cloud.lock().unwrap().version, 7);
    }

    /// The exact repro shape from the edge-delete-backstop issue: X moves from P1
    /// to P2 offline WITHOUT being edited — a pure move never bumps `nodes.version`,
    /// so X never enters `find_unsynced_nodes` and never goes through
    /// `reconcile_already_present`'s structural-LWW repair (unlike the sibling
    /// `connect_heal_sweep_repairs_the_uncontested_offline_move_repro` test above,
    /// whose node IS edited). The only reason `has_child(P2 -> X)` gets pushed at
    /// all is that P2 separately gets edited and lands this sweep, dragging X in as
    /// one of its CURRENT local children via the `push_children_edges_limited` pass. That
    /// pass used to be insert-only: it would write the new edge and leave the
    /// stale `has_child(P1 -> X)` in the cloud forever, with no path that ever
    /// revisits X specifically. X must end this sweep with exactly one live cloud
    /// parent edge, not two.
    #[tokio::test]
    async fn push_sweep_retires_a_stale_edge_left_by_an_unedited_offline_move() {
        use nodespace_core::{InsertPosition, Node, NodeUpdate, SqliteStore};
        use nodespace_sync::push::supabase::edge_id;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        let text = |c: &str| Node::new("text".into(), c.into(), serde_json::json!({}));

        // Synced state before B goes offline: X lives under P1, P2 is unrelated.
        let p1 = ns.create_node(text("P1")).await.unwrap();
        let p2 = ns.create_node(text("P2")).await.unwrap();
        let x = ns.create_node(text("X")).await.unwrap();
        ns.create_parent_edge(&x, &p1, InsertPosition::End)
            .await
            .unwrap();

        // Step 1: offline, move X from P1 to P2 — no edit. X's own node.version
        // never changes.
        ns.move_node_unchecked(&x, Some(&p2), InsertPosition::End)
            .await
            .unwrap();

        // Step 2: independently, also offline, P2 is edited (this is what makes P2
        // — not X — the thing the sweep actually selects).
        let p2_before = ns.get_node(&p2).await.unwrap().unwrap();
        ns.update_node(
            &p2,
            p2_before.version,
            NodeUpdate {
                content: Some("P2, edited offline".to_string()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let p2_synced_at = p2_before.version as u64;

        // Step 3: B reconnects. The cloud still holds P2 exactly where this
        // device's recorded sync point left it (untouched by any peer), and X's
        // cloud parent edge is still P1 — nobody has told the cloud about the move
        // yet, because X itself never entered the unsynced set.
        let cloud_p1 = p1.clone();
        let script: Arc<CloudScript> = Arc::new(move |method, path| match method {
            "POST"
                if path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                    || path == "/rest/v1/nodes"
                    || path.starts_with("/rest/v1/rpc/insert_node_with_parent") =>
            {
                (409, DUPLICATE_PK.to_string())
            }
            "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
            "DELETE" if path.starts_with("/rest/v1/relationships") => {
                (200, r#"[{"id":"deleted"}]"#.to_string())
            }
            // The node probe (P2's own OCC reconcile): version == base, no parent
            // of interest for this test.
            "GET" if path.starts_with("/rest/v1/nodes") => (
                200,
                format!(
                    r#"[{{"version":{p2_synced_at},"modified_at":"2020-01-01T00:00:00Z","is_deleted":false,"relationships":[]}}]"#
                ),
            ),
            // The edge-delete backstop's own probe: X's only live cloud edge is
            // still the stale P1 one, with an edge timestamp from well before B's
            // offline move. sync_seq is the row's write-generation counter —
            // present here even though this particular test never races it.
            "GET" if path.starts_with("/rest/v1/relationships") => (
                200,
                format!(
                    r#"[{{"in_node":"{cloud_p1}","created_at":"2010-01-01T00:00:00Z","sync_seq":5}}]"#
                ),
            ),
            "PATCH" => (200, format!(r#"[{{"version":{}}}]"#, p2_synced_at + 1)),
            _ => (500, format!("unexpected {method} {path}")),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        {
            let mut st = sync_state.lock().await;
            st.mark_synced(&p1, 99);
            st.mark_synced(&x, 99);
            st.mark_synced(&p2, p2_synced_at);
            st.save().unwrap();
        }

        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        // P2's offline edit lands.
        assert!(
            requests.iter().any(|(method, path, _)| method == "PATCH"
                && path.contains(&format!("version=eq.{p2_synced_at}"))),
            "P2's offline edit is fast-forwarded onto the cloud row: {requests:?}"
        );
        let p2_edge = edge_id(&p2, &x, "has_child");
        let p1_edge = edge_id(&p1, &x, "has_child");
        assert!(
            requests.iter().any(|(method, path, body)| method == "POST"
                && path.starts_with("/rest/v1/relationships")
                && body.contains(&p2_edge)),
            "has_child(P2 -> X) is written to the cloud as one of P2's current \
             children: {requests:?}"
        );
        assert!(
            requests.iter().any(|(method, path, _)| method == "DELETE"
                && path.contains(&format!("id=eq.{p1_edge}"))
                // The delete is a genuine compare-and-delete, not a bare
                // delete-by-id: it must carry the exact sync_seq the probe
                // read, so a race that changes the row between probe and delete
                // (the repush_parent_move TOCTOU fix) causes 0 rows to match
                // instead of deleting whatever now sits at that id. sync_seq
                // (not created_at) is the guard key because an ordinary UPSERT
                // re-affirmation of the SAME edge bumps sync_seq without
                // touching created_at — see
                // `PostgrestWriter::delete_relationship_if_sync_seq`'s doc
                // comment.
                && path.contains("sync_seq=eq.5")),
            "the stale-edge delete is guarded on the sync_seq value the probe \
             actually read: {requests:?}"
        );
    }

    /// A bulk edge push that is interrupted and resumed, not a live push: the bulk path
    /// calls `push_children_edges_limited` with `retire_stale_parents: false` for every node
    /// (a fresh tenant has nothing to retire) and never touches `SyncStateManager`, so
    /// every pushed id reads as "never synced" to this device. If a local move races
    /// the gap between the interrupted attempt and the retry, the retry's `false` flag
    /// inserts the new `has_child` edge but never revisits the old one; the connect-heal
    /// sweep is what closes that gap.
    ///
    /// Unlike the sibling repro above (`..._unedited_offline_move`), where only
    /// the independently-edited P2 needs to be unsynced to drag the untouched X
    /// in as one of its current children, NOTHING here is ever marked synced, so P1,
    /// P2 and X all land as `AlreadyPresent` on their own and P2 (X's current local
    /// parent) is swept without needing any node to be edited.
    ///
    /// The has_child pushes themselves go through the real `push_children_edges_limited`
    /// primitive (imported above), exercised twice, once for the interrupted first
    /// attempt and once for the resumed one, so this proves the sweep is a real
    /// backstop for the race, not just that the backstop exists somewhere.
    #[tokio::test]
    async fn push_sweep_retires_a_resumed_bulk_push_duplicate_edge_after_a_racing_local_move() {
        use nodespace_core::{InsertPosition, Node, SqliteStore};
        use nodespace_sync::push::supabase::edge_id;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        let text = |c: &str| Node::new("text".into(), c.into(), serde_json::json!({}));

        let p1 = ns.create_node(text("P1")).await.unwrap();
        let p2 = ns.create_node(text("P2")).await.unwrap();
        let x = ns.create_node(text("X")).await.unwrap();
        ns.create_parent_edge(&x, &p1, InsertPosition::End)
            .await
            .unwrap();

        // A stand-in cloud that accepts every write and, when probed for X's
        // other live parent edges, reports the stale P1 one from well before
        // this device's local move — so the assertions below prove the DELETE
        // it triggers, not merely that a request was sent.
        let cloud_p1 = p1.clone();
        let script: Arc<CloudScript> = Arc::new(move |method, path| {
            match method {
            "POST" if path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                || path == "/rest/v1/nodes"
                || path.starts_with("/rest/v1/rpc/insert_node_with_parent") => {
                (409, DUPLICATE_PK.to_string())
            }
            "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
            "DELETE" if path.starts_with("/rest/v1/relationships") => {
                (200, r#"[{"id":"deleted"}]"#.to_string())
            }
            // Each landed node's OCC reconcile probe. What it decides doesn't
            // matter here: `landed` (and so the edge sweep below) is populated
            // from the AlreadyPresent insert outcome itself, before this probe
            // ever runs.
            "GET" if path.starts_with("/rest/v1/nodes") => (
                200,
                r#"[{"version":1,"modified_at":"2020-01-01T00:00:00Z","is_deleted":false,"relationships":[]}]"#.to_string(),
            ),
            "GET" if path.starts_with("/rest/v1/relationships") => (
                200,
                format!(
                    r#"[{{"in_node":"{cloud_p1}","created_at":"2010-01-01T00:00:00Z","sync_seq":5}}]"#
                ),
            ),
            "PATCH" => (200, r#"[{"version":2}]"#.to_string()),
            _ => (500, format!("unexpected {method} {path}")),
        }
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, _sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));

        // The bulk push's first, interrupted attempt: pushes has_child(P1, X) with
        // `retire_stale_parents: false`.
        push_children_edges_limited(
            &ns,
            &ctx.writer,
            "jwt",
            &p1,
            false,
            &Semaphore::new(PUSH_CONCURRENCY),
        )
        .await
        .unwrap();

        // Before the push retries, a local move races it: X moves to P2.
        // A pure move never bumps X's `node.version` — the exact reason
        // `push_children_edges_limited`'s stale-parent backstop exists at all.
        ns.move_node_unchecked(&x, Some(&p2), InsertPosition::End)
            .await
            .unwrap();

        // The push resumes and walks every node as a parent again, still with
        // `retire_stale_parents: false`. It inserts has_child(P2, X) but never looks
        // at X's other cloud edges, so the stale has_child(P1, X) survives — the gap
        // the sweep exists to close.
        push_children_edges_limited(
            &ns,
            &ctx.writer,
            "jwt",
            &p2,
            false,
            &Semaphore::new(PUSH_CONCURRENCY),
        )
        .await
        .unwrap();

        // Nothing above ever touched `SyncStateManager`, so every id here reads as
        // "never synced" to this first sweep pass, same as a freshly bulk-pushed
        // device's.
        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        let p2_edge = edge_id(&p2, &x, "has_child");
        let p1_edge = edge_id(&p1, &x, "has_child");
        assert!(
            requests.iter().any(|(method, path, body)| method == "POST"
                && path.starts_with("/rest/v1/relationships")
                && body.contains(&p2_edge)),
            "has_child(P2 -> X) is (re)written as one of P2's current children: {requests:?}"
        );
        assert!(
            requests.iter().any(|(method, path, _)| method == "DELETE"
                && path.contains(&format!("id=eq.{p1_edge}"))
                && path.contains("sync_seq=eq.5")),
            "the sweep retires the stale has_child(P1 -> X) edge the \
             interrupted-then-resumed bulk push left behind: {requests:?}"
        );
    }

    /// Adversarial counterpart to the repro above: the cloud holds TWO other
    /// edges for X — P1's, unambiguously old, and P3's, strictly newer than this
    /// device's own local move to P2 (a peer moved X to P3 more recently, and
    /// this device just hasn't pulled that yet). The backstop must:
    /// - decline to RETIRE P3's edge (evidence-based per `local_parent_edge_wins`)
    ///   rather than silently reverting a peer's real, newer move — the exact
    ///   data-loss shape a same-side-always-wins backstop would produce;
    /// - decline to WRITE this device's own P2 belief at all, because P3's edge
    ///   being undecidable means the cloud may already have a genuinely current
    ///   parent for X — writing P2 alongside it would leave X under two live
    ///   cloud parents with no guaranteed later pass to clean that up (this
    ///   backstop only ever runs opportunistically, never as a periodic
    ///   full-tree sweep);
    /// - but STILL retire P1's edge: one stale edge being undecidable must not
    ///   stop a DIFFERENT, unambiguously-stale edge in the same batch from being
    ///   cleaned up (the actual bug this backstop's per-edge decision fixes).
    #[tokio::test]
    async fn push_sweep_backstop_declines_the_write_but_still_retires_an_unambiguous_stale_edge() {
        use nodespace_core::{InsertPosition, Node, NodeUpdate, SqliteStore};
        use nodespace_sync::push::supabase::edge_id;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        let text = |c: &str| Node::new("text".into(), c.into(), serde_json::json!({}));

        let p1 = ns
            .create_node(text("P1 (unambiguously stale)"))
            .await
            .unwrap();
        let p2 = ns.create_node(text("P2")).await.unwrap();
        let p3 = ns
            .create_node(text("P3 (peer's newer move)"))
            .await
            .unwrap();
        let x = ns.create_node(text("X")).await.unwrap();
        // This device's own (older) offline move: X under P2.
        ns.create_parent_edge(&x, &p2, InsertPosition::End)
            .await
            .unwrap();

        let p2_before = ns.get_node(&p2).await.unwrap().unwrap();
        ns.update_node(
            &p2,
            p2_before.version,
            NodeUpdate {
                content: Some("P2, edited offline".to_string()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let p2_synced_at = p2_before.version as u64;

        // The cloud holds X under BOTH P1 (an old edge, well before this
        // device's local move — unambiguous evidence to retire) and P3 (an edge
        // timestamped in the far future relative to X's local edge, created
        // "now" by `create_parent_edge` above — unambiguous real evidence the
        // peer's move to P3 is the newer write).
        let cloud_p1 = p1.clone();
        let cloud_p3 = p3.clone();
        let script: Arc<CloudScript> = Arc::new(move |method, path| match method {
            "POST"
                if path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                    || path == "/rest/v1/nodes"
                    || path.starts_with("/rest/v1/rpc/insert_node_with_parent") =>
            {
                (409, DUPLICATE_PK.to_string())
            }
            "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
            // Only P1's edge is ever expected to be deleted (asserted below) —
            // any DELETE that reaches here is the guarded compare-and-delete.
            "DELETE" if path.starts_with("/rest/v1/relationships") => {
                (200, r#"[{"id":"deleted"}]"#.to_string())
            }
            "GET" if path.starts_with("/rest/v1/nodes") => (
                200,
                format!(
                    r#"[{{"version":{p2_synced_at},"modified_at":"2020-01-01T00:00:00Z","is_deleted":false,"relationships":[]}}]"#
                ),
            ),
            "GET" if path.starts_with("/rest/v1/relationships") => (
                200,
                format!(
                    r#"[{{"in_node":"{cloud_p1}","created_at":"2010-01-01T00:00:00Z","sync_seq":2}},
                        {{"in_node":"{cloud_p3}","created_at":"2099-01-01T00:00:00Z","sync_seq":99}}]"#
                ),
            ),
            "PATCH" => (200, format!(r#"[{{"version":{}}}]"#, p2_synced_at + 1)),
            _ => (500, format!("unexpected {method} {path}")),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        {
            let mut st = sync_state.lock().await;
            st.mark_synced(&p1, 99);
            st.mark_synced(&p3, 99);
            st.mark_synced(&x, 99);
            st.mark_synced(&p2, p2_synced_at);
            st.save().unwrap();
        }

        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        let p3_edge = edge_id(&p3, &x, "has_child");
        assert!(
            !requests.iter().any(|(method, path, _)| method == "DELETE"
                && path.contains(&format!("id=eq.{p3_edge}"))),
            "P3's genuinely newer has_child(P3 -> X) edge must NOT be deleted just \
             because this device's local view still shows X under P2: {requests:?}"
        );
        // This device's own (possibly-stale) belief is NOT written while P3's
        // edge remains undecidable: writing P2 alongside a possibly-current peer
        // edge would leave X under two live cloud parents that this
        // opportunistic (non-periodic) backstop has no guaranteed way to ever
        // revisit and clean up.
        let p2_edge = edge_id(&p2, &x, "has_child");
        assert!(
            !requests.iter().any(|(method, path, body)| method == "POST"
                && path.starts_with("/rest/v1/relationships")
                && body.contains(&p2_edge)),
            "this device's has_child(P2 -> X) belief must NOT be pushed while the \
             cloud holds an undecidable (possibly newer) peer edge for X: {requests:?}"
        );
        // But P1's edge — unambiguously stale, and judged independently of P3's
        // — IS still retired, guarded on the sync_seq the probe actually read.
        let p1_edge = edge_id(&p1, &x, "has_child");
        assert!(
            requests.iter().any(|(method, path, _)| method == "DELETE"
                && path.contains(&format!("id=eq.{p1_edge}"))
                && path.contains("sync_seq=eq.2")),
            "P1's unambiguously-stale has_child(P1 -> X) edge is retired even \
             though P3's edge in the same batch was declined: {requests:?}"
        );
    }

    /// The edge-delete backstop of `push_children_edges_limited` (the bulk push and the connect
    /// heal) compares this device's move with a peer's: X moved here under P2, a peer moved
    /// it to P3 afterwards (the cloud's edge is newer than the move), then X was only
    /// REORDERED among P2's children, which core stamps on the same edge. The reorder is
    /// no new evidence: P3's edge is not retired and P2's is not written over it.
    #[tokio::test]
    async fn push_children_edges_backstop_ignores_a_reorder_made_after_a_peers_move() {
        use nodespace_core::{InsertPosition, Node, SqliteStore};
        use nodespace_sync::push::supabase::edge_id;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        let text = |c: &str| Node::new("text".into(), c.into(), serde_json::json!({}));
        let p1 = ns.create_node(text("P1")).await.unwrap();
        let p2 = ns.create_node(text("P2")).await.unwrap();
        let p3 = ns.create_node(text("P3 (peer's move)")).await.unwrap();
        let x = ns.create_node(text("X")).await.unwrap();
        ns.create_parent_edge(&x, &p1, InsertPosition::End)
            .await
            .unwrap();

        // This device's move to P2, then the peer's move to P3 reaches the cloud, then
        // this device reorders X among P2's children.
        ns.move_node_unchecked(&x, Some(&p2), InsertPosition::End)
            .await
            .unwrap();
        let moved_at = Utc::now();
        tokio::time::sleep(Duration::from_millis(30)).await;
        let peer_move_at = Utc::now();
        tokio::time::sleep(Duration::from_millis(30)).await;
        ns.move_node_unchecked(&x, Some(&p2), InsertPosition::End)
            .await
            .unwrap();

        let cloud_p3 = p3.clone();
        let script: Arc<CloudScript> = Arc::new(move |method, path| match method {
            "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
            "DELETE" if path.starts_with("/rest/v1/relationships") => {
                (200, r#"[{"id":"deleted"}]"#.to_string())
            }
            "GET" if path.starts_with("/rest/v1/relationships") => (
                200,
                format!(
                    r#"[{{"in_node":"{cloud_p3}","created_at":"{}","sync_seq":7}}]"#,
                    peer_move_at.to_rfc3339()
                ),
            ),
            _ => (500, format!("unexpected {method} {path}")),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        {
            // The live push saw the move and the reorder.
            let mut st = sync_state.lock().await;
            st.mark_synced(&x, 1);
            st.note_local_parent_edge(&x, &p2, false, moved_at);
            st.note_local_parent_edge(&x, &p2, false, Utc::now());
        }

        push_children_edges_limited(
            &ns,
            &ctx.writer,
            "jwt",
            &p2,
            true,
            &Semaphore::new(PUSH_CONCURRENCY),
        )
        .await
        .unwrap();

        let requests = seen.lock().unwrap().clone();
        let p3_edge = edge_id(&p3, &x, "has_child");
        assert!(
            !requests
                .iter()
                .any(|(m, p, _)| m == "DELETE" && p.contains(&format!("id=eq.{p3_edge}"))),
            "the peer's newer move is not retired by a reorder: {requests:?}"
        );
        let p2_edge = edge_id(&p2, &x, "has_child");
        assert!(
            !requests.iter().any(|(m, p, b)| m == "POST"
                && p.starts_with("/rest/v1/relationships")
                && b.contains(&p2_edge)),
            "and this device's edge is not written over it: {requests:?}"
        );
    }

    /// A parent with five children. Returns the sweep's requests and the number of edges
    /// written. `cloud_orders` turns the orders stored here (in local order) into each
    /// child's order in the cloud; a `None` is a child the cloud does not hold under the
    /// parent.
    async fn edge_pass_over_cloud_orders(
        cloud_orders: impl Fn([f64; 5]) -> [Option<f64>; 5],
    ) -> (Vec<SeenRequest>, usize) {
        use nodespace_core::{InsertPosition, Node, SqliteStore};

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        let text = |c: &str| Node::new("text".into(), c.into(), serde_json::json!({}));
        let parent = ns.create_node(text("parent")).await.unwrap();
        let mut children = Vec::new();
        for i in 0..5 {
            let child = ns.create_node(text(&format!("child {i}"))).await.unwrap();
            ns.create_parent_edge(&child, &parent, InsertPosition::End)
                .await
                .unwrap();
            children.push(child);
        }

        let parents_orders = parents_and_orders(&ns, &children).await;
        let stored: [f64; 5] = std::array::from_fn(|i| parents_orders[i].2.unwrap());
        let held: Vec<(String, f64)> = children
            .iter()
            .zip(cloud_orders(stored))
            .filter_map(|(child, order)| order.map(|o| (child.clone(), o)))
            .collect();
        let script_parent = parent.clone();
        let script: Arc<CloudScript> = Arc::new(move |method, path| {
            match method {
            "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
            // What the cloud holds under the parent, by order.
            "GET" if path.contains(&format!("in_node=eq.{script_parent}")) => (
                200,
                serde_json::Value::Array(
                    held.iter()
                        .map(|(child, order)| {
                            serde_json::json!({"out_node": child, "properties": {"order": order}})
                        })
                        .collect(),
                )
                .to_string(),
            ),
            // The child's own parent edges: only this parent, at the order it holds.
            "GET" if path.starts_with("/rest/v1/relationships") => {
                let Some((_, order)) = held.iter().find(|(child, _)| path.contains(child.as_str()))
                else {
                    return (200, "[]".to_string());
                };
                (
                    200,
                    serde_json::json!([{
                        "in_node": script_parent,
                        "created_at": "2020-01-01T00:00:00Z",
                        "sync_seq": 4,
                        "properties": {"order": order},
                    }])
                    .to_string(),
                )
            }
            _ => (500, format!("unexpected {method} {path}")),
        }
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, _state) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));

        let written = push_children_edges_limited(
            &ns,
            &ctx.writer,
            "jwt",
            &parent,
            true,
            &Semaphore::new(PUSH_CONCURRENCY),
        )
        .await
        .unwrap();
        let requests = seen.lock().unwrap().clone();
        (requests, written)
    }

    /// The cloud already holds the orders stored here: nothing is written, so a restart
    /// leaves the cloud's sequence numbers alone.
    #[tokio::test]
    async fn edge_pass_writes_nothing_when_the_cloud_holds_the_stored_orders() {
        let (requests, written) = edge_pass_over_cloud_orders(|s| s.map(Some)).await;
        assert_eq!(written, 0, "{requests:?}");
        assert!(
            !requests.iter().any(|(m, _, _)| m == "POST"),
            "no edge is rewritten: {requests:?}"
        );
    }

    /// A reorder made here (the cloud lists two children the other way round) is written:
    /// the children whose stored order the cloud does not already hold.
    #[tokio::test]
    async fn edge_pass_writes_the_children_whose_stored_order_the_cloud_lacks() {
        let (requests, written) = edge_pass_over_cloud_orders(|s| {
            [Some(s[0]), Some(s[2]), Some(s[1]), Some(s[3]), Some(s[4])]
        })
        .await;
        assert_eq!(written, 2, "{requests:?}");
    }

    /// A child the cloud does not hold under the parent is written, and only it.
    #[tokio::test]
    async fn edge_pass_still_writes_a_child_the_cloud_lacks() {
        let (requests, written) =
            edge_pass_over_cloud_orders(|s| [Some(s[0]), Some(s[1]), None, Some(s[3]), Some(s[4])])
                .await;
        assert_eq!(written, 1, "{requests:?}");
    }

    /// A parent with five children and a heading placed after the first one, two children
    /// moved under the heading and one moved to the front: the shape the person made from
    /// the CLI. Returns the service, the parent, the heading and the children.
    async fn moved_and_reordered_children(
        dir: &std::path::Path,
    ) -> (Arc<NodeService>, String, String, Vec<String>) {
        use nodespace_core::{InsertPosition, Node, SqliteStore};

        let mut store = Arc::new(
            SqliteStore::new(dir.join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        let text = |c: &str| Node::new("text".into(), c.into(), serde_json::json!({}));
        let parent = ns.create_node(text("parent")).await.unwrap();
        let mut children = Vec::new();
        for i in 0..5 {
            let child = ns.create_node(text(&format!("child {i}"))).await.unwrap();
            ns.create_parent_edge(&child, &parent, InsertPosition::End)
                .await
                .unwrap();
            children.push(child);
        }
        let heading = ns.create_node(text("heading")).await.unwrap();
        ns.create_parent_edge(&heading, &parent, InsertPosition::After(&children[0]))
            .await
            .unwrap();
        for child in &children[1..3] {
            ns.move_node_unchecked(child, Some(&heading), InsertPosition::End)
                .await
                .unwrap();
        }
        ns.create_parent_edge(&children[4], &parent, InsertPosition::Beginning)
            .await
            .unwrap();
        (ns, parent, heading, children)
    }

    /// Every note's parent and the order stored on its link to it, in the order given.
    async fn parents_and_orders(
        ns: &Arc<NodeService>,
        ids: &[String],
    ) -> Vec<(String, Option<String>, Option<f64>)> {
        let mut out = Vec::new();
        for id in ids {
            let parent = ns.get_parent(id).await.unwrap().map(|p| p.id);
            let order = match &parent {
                Some(p) => ns
                    .store()
                    .get_relationship_record(p, id, "has_child")
                    .await
                    .unwrap()
                    .map(|r| r.order()),
                None => None,
            };
            out.push((id.clone(), parent, order));
        }
        out
    }

    /// The links the catch-up push sent for `parents`, as the cloud would send them back.
    async fn catch_up_links(
        ns: &Arc<NodeService>,
        state_path: std::path::PathBuf,
        parents: &[&String],
    ) -> (Vec<serde_json::Value>, Arc<Mutex<SyncStateManager>>) {
        let script: Arc<CloudScript> = Arc::new(|method, path| match method {
            "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
            _ => (200, "[]".to_string()),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, state) = scripted_sweep_ctx(&base, ns.clone(), state_path);
        for parent in parents {
            push_children_edges_limited(
                ns,
                &ctx.writer,
                "jwt",
                parent,
                true,
                &Semaphore::new(PUSH_CONCURRENCY),
            )
            .await
            .unwrap();
        }
        let sent = relationship_posts(&seen.lock().unwrap());
        (sent, state)
    }

    /// A pushed link as the cloud sends it back to every device.
    fn link_as_delivered(
        sent: &serde_json::Value,
        seq: i64,
    ) -> nodespace_sync::pull::supabase::RemoteApply {
        let mut row = sent.clone();
        row["sync_seq"] = serde_json::json!(seq);
        if row.get("created_at").is_none() {
            row["created_at"] = serde_json::json!("2026-12-03T14:09:37Z");
        }
        nodespace_sync::pull::supabase::RemoteApply::RelUpsert {
            rel: Box::new(serde_json::from_value(row).unwrap()),
        }
    }

    /// The catch-up push sends the order stored on this device (not the child's position
    /// in its list), and a device that gets its own links back, in any number of
    /// deliveries, stores nothing different: every parent and order is as it was.
    #[tokio::test]
    async fn a_catch_up_push_sends_the_stored_orders_and_its_own_links_coming_back_change_nothing()
    {
        super::super::tests::libsql_first();
        let dir = tempfile::tempdir().unwrap();
        let (ns, parent, heading, children) = moved_and_reordered_children(dir.path()).await;
        let mut ids = children.clone();
        ids.push(heading.clone());
        let before = parents_and_orders(&ns, &ids).await;

        let (sent, state) =
            catch_up_links(&ns, dir.path().join("state.json"), &[&parent, &heading]).await;
        assert_eq!(sent.len(), 6, "every link is sent: {sent:?}");
        for link in &sent {
            let child = link["out_node"].as_str().unwrap();
            let stored = before
                .iter()
                .find(|(id, _, _)| id == child)
                .and_then(|(_, _, order)| *order)
                .unwrap();
            assert_eq!(
                link["properties"]["order"].as_f64(),
                Some(stored),
                "the link of {child} carries the order stored here"
            );
        }

        // The cloud sends every link back, twice (a live delivery, then a catch-up).
        let apply_ns = Arc::new(replicated_apply_service(&ns));
        let pe = Arc::new(Mutex::new(crate::cloud_sync::apply::PendingEdges::default()));
        let oc: crate::cloud_sync::apply::OrderCache = Arc::new(Mutex::new(
            crate::cloud_sync::apply::EdgeCache::persistent(&state).await,
        ));
        for _ in 0..2 {
            for (seq, link) in sent.iter().enumerate() {
                crate::cloud_sync::apply::apply_change(
                    &apply_ns,
                    &pe,
                    &oc,
                    link_as_delivered(link, seq as i64 + 1),
                )
                .await
                .unwrap();
            }
        }
        assert_eq!(
            parents_and_orders(&ns, &ids).await,
            before,
            "no parent and no stored order changed"
        );
    }

    /// An own link coming back after a later change made here (the person reordered again
    /// before the older link returned) does not undo that change: the later write wins.
    #[tokio::test]
    async fn an_own_link_coming_back_late_does_not_undo_a_newer_local_reorder() {
        super::super::tests::libsql_first();
        let dir = tempfile::tempdir().unwrap();
        let (ns, parent, heading, children) = moved_and_reordered_children(dir.path()).await;
        let (sent, state) =
            catch_up_links(&ns, dir.path().join("state.json"), &[&parent, &heading]).await;

        // The person puts child 3 first, after the links went out.
        ns.create_parent_edge(
            &children[3],
            &parent,
            nodespace_core::InsertPosition::Beginning,
        )
        .await
        .unwrap();
        let mut ids = children.clone();
        ids.push(heading.clone());
        let before = parents_and_orders(&ns, &ids).await;

        let apply_ns = Arc::new(replicated_apply_service(&ns));
        let pe = Arc::new(Mutex::new(crate::cloud_sync::apply::PendingEdges::default()));
        let oc: crate::cloud_sync::apply::OrderCache = Arc::new(Mutex::new(
            crate::cloud_sync::apply::EdgeCache::persistent(&state).await,
        ));
        for (seq, link) in sent.iter().enumerate() {
            crate::cloud_sync::apply::apply_change(
                &apply_ns,
                &pe,
                &oc,
                link_as_delivered(link, seq as i64 + 1),
            )
            .await
            .unwrap();
        }
        assert_eq!(parents_and_orders(&ns, &ids).await, before);
    }

    /// The live push carries the order stored here and names this device on the link, and
    /// the link coming back changes nothing.
    #[tokio::test]
    async fn a_live_link_change_names_this_device_and_coming_back_changes_nothing() {
        use nodespace_sync::built_in_policy::BuiltInGate;
        use nodespace_sync::push::supabase::{SupabasePushConsumer, SupabasePushConsumerParams};

        super::super::tests::libsql_first();
        let dir = tempfile::tempdir().unwrap();
        let (ns, parent, heading, children) = moved_and_reordered_children(dir.path()).await;
        let script: Arc<CloudScript> = Arc::new(|_, _| (201, String::new()));
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let (_token_tx, token_rx) = watch::channel("jwt".to_string());
        let (_gate_tx, gate_rx) = watch::channel(true);
        let cancel = CancellationToken::new();
        let consumer = SupabasePushConsumer::new(SupabasePushConsumerParams {
            rx: ns.subscribe_to_events(),
            echo: ctx.echo.clone(),
            cloud_time: ctx.cloud_time.clone(),
            writer: ctx.writer.clone(),
            token_rx,
            sync_enabled_rx: gate_rx,
            fetch: build_fetch(ns.clone(), String::new(), Some(st.clone())),
            cancel: cancel.clone(),
            sync_state: Some(st.clone()),
            conflicts: None,
            rls_rejection: None,
            push_failed: None,
            built_in_gate: BuiltInGate::new(ns.clone()),
        });
        let run = tokio::spawn(consumer.run());

        // The person moves a child to the front of the heading's children.
        ns.move_node_unchecked(
            &children[3],
            Some(&heading),
            nodespace_core::InsertPosition::Beginning,
        )
        .await
        .unwrap();
        for _ in 0..100 {
            let posts = relationship_posts(&seen.lock().unwrap());
            if posts
                .iter()
                .any(|p| p["out_node"].as_str() == Some(children[3].as_str()))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        cancel.cancel();
        let _ = run.await;
        let posts = relationship_posts(&seen.lock().unwrap());
        let sent = posts
            .iter()
            .find(|p| {
                p["out_node"].as_str() == Some(children[3].as_str())
                    && p["in_node"].as_str() == Some(heading.as_str())
            })
            .unwrap_or_else(|| panic!("the move is pushed: {posts:?}"));
        let device = st.lock().await.device_id().unwrap();
        assert_eq!(sent["properties"]["origin"].as_str(), Some(device.as_str()));

        let mut ids = children.clone();
        ids.push(heading.clone());
        ids.push(parent.clone());
        let before = parents_and_orders(&ns, &ids).await;
        let stored = before
            .iter()
            .find(|(id, _, _)| id == &children[3])
            .and_then(|(_, _, o)| *o);
        assert_eq!(sent["properties"]["order"].as_f64(), stored);
        let apply_ns = Arc::new(replicated_apply_service(&ns));
        let pe = Arc::new(Mutex::new(crate::cloud_sync::apply::PendingEdges::default()));
        let oc: crate::cloud_sync::apply::OrderCache = Arc::new(Mutex::new(
            crate::cloud_sync::apply::EdgeCache::persistent(&st).await,
        ));
        crate::cloud_sync::apply::apply_change(&apply_ns, &pe, &oc, link_as_delivered(sent, 9))
            .await
            .unwrap();
        assert_eq!(parents_and_orders(&ns, &ids).await, before);
    }

    /// A second device stores exactly the orders the first one holds, and a change another
    /// device made to the same link is still applied (to the first device too).
    #[tokio::test]
    async fn another_device_stores_the_senders_orders_and_a_peers_change_to_a_link_is_applied() {
        use nodespace_core::{Node, SqliteStore};

        super::super::tests::libsql_first();
        let dir = tempfile::tempdir().unwrap();
        let (ns, parent, heading, children) = moved_and_reordered_children(dir.path()).await;
        let mut ids = children.clone();
        ids.push(heading.clone());
        let sender = parents_and_orders(&ns, &ids).await;
        let (sent, state1) =
            catch_up_links(&ns, dir.path().join("state.json"), &[&parent, &heading]).await;

        // A second device holds the same notes, none of them under anything yet.
        let dir2 = tempfile::tempdir().unwrap();
        let mut store2 = Arc::new(
            SqliteStore::new(dir2.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns2 = Arc::new(
            NodeService::new(&mut store2)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        for id in ids.iter().chain([&parent]) {
            ns2.create_node(Node::new_with_id(
                id.clone(),
                "text".into(),
                "n".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        }
        let state2 = Arc::new(Mutex::new(
            SyncStateManager::load(dir2.path().join("state.json")).unwrap(),
        ));
        let apply2 = Arc::new(replicated_apply_service(&ns2));
        let pe2 = Arc::new(Mutex::new(crate::cloud_sync::apply::PendingEdges::default()));
        let oc2: crate::cloud_sync::apply::OrderCache = Arc::new(Mutex::new(
            crate::cloud_sync::apply::EdgeCache::persistent(&state2).await,
        ));
        for (seq, link) in sent.iter().enumerate() {
            crate::cloud_sync::apply::apply_change(
                &apply2,
                &pe2,
                &oc2,
                link_as_delivered(link, seq as i64 + 1),
            )
            .await
            .unwrap();
        }
        assert_eq!(
            parents_and_orders(&ns2, &ids).await,
            sender,
            "the second device stores the parents and the very orders the sender holds"
        );

        // A peer reorders one link: the first device (whose own links these are) applies it.
        let moved = &children[0];
        let mut peer_row = sent
            .iter()
            .find(|l| l["out_node"].as_str() == Some(moved.as_str()))
            .unwrap()
            .clone();
        peer_row["properties"] = serde_json::json!({ "order": 99.25, "origin": "another-device" });
        let apply_ns = Arc::new(replicated_apply_service(&ns));
        let pe = Arc::new(Mutex::new(crate::cloud_sync::apply::PendingEdges::default()));
        let oc: crate::cloud_sync::apply::OrderCache = Arc::new(Mutex::new(
            crate::cloud_sync::apply::EdgeCache::persistent(&state1).await,
        ));
        crate::cloud_sync::apply::apply_change(
            &apply_ns,
            &pe,
            &oc,
            link_as_delivered(&peer_row, 50),
        )
        .await
        .unwrap();
        let after = parents_and_orders(&ns, std::slice::from_ref(moved)).await;
        assert_eq!(
            after[0].2,
            Some(99.25),
            "the peer's change to the link is applied (this device wrote the row it overwrote)"
        );
        // This device's own, now stale, row of the link comes round again: it does not undo
        // the peer's change.
        let own_stale = sent
            .iter()
            .find(|l| l["out_node"].as_str() == Some(moved.as_str()))
            .unwrap();
        crate::cloud_sync::apply::apply_change(
            &apply_ns,
            &pe,
            &oc,
            link_as_delivered(own_stale, 51),
        )
        .await
        .unwrap();
        assert_eq!(
            parents_and_orders(&ns, std::slice::from_ref(moved)).await[0].2,
            Some(99.25)
        );
    }

    /// The daemon log says when a change from the cloud moves a note to another parent or
    /// reorders a held link here, and says neither for this device's own link coming back.
    #[tokio::test]
    async fn the_log_says_when_a_cloud_change_moves_or_reorders_a_note_here() {
        super::super::tests::libsql_first();
        crate::test_log::keep_every_callsite_enabled();
        let dir = tempfile::tempdir().unwrap();
        let (ns, parent, heading, children) = moved_and_reordered_children(dir.path()).await;
        let (sent, state) =
            catch_up_links(&ns, dir.path().join("state.json"), &[&parent, &heading]).await;
        let apply_ns = Arc::new(replicated_apply_service(&ns));
        let pe = Arc::new(Mutex::new(crate::cloud_sync::apply::PendingEdges::default()));
        let oc: crate::cloud_sync::apply::OrderCache = Arc::new(Mutex::new(
            crate::cloud_sync::apply::EdgeCache::persistent(&state).await,
        ));
        let apply = |row: serde_json::Value, seq: i64| {
            let (apply_ns, pe, oc) = (apply_ns.clone(), pe.clone(), oc.clone());
            async move {
                crate::cloud_sync::apply::apply_change(
                    &apply_ns,
                    &pe,
                    &oc,
                    link_as_delivered(&row, seq),
                )
                .await
                .unwrap();
            }
        };
        let row_of = |child: &str| {
            sent.iter()
                .find(|l| l["out_node"].as_str() == Some(child))
                .unwrap()
                .clone()
        };
        let log_of = |log: &super::super::tests::Captured| {
            String::from_utf8(log.0.lock().unwrap().clone()).unwrap()
        };
        let capture = || {
            let log = super::super::tests::Captured::default();
            let guard = tracing::subscriber::set_default(
                tracing_subscriber::fmt()
                    .with_writer(log.clone())
                    .with_max_level(tracing::Level::INFO)
                    .with_ansi(false)
                    .finish(),
            );
            (log, guard)
        };
        const MOVED: &str = "moved a note to another parent";
        const REORDERED: &str = "reordered a note";

        // This device's own link coming back: nothing is moved or reordered, nothing logged.
        {
            let (log, _guard) = capture();
            let mut own = row_of(&children[4]);
            own["properties"]["order"] = serde_json::json!(5.5);
            apply(own, 1).await;
            let text = log_of(&log);
            assert!(!text.contains(MOVED) && !text.contains(REORDERED), "{text}");
        }
        // Another device moves a note under the parent, and reorders another under it.
        let (log, _guard) = capture();
        let mut moved = row_of(&children[1]);
        moved["in_node"] = serde_json::json!(parent);
        moved["id"] = serde_json::json!(nodespace_sync::push::supabase::edge_id(
            &parent,
            &children[1],
            "has_child"
        ));
        moved["properties"] = serde_json::json!({ "order": 40.5, "origin": "another-device" });
        // The peer made the move after anything done here.
        moved["created_at"] = serde_json::json!("2099-01-01T00:00:00Z");
        apply(moved, 2).await;
        let mut reordered = row_of(&children[3]);
        reordered["properties"] = serde_json::json!({ "order": 77.5, "origin": "another-device" });
        apply(reordered, 3).await;
        let text = log_of(&log);
        assert!(text.contains(MOVED), "{text}");
        assert!(text.contains(REORDERED), "{text}");
    }

    /// TOCTOU guard: `plan_edge_write` decides to retire the stale P1 edge from a
    /// `parent_edges` snapshot, but between that read and the DELETE actually
    /// firing, something changes the row (a peer re-affirmed it with an
    /// ordinary UPSERT, which bumps sync_seq, or it's already gone) — modeled
    /// here by the mocked DELETE returning 0 affected rows (`[]`) even though
    /// the id matches. The conditional delete (`sync_seq=eq.<snapshot value>`)
    /// must be what the sweep actually sends, and a 0-row response must be
    /// handled as a declined delete, not an error — the sweep still completes
    /// the pass (P2's edit still lands, the new edge still gets written) and
    /// simply leaves the stale edge for the next pass rather than deleting
    /// whatever now sits at that id on stale evidence.
    #[tokio::test]
    async fn push_sweep_stale_edge_delete_guard_declines_on_a_raced_row() {
        use nodespace_core::{InsertPosition, Node, NodeUpdate, SqliteStore};
        use nodespace_sync::push::supabase::edge_id;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        let text = |c: &str| Node::new("text".into(), c.into(), serde_json::json!({}));

        let p1 = ns.create_node(text("P1")).await.unwrap();
        let p2 = ns.create_node(text("P2")).await.unwrap();
        let x = ns.create_node(text("X")).await.unwrap();
        ns.create_parent_edge(&x, &p1, InsertPosition::End)
            .await
            .unwrap();
        ns.move_node_unchecked(&x, Some(&p2), InsertPosition::End)
            .await
            .unwrap();

        let p2_before = ns.get_node(&p2).await.unwrap().unwrap();
        ns.update_node(
            &p2,
            p2_before.version,
            NodeUpdate {
                content: Some("P2, edited offline".to_string()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let p2_synced_at = p2_before.version as u64;

        let cloud_p1 = p1.clone();
        let script: Arc<CloudScript> = Arc::new(move |method, path| match method {
            "POST"
                if path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                    || path == "/rest/v1/nodes"
                    || path.starts_with("/rest/v1/rpc/insert_node_with_parent") =>
            {
                (409, DUPLICATE_PK.to_string())
            }
            "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
            // The guard fires: 0 rows matched (as if the row's sync_seq moved —
            // most likely a peer's re-affirming UPSERT — or it was already
            // deleted, since the probe read it).
            "DELETE" if path.starts_with("/rest/v1/relationships") => (200, "[]".to_string()),
            "GET" if path.starts_with("/rest/v1/nodes") => (
                200,
                format!(
                    r#"[{{"version":{p2_synced_at},"modified_at":"2020-01-01T00:00:00Z","is_deleted":false,"relationships":[]}}]"#
                ),
            ),
            "GET" if path.starts_with("/rest/v1/relationships") => (
                200,
                format!(
                    r#"[{{"in_node":"{cloud_p1}","created_at":"2010-01-01T00:00:00Z","sync_seq":5}}]"#
                ),
            ),
            "PATCH" => (200, format!(r#"[{{"version":{}}}]"#, p2_synced_at + 1)),
            _ => (500, format!("unexpected {method} {path}")),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        {
            let mut st = sync_state.lock().await;
            st.mark_synced(&p1, 99);
            st.mark_synced(&x, 99);
            st.mark_synced(&p2, p2_synced_at);
            st.save().unwrap();
        }

        // Must complete without erroring — a declined delete is not a sweep failure.
        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        let p1_edge = edge_id(&p1, &x, "has_child");
        let delete_req = requests
            .iter()
            .find(|(method, path, _)| {
                method == "DELETE" && path.contains(&format!("id=eq.{p1_edge}"))
            })
            .unwrap_or_else(|| panic!("the sweep still attempts the delete: {requests:?}"));
        assert!(
            delete_req.1.contains("sync_seq=eq."),
            "the attempted delete still carries the compare-and-delete guard: {delete_req:?}"
        );
        // The rest of the pass is unaffected by the declined delete: P2's content
        // still lands and the new P2->X edge is still written.
        assert!(
            requests.iter().any(|(method, path, _)| method == "PATCH"
                && path.contains(&format!("version=eq.{p2_synced_at}"))),
            "P2's offline edit still lands despite the declined stale-edge delete: {requests:?}"
        );
        let p2_edge = edge_id(&p2, &x, "has_child");
        assert!(
            requests.iter().any(|(method, path, body)| method == "POST"
                && path.starts_with("/rest/v1/relationships")
                && body.contains(&p2_edge)),
            "the new has_child(P2 -> X) edge is still written despite the declined \
             stale-edge delete: {requests:?}"
        );
    }

    /// The losing side of the same reconcile: this device edited the node offline,
    /// but the peer's edit is strictly newer, so the cloud row stands (ADR-026). The
    /// sweep must issue no content write, leave the recorded sync point where it is
    /// (yielding is not adopting — the local row still holds the superseded text),
    /// and still stop re-probing the same row on every trigger.
    #[tokio::test]
    async fn push_sweep_yields_to_a_newer_remote_edit() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, id) = local_node_with_edits(dir.path(), &["offline edit"]).await;

        let script: Arc<CloudScript> = Arc::new(|method, path| {
            match method {
            "POST" if path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                || path == "/rest/v1/nodes"
                || path.starts_with("/rest/v1/rpc/insert_node_with_parent") => {
                (409, DUPLICATE_PK.to_string())
            }
            "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
            // Written far in the future — strictly newer than any local edit.
            "GET" => (
                200,
                r#"[{"version":7,"modified_at":"2099-01-01T00:00:00Z","is_deleted":false,"relationships":[]}]"#
                    .to_string(),
            ),
            _ => (500, format!("unexpected {method} {path}")),
        }
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        {
            let mut st = sync_state.lock().await;
            st.mark_synced(&id, 1);
            st.save().unwrap();
        }

        let journal = test_journal(dir.path());
        with_task_journal(journal.clone(), async {
            ctx.push_unsynced_once("jwt", &CancellationToken::new())
                .await
                .unwrap();
        })
        .await;

        // The loser is in the local conflict journal, with the winner's version and
        // time, and the cause is a version conflict.
        let recorded = journal.read_all();
        assert_eq!(recorded.len(), 1, "{recorded:?}");
        assert_eq!(recorded[0].node_id, id);
        assert_eq!(recorded[0].cause, ConflictCause::Occ);
        assert_eq!(recorded[0].losing_content.as_deref(), Some("offline edit"));
        assert_eq!(recorded[0].winning_version, Some(7));
        assert_eq!(
            recorded[0].winning_modified_at,
            DateTime::parse_from_rfc3339("2099-01-01T00:00:00Z")
                .ok()
                .map(|t| t.with_timezone(&Utc))
        );

        let requests = seen.lock().unwrap().clone();
        assert!(
            !requests
                .iter()
                .any(|(method, path, _)| method == "PATCH" && path.contains(&format!("id=eq.{id}"))),
            "the newer remote edit stands — no local content is written over it: {requests:?}"
        );
        assert_eq!(
            sync_state
                .lock()
                .await
                .get_node_state(&id)
                .map(|s| s.last_synced_cloud_version),
            Some(1),
            "the recorded sync point is untouched at the pre-outage value — yielding is \
             not adopting, and the local row still holds the superseded text, so the \
             pull apply that lands the winning content is what advances it"
        );

        // With no mark recorded, `find_unsynced_nodes` hands the node straight back
        // on the next trigger, so `settled_at_local_version` is doing the whole job. A
        // second pass must issue no network work at all, or every trigger would
        // re-insert, re-probe, and re-append the same superseded text to the
        // conflict journal.
        let after_first_pass = seen.lock().unwrap().len();
        with_task_journal(journal.clone(), async {
            ctx.push_unsynced_once("jwt", &CancellationToken::new())
                .await
                .unwrap();
        })
        .await;
        assert_eq!(
            journal.read_all().len(),
            1,
            "a settled node is not journaled again on the next trigger"
        );
        assert_eq!(
            seen.lock().unwrap().len(),
            after_first_pass,
            "a node already resolved in the cloud's favour is not swept again on this connection"
        );
    }

    /// A node moved while offline, reconciled by the connect-heal sweep with a local
    /// win. `detect` classifies it `StructuralAndContent` (the parents differ) and
    /// the live push path follows that with `repush_parent_move` — insert the new
    /// `has_child` edge, then delete the stale one. The sweep used to write only the
    /// node row, and the `push_children_edges_limited` pass that follows it is purely
    /// additive, so the cloud kept BOTH incoming edges and peers pulling the tree saw
    /// the node under whichever parent their edge apply happened to resolve.
    ///
    /// After the reconcile the node must have exactly ONE cloud parent: the new edge
    /// inserted, the stale one deleted, and in that order so it is never parentless
    /// mid-move.
    #[tokio::test]
    async fn push_sweep_repairs_a_structural_move_instead_of_leaving_two_cloud_parents() {
        use nodespace_core::{InsertPosition, Node, NodeUpdate, SqliteStore};
        use nodespace_sync::push::supabase::edge_id;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        let text = |c: &str| Node::new("text".into(), c.into(), serde_json::json!({}));
        let old_parent = ns
            .create_node(text("parent the cloud still knows"))
            .await
            .unwrap();
        let new_parent = ns
            .create_node(text("parent this device moved it under"))
            .await
            .unwrap();
        let moved = ns.create_node(text("moved while offline")).await.unwrap();
        // Offline: re-parent under the new parent and edit the content, so the local
        // row is both structurally and textually ahead of the cloud's.
        ns.create_parent_edge(&moved, &new_parent, InsertPosition::End)
            .await
            .unwrap();
        let current = ns.get_node(&moved).await.unwrap().unwrap();
        ns.update_node(
            &moved,
            current.version,
            NodeUpdate {
                content: Some("moved and edited while offline".to_string()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        // The cloud row: still under the OLD parent, advanced by a peer to v7 but
        // written long ago, so true LWW keeps this device's text, and the cloud's parent
        // edge is older than this device's move, so the move stands too.
        let cloud_parent = old_parent.clone();
        let script: Arc<CloudScript> = Arc::new(move |method, path| match method {
            "POST"
                if path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                    || path == "/rest/v1/nodes"
                    || path.starts_with("/rest/v1/rpc/insert_node_with_parent") =>
            {
                (409, DUPLICATE_PK.to_string())
            }
            "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
            "DELETE" if path.starts_with("/rest/v1/relationships") => {
                (200, r#"[{"id":"deleted"}]"#.to_string())
            }
            // sync_seq guards the stale-edge delete below (the repush_parent_move
            // TOCTOU fix) — without a value here the delete is declined outright.
            "GET" => (
                200,
                format!(
                    r#"[{{"version":7,"modified_at":"2020-01-01T00:00:00Z","is_deleted":false,"relationships":[{{"in_node":"{cloud_parent}","created_at":"2020-01-01T00:00:00Z","sync_seq":13}}]}}]"#
                ),
            ),
            "PATCH" => (200, r#"[{"version":8}]"#.to_string()),
            _ => (500, format!("unexpected {method} {path}")),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        {
            let mut st = sync_state.lock().await;
            // Both parents are already in the cloud — keep them out of this sweep so
            // the requests below describe the moved node and nothing else.
            st.mark_synced(&old_parent, 99);
            st.mark_synced(&new_parent, 99);
            // The moved node was synced at cloud v1 before the outage.
            st.mark_synced(&moved, 1);
            st.save().unwrap();
        }

        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        let new_edge = edge_id(&new_parent, &moved, "has_child");
        let stale_edge = edge_id(&old_parent, &moved, "has_child");

        let inserted_new = requests
            .iter()
            .position(|(method, path, body)| {
                method == "POST"
                    && path.starts_with("/rest/v1/relationships")
                    && body.contains(&new_edge)
            })
            .unwrap_or_else(|| panic!("the new-parent has_child edge is inserted: {requests:?}"));
        let deleted_stale = requests
            .iter()
            .position(|(method, path, _)| {
                method == "DELETE" && path.contains(&format!("id=eq.{stale_edge}"))
            })
            .unwrap_or_else(|| {
                panic!("the stale has_child edge is deleted — otherwise the node has two cloud parents: {requests:?}")
            });
        assert!(
            inserted_new < deleted_stale,
            "the new edge lands BEFORE the stale one is removed, so the node is never \
             parentless mid-move: {requests:?}"
        );
        assert!(
            requests[deleted_stale].1.contains("sync_seq=eq.13"),
            "the stale-edge delete is guarded on the sync_seq value the probe \
             actually read: {:?}",
            requests[deleted_stale]
        );
        assert!(
            !requests.iter().any(|(method, path, _)| method == "DELETE"
                && path.contains(&format!("id=eq.{new_edge}"))),
            "the surviving edge is the new parent's: {requests:?}"
        );
        assert_eq!(
            requests
                .iter()
                .filter(|(method, path, _)| method == "DELETE"
                    && path.starts_with("/rest/v1/relationships"))
                .count(),
            1,
            "exactly one edge is retired — the node ends with a single cloud parent: {requests:?}"
        );
    }

    // ── Field-wise merge of a move and a text edit made apart (sweep side) ────────

    /// A local store with `old_parent`, `new_parent` and a note `moved` (text `base
    /// text`) filed under `old_parent`, all synced at cloud v1 with that text as the
    /// merge base. Returns the service, the ids and the sync-state handle.
    async fn merge_sweep_fixture(
        dir: &std::path::Path,
    ) -> (Arc<NodeService>, [String; 3], std::path::PathBuf) {
        use nodespace_core::{InsertPosition, Node, SqliteStore};

        let mut store = Arc::new(
            SqliteStore::new(dir.join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        let text = |c: &str| Node::new("text".into(), c.into(), serde_json::json!({}));
        let old_parent = ns.create_node(text("old parent")).await.unwrap();
        let new_parent = ns.create_node(text("new parent")).await.unwrap();
        let moved = ns.create_node(text("base text")).await.unwrap();
        ns.create_parent_edge(&moved, &old_parent, InsertPosition::End)
            .await
            .unwrap();
        (ns, [old_parent, new_parent, moved], dir.join("state.json"))
    }

    /// Seed `sync_state` as after a sync of all three at cloud v1 holding `base text`.
    async fn mark_merge_base(
        sync_state: &Arc<Mutex<SyncStateManager>>,
        ns: &Arc<NodeService>,
        ids: &[String; 3],
    ) {
        let synced = nodespace_sync::merge::fingerprint_of_node(
            &ns.get_node(&ids[2]).await.unwrap().unwrap(),
        );
        let mut st = sync_state.lock().await;
        // Both parents are in the cloud already — keep them out of the sweep so the
        // requests describe the moved note alone.
        st.mark_synced(&ids[0], 99);
        st.mark_synced(&ids[1], 99);
        st.mark_synced(&ids[2], 1);
        st.confirm_local(&ids[2], 1);
        st.record_synced_content(&ids[2], synced, 1);
        st.save().unwrap();
    }

    /// A cloud serving `content` at v5 for the moved note, whose parent edge `parent`
    /// was created at `edge_at`; the insert answers "already there".
    fn merge_sweep_cloud(content: &str, parent: &str, edge_at: &str) -> Arc<CloudScript> {
        let probe = format!(
            r#"[{{"content":"{content}","properties":{{"text":{{}}}},"node_type":"text","lifecycle_status":"active","version":5,"modified_at":"2026-12-01T00:00:00Z","is_deleted":false,"relationships":[{{"in_node":"{parent}","created_at":"{edge_at}","sync_seq":13}}]}}]"#
        );
        let edges = format!(
            r#"[{{"in_node":"{parent}","created_at":"{edge_at}","sync_seq":13,"properties":{{"order":1}}}}]"#
        );
        Arc::new(move |method, path| match method {
            "POST"
                if path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                    || path == "/rest/v1/nodes"
                    || path.starts_with("/rest/v1/rpc/insert_node_with_parent") =>
            {
                (409, DUPLICATE_PK.to_string())
            }
            "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
            "DELETE" if path.starts_with("/rest/v1/relationships") => {
                (200, r#"[{"id":"deleted"}]"#.to_string())
            }
            "GET" if path.starts_with("/rest/v1/relationships") => (200, edges.clone()),
            "GET" => (200, probe.clone()),
            "PATCH" => (200, r#"[{"version":6}]"#.to_string()),
            _ => (500, format!("unexpected {method} {path}")),
        })
    }

    fn sweep_with_conflicts(
        ctx: &mut PushSweepContext,
        dir: &std::path::Path,
    ) -> (Arc<ConflictJournal>, Arc<RecordingLocal>) {
        let journal = test_journal(dir);
        let local = Arc::new(RecordingLocal {
            active: true,
            calls: Default::default(),
        });
        ctx.conflicts = Some(ConflictHandling::new(journal.clone(), local.clone()));
        (journal, local)
    }

    fn node_writes(requests: &[SeenRequest]) -> usize {
        requests
            .iter()
            .filter(|(method, path, _)| method == "PATCH" && path.starts_with("/rest/v1/nodes"))
            .count()
    }

    /// This device only MOVED the note (its text is still the last synced one) while
    /// another device edited the text: the cloud's text stands without a conflict, the
    /// move is pushed (new parent edge in, the old one retired under its sync_seq
    /// guard), no text is written over the cloud's, the device adopts the cloud's text
    /// and nothing is journaled.
    #[tokio::test]
    async fn push_sweep_keeps_the_cloud_text_and_pushes_a_move_made_here() {
        use nodespace_core::InsertPosition;
        use nodespace_sync::push::supabase::edge_id;

        let dir = tempfile::tempdir().unwrap();
        let (ns, ids, state_path) = merge_sweep_fixture(dir.path()).await;
        let [old_parent, new_parent, moved] = ids.clone();
        let (base, seen) = spawn_scripted_cloud(merge_sweep_cloud(
            "cloud text",
            &old_parent,
            "2020-01-01T00:00:00Z",
        ))
        .await;
        let (mut ctx, sync_state) = scripted_sweep_ctx(&base, ns.clone(), state_path);
        mark_merge_base(&sync_state, &ns, &ids).await;
        let (journal, local) = sweep_with_conflicts(&mut ctx, dir.path());
        // Offline: the person moves the note (core bumps the node row for a move).
        let version = ns.get_node(&moved).await.unwrap().unwrap().version;
        ns.move_node(&moved, version, Some(&new_parent), InsertPosition::End)
            .await
            .unwrap();

        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        assert_eq!(
            node_writes(&requests),
            0,
            "the cloud's text is not overwritten: {requests:?}"
        );
        let new_edge = edge_id(&new_parent, &moved, "has_child");
        assert!(
            requests.iter().any(|(m, p, b)| m == "POST"
                && p.starts_with("/rest/v1/relationships")
                && b.contains(&new_edge)),
            "the move is pushed: {requests:?}"
        );
        let stale_edge = edge_id(&old_parent, &moved, "has_child");
        assert!(
            requests.iter().any(|(m, p, _)| m == "DELETE"
                && p.contains(&format!("id=eq.{stale_edge}"))
                && p.contains("sync_seq=eq.13")),
            "the old parent edge is retired under its guard: {requests:?}"
        );
        assert_eq!(
            local.calls.lock().unwrap().clone(),
            vec![(moved.clone(), LocalAction::ReplaceWithCloud)],
            "the device adopts the cloud's text"
        );
        assert!(journal.read_all().is_empty(), "nothing was lost");
    }

    /// Offline, this device moved the note, then a peer moved it elsewhere (the cloud's
    /// edge is newer than this device's move), then this device only REORDERED the note
    /// among its new siblings, which core stamps on the same edge. The reorder is no new
    /// evidence about the place: the peer's move stands, nothing is written over it.
    /// With `reorder` false the person did not reorder, the control that the move alone
    /// is older than the peer's.
    async fn sweep_after_move_peer_move_and_reorder(
        reorder: bool,
        saw_the_move: bool,
    ) -> (Vec<SeenRequest>, [String; 3]) {
        use nodespace_core::InsertPosition;

        let dir = tempfile::tempdir().unwrap();
        let (ns, ids, state_path) = merge_sweep_fixture(dir.path()).await;
        let [_old_parent, new_parent, moved] = ids.clone();
        // This device's move, then (a moment later) the peer's move reaches the cloud.
        let version = ns.get_node(&moved).await.unwrap().unwrap().version;
        ns.move_node(&moved, version, Some(&new_parent), InsertPosition::End)
            .await
            .unwrap();
        let moved_at = Utc::now();
        tokio::time::sleep(Duration::from_millis(30)).await;
        let peer_move_at = Utc::now();
        tokio::time::sleep(Duration::from_millis(30)).await;
        let (base, seen) = spawn_scripted_cloud(merge_sweep_cloud(
            "cloud text",
            "peer-parent",
            &peer_move_at.to_rfc3339(),
        ))
        .await;
        let (ctx, sync_state) = scripted_sweep_ctx(&base, ns.clone(), state_path);
        mark_merge_base(&sync_state, &ns, &ids).await;
        if saw_the_move {
            let mut st = sync_state.lock().await;
            st.note_local_parent_edge(&moved, &new_parent, false, moved_at);
        }
        if reorder {
            // The reorder among the new parent's children (a write to the same edge).
            let version = ns.get_node(&moved).await.unwrap().unwrap().version;
            ns.move_node(&moved, version, Some(&new_parent), InsertPosition::End)
                .await
                .unwrap();
            if saw_the_move {
                let mut st = sync_state.lock().await;
                st.note_local_parent_edge(&moved, &new_parent, false, Utc::now());
            }
        }

        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();
        let requests = seen.lock().unwrap().clone();
        drop(dir);
        (requests, ids)
    }

    fn rewrote_the_cloud_parent_edge(requests: &[SeenRequest]) -> bool {
        requests.iter().any(|(m, p, _)| {
            (m == "POST" || m == "DELETE") && p.starts_with("/rest/v1/relationships")
        })
    }

    #[tokio::test]
    async fn push_sweep_leaves_a_peers_newer_move_after_a_local_reorder() {
        let (requests, _) = sweep_after_move_peer_move_and_reorder(true, true).await;
        assert!(
            !rewrote_the_cloud_parent_edge(&requests),
            "the reorder is no move: the peer's edge stands: {requests:?}"
        );
    }

    /// The control: without the reorder the peer's later move already wins, so the test
    /// above fails because of the reorder alone.
    #[tokio::test]
    async fn push_sweep_leaves_a_peers_newer_move_without_a_reorder() {
        let (requests, _) = sweep_after_move_peer_move_and_reorder(false, true).await;
        assert!(!rewrote_the_cloud_parent_edge(&requests), "{requests:?}");
    }

    /// A move this device never saw recorded (made while the sync was not running) falls
    /// back to the edge's own time, as before: a newer local edge write wins.
    #[tokio::test]
    async fn push_sweep_without_a_recorded_move_uses_the_edge_time() {
        let (requests, _) = sweep_after_move_peer_move_and_reorder(true, false).await;
        assert!(
            rewrote_the_cloud_parent_edge(&requests),
            "no record of the move: the edge's time decides: {requests:?}"
        );
    }

    /// This device edited the text; another device only moved the note (the cloud
    /// still holds the synced text, under a newer parent edge): the text is pushed
    /// onto the cloud row and the other device's move is left exactly as it is.
    #[tokio::test]
    async fn push_sweep_pushes_a_text_edit_and_leaves_a_newer_move_elsewhere() {
        use nodespace_core::NodeUpdate;
        use nodespace_sync::push::supabase::edge_id;

        let dir = tempfile::tempdir().unwrap();
        let (ns, ids, state_path) = merge_sweep_fixture(dir.path()).await;
        let [old_parent, new_parent, moved] = ids.clone();
        // The cloud row is the LATER write, so the clock alone would pick it.
        let (base, seen) = spawn_scripted_cloud(merge_sweep_cloud(
            "base text",
            &new_parent,
            "2099-01-01T00:00:00Z",
        ))
        .await;
        let (mut ctx, sync_state) = scripted_sweep_ctx(&base, ns.clone(), state_path);
        mark_merge_base(&sync_state, &ns, &ids).await;
        let (journal, local) = sweep_with_conflicts(&mut ctx, dir.path());
        let version = ns.get_node(&moved).await.unwrap().unwrap().version;
        ns.update_node(
            &moved,
            version,
            NodeUpdate {
                content: Some("my edit".to_string()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        let patch = requests
            .iter()
            .find(|(m, p, _)| m == "PATCH" && p.contains(&format!("id=eq.{moved}")))
            .unwrap_or_else(|| panic!("the edit is pushed: {requests:?}"));
        assert!(
            patch.1.contains("version=eq.5"),
            "rebased onto the cloud row: {patch:?}"
        );
        assert!(patch.2.contains("my edit"), "{patch:?}");
        let own_old_edge = edge_id(&old_parent, &moved, "has_child");
        // The sweep's insert of the row (with its link) is answered "already there" and
        // writes nothing, the link included; no other write may carry the old link.
        assert!(
            !requests.iter().any(|(m, p, b)| (m == "POST"
                && !p.starts_with("/rest/v1/rpc/insert_node_with_parent")
                && b.contains(&own_old_edge))
                || (m == "DELETE" && p.starts_with("/rest/v1/relationships"))),
            "the other device's move is not undone: {requests:?}"
        );
        assert!(local.calls.lock().unwrap().is_empty());
        assert!(journal.read_all().is_empty());
    }

    /// A cloud holding `base text` at v5 whose PATCH of the node matches no row. With
    /// `moves_on` the row is at v6 from the first PATCH on (a peer wrote in between);
    /// otherwise it stays at v5 (the database refused the write).
    fn cloud_that_matches_no_row_on_patch(moves_on: bool) -> Arc<CloudScript> {
        let patched = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let probe = |version: u32| {
            format!(
                r#"[{{"content":"base text","properties":{{"text":{{}}}},"node_type":"text","lifecycle_status":"active","version":{version},"modified_at":"2020-01-01T00:00:00Z","is_deleted":false,"relationships":[]}}]"#
            )
        };
        Arc::new(move |method, path| match method {
            "POST"
                if path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                    || path == "/rest/v1/nodes"
                    || path.starts_with("/rest/v1/rpc/insert_node_with_parent") =>
            {
                (409, DUPLICATE_PK.to_string())
            }
            "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
            "GET" if path.starts_with("/rest/v1/relationships") => (200, "[]".to_string()),
            "GET" => {
                let moved = moves_on && patched.load(std::sync::atomic::Ordering::SeqCst);
                (200, probe(if moved { 6 } else { 5 }))
            }
            "PATCH" => {
                patched.store(true, std::sync::atomic::Ordering::SeqCst);
                (200, "[]".to_string())
            }
            _ => (500, format!("unexpected {method} {path}")),
        })
    }

    async fn sweep_with_an_edit_the_cloud_matches_no_row_for(
        moves_on: bool,
    ) -> (
        bool,
        Vec<SeenRequest>,
        Arc<ConflictJournal>,
        Arc<RecordingLocal>,
        tempfile::TempDir,
    ) {
        use nodespace_core::NodeUpdate;

        let dir = tempfile::tempdir().unwrap();
        let (ns, ids, state_path) = merge_sweep_fixture(dir.path()).await;
        let moved = ids[2].clone();
        let (base, seen) = spawn_scripted_cloud(cloud_that_matches_no_row_on_patch(moves_on)).await;
        let (mut ctx, sync_state) = scripted_sweep_ctx(&base, ns.clone(), state_path);
        mark_merge_base(&sync_state, &ns, &ids).await;
        let (journal, local) = sweep_with_conflicts(&mut ctx, dir.path());
        let version = ns.get_node(&moved).await.unwrap().unwrap().version;
        ns.update_node(
            &moved,
            version,
            NodeUpdate {
                content: Some("my edit".to_string()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let retry = ctx
            .push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();
        let requests = seen.lock().unwrap().clone();
        (retry, requests, journal, local, dir)
    }

    /// The database refuses this device's write of a row that did not move (a member
    /// renaming a collection another person created): the edit is journaled `rls`, the
    /// cloud's version replaces the local one, and nothing is left to retry.
    #[tokio::test]
    async fn push_sweep_journals_and_replaces_an_edit_the_database_refused() {
        let (retry, requests, journal, local, _dir) =
            sweep_with_an_edit_the_cloud_matches_no_row_for(false).await;

        assert_eq!(node_writes(&requests), 1, "{requests:?}");
        let recorded = journal.read_all();
        assert_eq!(recorded.len(), 1, "{recorded:?}");
        assert_eq!(recorded[0].cause, ConflictCause::Rls);
        assert_eq!(recorded[0].losing_content.as_deref(), Some("my edit"));
        assert_eq!(local.calls.lock().unwrap().len(), 1);
        assert_eq!(
            local.calls.lock().unwrap()[0].1,
            LocalAction::ReplaceWithCloud
        );
        assert!(!retry, "the refusal is settled, not retried for ever");
    }

    /// A write that matched no row because a peer wrote in between is not a refusal:
    /// nothing is journaled or replaced, and a new sweep is scheduled to decide again.
    #[tokio::test]
    async fn push_sweep_retries_an_edit_that_missed_because_the_cloud_moved() {
        let (retry, _requests, journal, local, _dir) =
            sweep_with_an_edit_the_cloud_matches_no_row_for(true).await;

        assert!(journal.read_all().is_empty());
        assert!(local.calls.lock().unwrap().is_empty());
        assert!(retry, "the node stays owed and a retry is scheduled");
    }

    /// A cloud that serves `before` until a parent edge is deleted, `after` from then on:
    /// the cloud reflecting a move that was pushed.
    fn cloud_that_follows_a_move(
        before: Arc<CloudScript>,
        after: Arc<CloudScript>,
    ) -> Arc<CloudScript> {
        let moved = Arc::new(std::sync::atomic::AtomicBool::new(false));
        Arc::new(move |method, path| {
            if method == "DELETE" && path.starts_with("/rest/v1/relationships") {
                moved.store(true, std::sync::atomic::Ordering::SeqCst);
            }
            if moved.load(std::sync::atomic::Ordering::SeqCst) {
                after(method, path)
            } else {
                before(method, path)
            }
        })
    }

    /// One sweep over a note this device moved and a pull then landed the cloud's text
    /// over, flagged `pending_move`. With `cloud_follows` the cloud shows the new
    /// parent once the old edge is deleted. Returns the requests served and whether the
    /// flag is still set.
    async fn sweep_over_a_landed_move(
        cloud_follows: bool,
    ) -> (Vec<SeenRequest>, bool, [String; 3], bool, bool) {
        sweep_over_an_owed_move(cloud_follows, OwedEdge::Landed, false).await
    }

    /// How the note came to be flagged `pending_move`.
    #[derive(Clone, Copy)]
    enum OwedEdge {
        /// A pull landed the cloud's text over the unpushed move.
        Landed,
        /// The live push of the move's parent edge failed (the node row was acknowledged).
        LivePushFailed,
    }

    /// [`sweep_over_a_landed_move`] for either way of being flagged. With `settled` the
    /// note was already settled by an earlier sweep of this connection at its current
    /// version (the state a first, failed attempt leaves).
    async fn sweep_over_an_owed_move(
        cloud_follows: bool,
        how: OwedEdge,
        settled: bool,
    ) -> (Vec<SeenRequest>, bool, [String; 3], bool, bool) {
        use nodespace_core::InsertPosition;

        let dir = tempfile::tempdir().unwrap();
        let (ns, ids, state_path) = merge_sweep_fixture(dir.path()).await;
        let [old_parent, new_parent, moved] = ids.clone();
        // The cloud holds the text this device landed, under the OLD parent.
        let before = merge_sweep_cloud("base text", &old_parent, "2020-01-01T00:00:00Z");
        let after = merge_sweep_cloud("base text", &new_parent, "2099-01-01T00:00:00Z");
        let script = if cloud_follows {
            cloud_that_follows_a_move(before, after)
        } else {
            before
        };
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) = scripted_sweep_ctx(&base, ns.clone(), state_path);
        let version = ns.get_node(&moved).await.unwrap().unwrap().version;
        ns.move_node(&moved, version, Some(&new_parent), InsertPosition::End)
            .await
            .unwrap();
        let local_version = ns.get_node(&moved).await.unwrap().unwrap().version as u64;
        {
            // As after the landing: everything marked synced at the local version, the
            // flag the only thing that says the move was never pushed.
            let mut st = sync_state.lock().await;
            for id in &ids {
                st.mark_synced(id, local_version + 5);
                st.confirm_local(id, local_version);
            }
            st.mark_converged(&moved, local_version);
            // The old parent edge is one this device holds from the cloud.
            st.record_edge_endpoints(
                &nodespace_sync::push::supabase::edge_id(&old_parent, &moved, "has_child"),
                &old_parent,
                &moved,
            );
            match how {
                OwedEdge::Landed => st.mark_synced_landed(&moved, local_version, local_version + 2),
                OwedEdge::LivePushFailed => st.mark_pending_move(&moved),
            }
            assert!(st.has_pending_move(&moved));
            st.save().unwrap();
        }
        if settled {
            ctx.settled_at_local_version
                .lock()
                .await
                .insert(moved.clone(), local_version);
        }

        let retry = ctx
            .push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        let (flagged, old_edge_held) = {
            let st = sync_state.lock().await;
            (
                st.has_pending_move(&moved),
                st.edge_endpoints(&nodespace_sync::push::supabase::edge_id(
                    &old_parent,
                    &moved,
                    "has_child",
                ))
                .is_some(),
            )
        };
        drop(dir);
        (requests, flagged, ids, old_edge_held, retry)
    }

    /// A pull landed the cloud's text over a note this device had moved (the cloud was
    /// several versions ahead, so the landing left the note looking synced). The note is
    /// flagged, so the sweep still visits it: the move is pushed (new parent edge in,
    /// stamped with when the move was made, the old one retired) and, once the cloud
    /// shows the new parent, the flag goes.
    #[tokio::test]
    async fn push_sweep_pushes_a_move_a_pull_landed_over() {
        use nodespace_sync::push::supabase::edge_id;

        let (requests, flagged, [old_parent, new_parent, moved], old_edge_held, _) =
            sweep_over_a_landed_move(true).await;

        let new_edge = edge_id(&new_parent, &moved, "has_child");
        let pushed = requests
            .iter()
            .find(|(m, p, b)| {
                m == "POST" && p.starts_with("/rest/v1/relationships") && b.contains(&new_edge)
            })
            .unwrap_or_else(|| panic!("the move is pushed: {requests:?}"));
        assert!(
            pushed.2.contains("moved_at"),
            "the edge says when the move was made: {pushed:?}"
        );
        let stale_edge = edge_id(&old_parent, &moved, "has_child");
        assert!(
            requests
                .iter()
                .any(|(m, p, _)| m == "DELETE" && p.contains(&format!("id=eq.{stale_edge}"))),
            "the old parent edge is retired: {requests:?}"
        );
        assert!(!flagged, "the flag goes once the cloud shows the parent");
        assert!(
            !old_edge_held,
            "the retired edge is no longer one this device holds"
        );
    }

    /// The live push of a move's parent edge failed while the node row was acknowledged
    /// (the cloud refuses only relationship writes): nothing about the note's version
    /// says it is unsent. The owed-edge record makes the sweep visit it, send the new
    /// parent edge and retire the old one, and the record goes once the cloud shows the
    /// parent.
    #[tokio::test]
    async fn push_sweep_sends_a_move_whose_live_edge_push_failed() {
        use nodespace_sync::push::supabase::edge_id;

        let (requests, flagged, [old_parent, new_parent, moved], _held, _) =
            sweep_over_an_owed_move(true, OwedEdge::LivePushFailed, false).await;

        let new_edge = edge_id(&new_parent, &moved, "has_child");
        assert!(
            requests.iter().any(|(m, p, b)| m == "POST"
                && p.starts_with("/rest/v1/relationships")
                && b.contains(&new_edge)),
            "the move is sent: {requests:?}"
        );
        let stale_edge = edge_id(&old_parent, &moved, "has_child");
        assert!(
            requests
                .iter()
                .any(|(m, p, _)| m == "DELETE" && p.contains(&format!("id=eq.{stale_edge}"))),
            "the old parent edge is retired: {requests:?}"
        );
        assert!(!flagged, "the record goes once the cloud shows the parent");
    }

    /// A note taken out of its parent (made a root) whose live edge delete failed: no
    /// parent is left to sweep the children of, so only the owed record makes the sweep
    /// look at the note and retire the cloud's parent edge.
    #[tokio::test]
    async fn push_sweep_retires_the_cloud_parent_of_a_note_made_a_root_while_offline() {
        use nodespace_core::InsertPosition;
        use nodespace_sync::push::supabase::edge_id;

        let dir = tempfile::tempdir().unwrap();
        let (ns, ids, state_path) = merge_sweep_fixture(dir.path()).await;
        let [old_parent, _new_parent, moved] = ids.clone();
        let before = merge_sweep_cloud("base text", &old_parent, "2020-01-01T00:00:00Z");
        let rootless = r#"[{"content":"base text","properties":{"text":{}},"node_type":"text","lifecycle_status":"active","version":5,"modified_at":"2026-12-01T00:00:00Z","is_deleted":false,"relationships":[]}]"#;
        let after: Arc<CloudScript> = Arc::new(move |method, path| match method {
            "DELETE" => (200, r#"[{"id":"deleted"}]"#.to_string()),
            "GET" if path.starts_with("/rest/v1/relationships") => (200, "[]".to_string()),
            "GET" => (200, rootless.to_string()),
            _ => (500, format!("unexpected {method} {path}")),
        });
        let (base, seen) = spawn_scripted_cloud(cloud_that_follows_a_move(before, after)).await;
        let (ctx, sync_state) = scripted_sweep_ctx(&base, ns.clone(), state_path);
        mark_seeded_roots_synced(&ns, &sync_state).await;
        let version = ns.get_node(&moved).await.unwrap().unwrap().version;
        ns.move_node(&moved, version, None, InsertPosition::End)
            .await
            .unwrap();
        let local_version = ns.get_node(&moved).await.unwrap().unwrap().version as u64;
        {
            let mut st = sync_state.lock().await;
            for id in &ids {
                st.mark_synced(id, local_version + 5);
                st.confirm_local(id, local_version);
            }
            st.mark_converged(&moved, local_version);
            st.record_edge_endpoints(
                &edge_id(&old_parent, &moved, "has_child"),
                &old_parent,
                &moved,
            );
            st.mark_pending_move(&moved);
            st.save().unwrap();
        }

        let retry = ctx
            .push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        let stale_edge = edge_id(&old_parent, &moved, "has_child");
        assert!(
            requests
                .iter()
                .any(|(m, p, _)| m == "DELETE" && p.contains(&format!("id=eq.{stale_edge}"))),
            "the cloud's parent edge is retired: {requests:?}"
        );
        assert!(!sync_state.lock().await.has_pending_move(&moved));
        assert!(!retry);
    }

    /// A note taken to the top level whose parent the cloud still shows after the delete
    /// answered: the owed record stays and another attempt is asked for.
    #[tokio::test]
    async fn push_sweep_asks_for_another_attempt_while_the_cloud_still_shows_the_old_parent() {
        use nodespace_core::InsertPosition;

        let dir = tempfile::tempdir().unwrap();
        let (ns, ids, state_path) = merge_sweep_fixture(dir.path()).await;
        let [old_parent, _new_parent, moved] = ids.clone();
        // Every answer, the delete's included, is the cloud as it was: the old parent.
        let (base, _seen) = spawn_scripted_cloud(merge_sweep_cloud(
            "base text",
            &old_parent,
            "2020-01-01T00:00:00Z",
        ))
        .await;
        let (ctx, sync_state) = scripted_sweep_ctx(&base, ns.clone(), state_path);
        mark_merge_base(&sync_state, &ns, &ids).await;
        sync_state.lock().await.record_edge_endpoints(
            &nodespace_sync::push::supabase::edge_id(&old_parent, &moved, "has_child"),
            &old_parent,
            &moved,
        );
        let version = ns.get_node(&moved).await.unwrap().unwrap().version;
        ns.move_node(&moved, version, None, InsertPosition::End)
            .await
            .unwrap();
        sync_state.lock().await.mark_pending_move(&moved);

        let retry = ctx
            .push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert!(sync_state.lock().await.has_pending_move(&moved));
        assert!(retry);
    }

    /// The parent's row is not in the cloud (a foreign-key refusal of the edge): a retry
    /// cannot change that, so the owed record does not keep the retry timer running.
    #[tokio::test]
    async fn push_sweep_does_not_wait_for_an_owed_edge_whose_parent_is_not_in_the_cloud() {
        use nodespace_core::InsertPosition;

        let dir = tempfile::tempdir().unwrap();
        let (ns, ids, state_path) = merge_sweep_fixture(dir.path()).await;
        let [old_parent, new_parent, moved] = ids.clone();
        let probe = merge_sweep_cloud("base text", &old_parent, "2020-01-01T00:00:00Z");
        let script: Arc<CloudScript> = Arc::new(move |method, path| {
            if method == "POST" && path.starts_with("/rest/v1/relationships") {
                (409, FK_IN_NODE.to_string())
            } else {
                probe(method, path)
            }
        });
        let (base, _seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) = scripted_sweep_ctx(&base, ns.clone(), state_path);
        mark_merge_base(&sync_state, &ns, &ids).await;
        let version = ns.get_node(&moved).await.unwrap().unwrap().version;
        ns.move_node(&moved, version, Some(&new_parent), InsertPosition::End)
            .await
            .unwrap();
        sync_state.lock().await.mark_pending_move(&moved);

        let retry = ctx
            .push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert!(sync_state.lock().await.has_pending_move(&moved));
        assert!(!retry, "a foreign-key refusal is not waited for");
    }

    /// The person moves the note again while the pass is verifying the first move: the
    /// record then belongs to the second move (its failed push found the flag already set
    /// and could not flag it again), so verifying the first must not clear it.
    #[tokio::test]
    async fn the_owed_record_is_kept_for_a_note_moved_again_during_the_pass() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, ids, state_path) = merge_sweep_fixture(dir.path()).await;
        let [old_parent, new_parent, moved] = ids.clone();
        let (base, _seen) = spawn_scripted_cloud(merge_sweep_cloud(
            "base text",
            &old_parent,
            "2020-01-01T00:00:00Z",
        ))
        .await;
        let (ctx, sync_state) = scripted_sweep_ctx(&base, ns.clone(), state_path);
        mark_merge_base(&sync_state, &ns, &ids).await;
        sync_state.lock().await.mark_pending_move(&moved);

        // The note is under `old_parent` locally; the pass verified `new_parent`.
        ctx.clear_owed_edges(std::slice::from_ref(&moved), Some(&new_parent))
            .await;
        assert!(sync_state.lock().await.has_pending_move(&moved));

        ctx.clear_owed_edges(std::slice::from_ref(&moved), Some(&old_parent))
            .await;
        assert!(!sync_state.lock().await.has_pending_move(&moved));
    }

    /// An earlier sweep of the same connection already settled the note at its current
    /// version (its edge push failed again): the owed edge still brings it back.
    #[tokio::test]
    async fn push_sweep_offers_an_owed_edge_again_although_the_note_was_settled() {
        let (requests, flagged, _ids, _held, _) =
            sweep_over_an_owed_move(true, OwedEdge::LivePushFailed, true).await;

        assert!(
            requests
                .iter()
                .any(|(m, p, _)| m == "POST" && p.starts_with("/rest/v1/relationships")),
            "the edge is sent: {requests:?}"
        );
        assert!(!flagged);
    }

    /// While the cloud does not show the parent yet the record stays, and the sweep asks
    /// for another attempt on the retry timer (a fault inside the move repair is not an
    /// error of its own).
    #[tokio::test]
    async fn push_sweep_asks_for_another_attempt_while_an_edge_is_owed() {
        let (_requests, flagged, _ids, _held, retry) =
            sweep_over_an_owed_move(false, OwedEdge::LivePushFailed, false).await;

        assert!(flagged);
        assert!(retry, "the retry timer is asked for");
    }

    /// The edge pass answers "done" for an edge it declined or could not finish too, so
    /// the flag is only cleared when the cloud itself shows the parent: here it still
    /// shows the old one.
    #[tokio::test]
    async fn push_sweep_keeps_the_pending_flag_until_the_cloud_shows_the_parent() {
        let (_requests, flagged, _ids, _held, _) = sweep_over_a_landed_move(false).await;

        assert!(flagged);
    }

    /// The cloud moved the note and this device did not: the parent edge it holds is the
    /// one the cloud gave it, and its local time is later than the cloud's edge (a
    /// reorder or applying it bumps the time). That is no move made here: the other
    /// device's edge is neither retired nor replaced and no lost move is journaled.
    #[tokio::test]
    async fn push_sweep_leaves_another_devices_move_alone_when_its_own_edge_came_from_the_cloud() {
        use nodespace_sync::push::supabase::edge_id;

        let dir = tempfile::tempdir().unwrap();
        let (ns, ids, state_path) = merge_sweep_fixture(dir.path()).await;
        let [old_parent, new_parent, moved] = ids.clone();
        // Another device moved the note under `new_parent` (a newer edge); this device
        // still has it under `old_parent`, an edge the cloud gave it.
        let (base, seen) = spawn_scripted_cloud(merge_sweep_cloud(
            "base text",
            &new_parent,
            "2020-01-01T00:00:00Z",
        ))
        .await;
        let (mut ctx, sync_state) = scripted_sweep_ctx(&base, ns.clone(), state_path);
        mark_merge_base(&sync_state, &ns, &ids).await;
        sync_state.lock().await.record_edge_endpoints(
            &edge_id(&old_parent, &moved, "has_child"),
            &old_parent,
            &moved,
        );
        let (journal, _local) = sweep_with_conflicts(&mut ctx, dir.path());
        // The local edge's time is LATER than the cloud edge's (it was reordered here),
        // and the note's version moved.
        let version = ns.get_node(&moved).await.unwrap().unwrap().version;
        ns.move_node(
            &moved,
            version,
            Some(&old_parent),
            nodespace_core::InsertPosition::Beginning,
        )
        .await
        .unwrap();

        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        assert!(
            !requests
                .iter()
                .any(|(m, p, _)| (m == "POST" || m == "DELETE")
                    && p.starts_with("/rest/v1/relationships")),
            "the other device's parent edge is left as it is: {requests:?}"
        );
        assert!(journal.read_all().is_empty());
    }

    /// The text matches, this device's move is the newer, but retiring the old parent
    /// edge fails: the move is only half done, so the node is NOT recorded as converged
    /// (the stale-edge backstop must keep a chance to retire the duplicate).
    #[tokio::test]
    async fn push_sweep_keeps_a_node_unsettled_when_its_move_did_not_finish() {
        use nodespace_core::InsertPosition;

        let dir = tempfile::tempdir().unwrap();
        let (ns, ids, state_path) = merge_sweep_fixture(dir.path()).await;
        let [old_parent, new_parent, moved] = ids.clone();
        let probe = merge_sweep_cloud("base text", &old_parent, "2020-01-01T00:00:00Z");
        let script: Arc<CloudScript> = Arc::new(move |method, path| {
            if method == "DELETE" && path.starts_with("/rest/v1/relationships") {
                (500, r#"{"message":"internal error"}"#.to_string())
            } else {
                probe(method, path)
            }
        });
        let (base, _seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) = scripted_sweep_ctx(&base, ns.clone(), state_path);
        mark_merge_base(&sync_state, &ns, &ids).await;
        let version = ns.get_node(&moved).await.unwrap().unwrap().version;
        ns.move_node(&moved, version, Some(&new_parent), InsertPosition::End)
            .await
            .unwrap();
        let local_version = ns.get_node(&moved).await.unwrap().unwrap().version as u64;

        let retry = ctx
            .push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let st = sync_state.lock().await;
        assert_eq!(
            st.get_node_state(&moved).map(|s| s.converged_local_version),
            Some(0),
            "not recorded as converged while the stale edge may remain"
        );
        assert_eq!(
            st.find_unsynced_nodes(&HashMap::from([(moved.clone(), local_version)])),
            vec![moved.clone()]
        );
        assert!(st.has_pending_move(&moved), "the unfinished move is owed");
        assert!(retry, "and the retry timer is asked for");
    }

    /// The cloud answers the move's new parent edge with a 5xx. The move repair reports
    /// only "not done": the note must still be owed and another attempt asked for, and
    /// the cloud's parent edge must not be touched.
    #[tokio::test]
    async fn push_sweep_owes_a_move_whose_repair_hit_a_fault() {
        use nodespace_core::InsertPosition;

        let dir = tempfile::tempdir().unwrap();
        let (ns, ids, state_path) = merge_sweep_fixture(dir.path()).await;
        let [old_parent, new_parent, moved] = ids.clone();
        let probe = merge_sweep_cloud("base text", &old_parent, "2020-01-01T00:00:00Z");
        let script: Arc<CloudScript> = Arc::new(move |method, path| {
            if method == "POST" && path.starts_with("/rest/v1/relationships") {
                (503, r#"{"message":"unavailable"}"#.to_string())
            } else {
                probe(method, path)
            }
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) = scripted_sweep_ctx(&base, ns.clone(), state_path);
        mark_merge_base(&sync_state, &ns, &ids).await;
        let version = ns.get_node(&moved).await.unwrap().unwrap().version;
        ns.move_node(&moved, version, Some(&new_parent), InsertPosition::End)
            .await
            .unwrap();

        let retry = ctx
            .push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert!(sync_state.lock().await.has_pending_move(&moved));
        assert!(retry, "a retry is asked for");
        assert!(
            !seen.lock().unwrap().iter().any(|(m, _, _)| m == "DELETE"),
            "the cloud's parent edge is left alone"
        );
    }

    /// Both devices moved the note and its text is the same: the cloud's edge is the
    /// newer one, so it stands, and the move made here that lost is journaled with
    /// where it put the note and where it ended. Nothing is written to the cloud.
    #[tokio::test]
    async fn push_sweep_journals_a_move_that_lost_to_a_newer_move() {
        use nodespace_core::InsertPosition;

        let dir = tempfile::tempdir().unwrap();
        let (ns, ids, state_path) = merge_sweep_fixture(dir.path()).await;
        let [old_parent, new_parent, moved] = ids.clone();
        let (base, seen) = spawn_scripted_cloud(merge_sweep_cloud(
            "base text",
            &old_parent,
            "2099-01-01T00:00:00Z",
        ))
        .await;
        let (mut ctx, sync_state) = scripted_sweep_ctx(&base, ns.clone(), state_path);
        mark_merge_base(&sync_state, &ns, &ids).await;
        let (journal, _local) = sweep_with_conflicts(&mut ctx, dir.path());
        let version = ns.get_node(&moved).await.unwrap().unwrap().version;
        ns.move_node(&moved, version, Some(&new_parent), InsertPosition::End)
            .await
            .unwrap();

        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        assert_eq!(node_writes(&requests), 0, "{requests:?}");
        assert!(
            !requests
                .iter()
                .any(|(m, p, _)| (m == "POST" || m == "DELETE")
                    && p.starts_with("/rest/v1/relationships")),
            "the newer cloud move stands: {requests:?}"
        );
        let recorded = journal.read_all();
        assert_eq!(recorded.len(), 1, "{recorded:?}");
        assert_eq!(recorded[0].node_id, moved);
        assert_eq!(
            recorded[0].losing_parent_id.as_deref(),
            Some(new_parent.as_str())
        );
        assert_eq!(
            recorded[0].winning_parent_id.as_deref(),
            Some(old_parent.as_str())
        );
    }

    /// The membership sweep honors the same consent gate, and once enabled it
    /// enumerates a node's SECONDARY collection memberships and pushes them — a
    /// membership that has no atomic carrier would otherwise never reach cloud.
    #[tokio::test]
    async fn membership_sweep_gated_then_pushes_secondary_memberships() {
        use nodespace_core::{Node, SqliteStore};
        use std::sync::atomic::{AtomicBool, Ordering};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let connected = Arc::new(AtomicBool::new(false));
        let flag = connected.clone();
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                flag.store(true, Ordering::SeqCst);
                drop(socket);
            }
        });

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );

        // A content node member_of TWO collections → a genuine secondary membership
        // for the sweep to enumerate. (The store insert does not type-check the
        // target, so plain nodes stand in for the collections.)
        let coll_a = ns
            .create_node(Node::new("text".into(), "A".into(), serde_json::json!({})))
            .await
            .unwrap();
        let coll_b = ns
            .create_node(Node::new("text".into(), "B".into(), serde_json::json!({})))
            .await
            .unwrap();
        let doc = ns
            .create_node(Node::new(
                "text".into(),
                "doc".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        ns.store()
            .add_to_collection(&doc, &coll_a, &serde_json::json!({}))
            .await
            .unwrap();
        ns.store()
            .add_to_collection(&doc, &coll_b, &serde_json::json!({}))
            .await
            .unwrap();

        let writer = PostgrestWriter::new(
            PostgrestConfig::new(format!("http://{addr}"), "anon", "tenant_test").with_typed_wire(
                nodespace_sync::typed_wire::TypedWire::with_level(
                    nodespace_sync::typed_wire::REQUIRED_LEVEL,
                ),
            ),
            Arc::new(EchoGuard::new()),
        );
        let ctx = PushSweepContext {
            writer,
            node_service: ns.clone(),
            sync_state: Arc::new(Mutex::new(
                SyncStateManager::load(dir.path().join("state.json")).unwrap(),
            )),
            cloud_time: Arc::new(CloudTimeCache::new()),
            echo: Arc::new(EchoGuard::new()),
            collection: "c0000000-0000-0000-0000-000000000001".to_string(),
            catch_up: Arc::new(Notify::new()),
            poisoned: Arc::new(Mutex::new(HashMap::new())),
            swept_memberships: Default::default(),
            swept_mentions: Default::default(),
            edge_retry: Default::default(),
            settled_at_local_version: Default::default(),
            conflicts: None,
            chat_gate: ChatGate::by_type_only(),
            reconcile_backoff: Default::default(),
            refused_links_checked: Default::default(),
        };
        let cancel = CancellationToken::new();

        // Gated: sync disabled → no membership upload.
        ctx.push_unsynced_memberships_once("jwt", &cancel)
            .await
            .unwrap();
        assert!(
            !connected.load(Ordering::SeqCst),
            "gated: the membership sweep uploads nothing until opt-in"
        );

        // Enabled: the sweep enumerates the multi-membership edges and pushes them.
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        ctx.push_unsynced_memberships_once("jwt", &cancel)
            .await
            .unwrap();
        for _ in 0..100 {
            if connected.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            connected.load(Ordering::SeqCst),
            "once opted in, the membership sweep pushes the secondary membership"
        );
    }

    /// The cloud refuses a membership edge for a node that has a parent (`23514`, hint
    /// `root_only_membership`) and that answer is final: the sweep reports no retry and
    /// does not offer the edge again on the next pass.
    #[tokio::test]
    async fn the_membership_sweep_settles_a_root_only_refusal_instead_of_retrying() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        let mut ids = Vec::new();
        for name in ["A", "B", "doc"] {
            ids.push(
                ns.create_node(nodespace_core::Node::new(
                    "text".into(),
                    name.into(),
                    serde_json::json!({}),
                ))
                .await
                .unwrap(),
            );
        }
        for coll in &ids[..2] {
            ns.store()
                .add_to_collection(&ids[2], coll, &serde_json::json!({}))
                .await
                .unwrap();
        }
        let script: Arc<CloudScript> = Arc::new(|method, path| match method {
            "POST" if path.starts_with("/rest/v1/relationships") => (
                400,
                r#"{"code":"23514","hint":"root_only_membership","message":"no"}"#.to_string(),
            ),
            _ => (200, "[]".to_string()),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, _state) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let cancel = CancellationToken::new();

        let retry = ctx
            .push_unsynced_memberships_once("jwt", &cancel)
            .await
            .unwrap();
        let sent = seen.lock().unwrap().len();
        assert!(sent > 0, "the edge was offered once");
        assert!(!retry, "a final refusal asks for no retry");

        ctx.push_unsynced_memberships_once("jwt", &cancel)
            .await
            .unwrap();
        assert_eq!(
            seen.lock().unwrap().len(),
            sent,
            "the settled edge is not offered again"
        );
    }

    /// A device that synced before keeps a local row for the retired default collection and
    /// the notes' edges into it. The membership sweep never offers those edges: the cloud has
    /// no such row, so the push would fail (or re-create the row) forever. The note's other
    /// membership is still offered.
    #[tokio::test]
    async fn the_membership_sweep_never_offers_an_edge_into_the_retired_default_collection() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        let legacy = nodespace_sync::push::LEGACY_DEFAULT_COLLECTION_ID;
        ns.create_node(nodespace_core::Node::new_with_id(
            legacy.into(),
            "collection".into(),
            "Default Collection".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        let mut ids = Vec::new();
        for name in ["B", "doc"] {
            ids.push(
                ns.create_node(nodespace_core::Node::new(
                    "text".into(),
                    name.into(),
                    serde_json::json!({}),
                ))
                .await
                .unwrap(),
            );
        }
        for coll in [legacy, ids[0].as_str()] {
            ns.store()
                .add_to_collection(&ids[1], coll, &serde_json::json!({}))
                .await
                .unwrap();
        }
        let script: Arc<CloudScript> = Arc::new(|_, _| (201, String::new()));
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, _state) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));

        ctx.push_unsynced_memberships_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let posts: Vec<String> = seen
            .lock()
            .unwrap()
            .iter()
            .filter(|(m, p, _)| m == "POST" && p.starts_with("/rest/v1/relationships"))
            .map(|(_, _, body)| body.clone())
            .collect();
        assert_eq!(posts.len(), 1, "only the other membership: {posts:?}");
        assert!(posts[0].contains(&ids[0]), "{posts:?}");
        assert!(!posts[0].contains(legacy), "{posts:?}");
    }

    /// A person is a member by being on the roster, not by content: the membership sweeps
    /// skip the edges of a person, bound or not, and still offer a note's edge.
    #[tokio::test]
    async fn bound_and_unbound_person_member_filter() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            nodespace_core::SqliteStore::new(dir.path().join("db"))
                .await
                .unwrap(),
        );
        let ns = Arc::new(
            NodeService::new_with_extensions(
                &mut store,
                crate::sync_settings::daemon_extensions().data(),
            )
            .await
            .unwrap(),
        );
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        let make = |node_type: &str, content: &str| {
            let ns = ns.clone();
            let (node_type, content) = (node_type.to_string(), content.to_string());
            async move {
                ns.create_node(nodespace_core::Node::new(
                    node_type,
                    content,
                    serde_json::json!({}),
                ))
                .await
                .unwrap()
            }
        };
        let coll = make("collection", "Team").await;
        let person = make("person", "").await;
        let sync_person = make("person", "").await;
        let note = make("text", "doc").await;
        for member in [&person, &sync_person, &note] {
            ns.store()
                .add_to_collection(member, &coll, &serde_json::json!({}))
                .await
                .unwrap();
        }
        let script: Arc<CloudScript> = Arc::new(|_, _| (201, String::new()));
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, _state) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));

        ctx.push_unsynced_memberships_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let posts: Vec<String> = seen
            .lock()
            .unwrap()
            .iter()
            .filter(|(m, p, _)| m == "POST" && p.starts_with("/rest/v1/relationships"))
            .map(|(_, _, body)| body.clone())
            .collect();
        assert_eq!(posts.len(), 1, "only the note's edge: {posts:?}");
        assert!(posts[0].contains(&note), "{posts:?}");
        assert!(
            !posts[0].contains(&person) && !posts[0].contains(&sync_person),
            "{posts:?}"
        );
    }

    /// A root pushed unfiled whose only membership is a named collection has no edge
    /// from the insert; if the live event was dropped, the sweep sends it, and does not
    /// send it again once it is recorded as synced.
    #[tokio::test]
    async fn the_membership_sweep_sends_the_only_membership_of_an_unfiled_push() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        let mut ids = Vec::new();
        for name in ["X", "doc"] {
            ids.push(
                ns.create_node(nodespace_core::Node::new(
                    "text".into(),
                    name.into(),
                    serde_json::json!({}),
                ))
                .await
                .unwrap(),
            );
        }
        ns.store()
            .add_to_collection(&ids[1], &ids[0], &serde_json::json!({}))
            .await
            .unwrap();
        let script: Arc<CloudScript> = Arc::new(|_, _| (201, String::new()));
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, state) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let posts = |seen: &Arc<std::sync::Mutex<Vec<SeenRequest>>>| {
            seen.lock()
                .unwrap()
                .iter()
                .filter(|(m, p, _)| m == "POST" && p.starts_with("/rest/v1/relationships"))
                .count()
        };

        // Recorded as synced: nothing to send.
        state.lock().await.record_edge_endpoints(
            &nodespace_sync::push::postgrest::member_of_edge_id(&ids[0], &ids[1]),
            &ids[0],
            &ids[1],
        );
        ctx.push_unsynced_memberships_once("jwt", &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(posts(&seen), 0);

        // Not recorded (the live event was dropped): the sweep sends it.
        state.lock().await.forget_edge_endpoints(
            &nodespace_sync::push::postgrest::member_of_edge_id(&ids[0], &ids[1]),
        );
        ctx.push_unsynced_memberships_once("jwt", &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(posts(&seen), 1);
    }

    // ── AI chats in the sweeps (ADR-085 §3) ───────────────────────────────────────

    const CHAT_ID: &str = "cccccccc-0000-0000-0000-000000000001";
    const CHAT_MSG: &str = "cccccccc-0000-0000-0000-000000000002";
    const CHAT_NOTE: &str = "cccccccc-0000-0000-0000-000000000003";
    const ORDINARY_PAGE: &str = "bbbbbbbb-0000-0000-0000-000000000001";
    const ORDINARY_NOTE: &str = "bbbbbbbb-0000-0000-0000-000000000002";

    /// A local store with sync opted in, an ordinary page holding a note, and a native
    /// chat (filed under the page) holding a message and a note.
    async fn local_graph_with_a_chat(dir: &std::path::Path) -> Arc<NodeService> {
        use nodespace_core::{CreateNodeParams, InsertPositionOwned, SqliteStore};

        let mut store = Arc::new(
            SqliteStore::new(dir.join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        for (id, ty, content, parent) in [
            (ORDINARY_PAGE, "text", "A page", None),
            (
                ORDINARY_NOTE,
                "text",
                "an ordinary note",
                Some(ORDINARY_PAGE),
            ),
            (
                CHAT_ID,
                "ai-chat-native",
                "Private plans",
                Some(ORDINARY_PAGE),
            ),
            (
                CHAT_MSG,
                "ai-chat-message",
                "a private message",
                Some(CHAT_ID),
            ),
            (CHAT_NOTE, "text", "filed under the chat", Some(CHAT_ID)),
        ] {
            ns.create_node_with_parent(CreateNodeParams {
                id: Some(id.to_string()),
                node_type: ty.to_string(),
                content: content.to_string(),
                parent_id: parent.map(str::to_string),
                position: InsertPositionOwned::End,
                properties: if ty == "ai-chat-native" {
                    serde_json::json!({ "agent": "nodespace" })
                } else {
                    serde_json::json!({})
                },
                lifecycle_status: None,
            })
            .await
            .unwrap();
        }
        ns
    }

    fn accepting_cloud() -> Arc<CloudScript> {
        Arc::new(|method, path| match method {
            "POST" if path.starts_with("/rest/v1/rpc/insert_node_with_member_of") => {
                (201, String::new())
            }
            "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
            _ => (200, "[]".to_string()),
        })
    }

    fn mentions_a_chat(requests: &[SeenRequest]) -> Vec<String> {
        requests
            .iter()
            .filter(|(_, path, body)| {
                [
                    CHAT_ID,
                    CHAT_MSG,
                    CHAT_NOTE,
                    "Private plans",
                    "private message",
                ]
                .iter()
                .any(|needle| path.contains(needle) || body.contains(needle))
            })
            .map(|(m, p, _)| format!("{m} {p}"))
            .collect()
    }

    /// A gate over a fresh setting cell for `ns`, switched on or left off.
    fn gate_for(ns: &Arc<NodeService>, on: bool) -> ChatGate {
        let setting = nodespace_sync::chat_policy::ChatSyncSetting::unknown();
        setting.set_read(Some(on));
        if on {
            admit_the_chats(&setting);
        }
        ChatGate::new(setting, ns.clone())
    }

    const PRIVATE_COLLECTION: &str = "eeeeeeee-0000-0000-0000-00000000000a";

    /// The state an ON setting needs before a chat is admitted: the private collection
    /// is known and the chat graph was created in this database.
    fn admit_the_chats(setting: &nodespace_sync::chat_policy::ChatSyncSetting) {
        setting.set_private_collection(Some(PRIVATE_COLLECTION));
        for id in [CHAT_ID, CHAT_MSG, CHAT_NOTE] {
            setting.record_created_here(id);
        }
    }

    /// Run the connect-heal sweep over the chat graph with the sweep's own gate and the
    /// writer's gate set independently, so each layer can be shown to hold alone.
    async fn sweep_with_gates(
        sweep_gate_on: bool,
        writer_gate_on: bool,
    ) -> (Vec<SeenRequest>, Arc<Mutex<SyncStateManager>>) {
        let dir = tempfile::tempdir().unwrap();
        let ns = local_graph_with_a_chat(dir.path()).await;
        let (base, seen) = spawn_scripted_cloud(accepting_cloud()).await;
        let (mut ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        ctx.writer = ctx
            .writer
            .clone()
            .with_chat_gate(gate_for(&ns, writer_gate_on));
        ctx.chat_gate = gate_for(&ns, sweep_gate_on);
        ctx.writer
            .typed_wire()
            .set_level(nodespace_sync::typed_wire::REQUIRED_LEVEL);
        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();
        let requests = seen.lock().unwrap().clone();
        // The temp dir (and the store in it) must outlive the sweep, not the asserts.
        drop(dir);
        (requests, sync_state)
    }

    /// The connect-heal sweep (the first-sync path: every node is unsynced) sends the
    /// ordinary graph and not one request that names a chat, its message, a note filed
    /// under it, or an edge touching any of them.
    #[tokio::test]
    async fn the_sweep_never_sends_a_chat_or_anything_under_it() {
        let (requests, sync_state) = sweep_with_gates(false, false).await;
        assert_eq!(
            mentions_a_chat(&requests),
            Vec::<String>::new(),
            "nothing about a chat reaches the cloud"
        );
        assert!(
            requests.iter().any(|(_, _, b)| b.contains(ORDINARY_NOTE)),
            "the ordinary graph is still swept: {requests:?}"
        );
        let st = sync_state.lock().await;
        for held_back in [CHAT_ID, CHAT_NOTE] {
            assert!(
                st.get_node_state(held_back).is_none(),
                "{held_back} is never marked synced"
            );
        }
    }

    /// Each layer holds on its own. The sweep's candidate filter owns the node inserts:
    /// with a permissive writer no chat is offered for insert. The writer's gate owns
    /// every request: with a permissive sweep filter nothing about a chat is sent at
    /// all. (The has_child edge pass filters with the writer's gate, which is the
    /// permissive one in the first case, so edges are asserted in the second only.)
    /// Only removing both would leak.
    #[tokio::test]
    async fn the_sweeps_filter_and_the_writers_gate_each_hold_alone() {
        let inserts = |requests: &[SeenRequest]| -> Vec<SeenRequest> {
            requests
                .iter()
                .filter(|(_, p, _)| p.starts_with("/rest/v1/rpc/insert_node_with_member_of"))
                .cloned()
                .collect()
        };

        let (requests, _state) = sweep_with_gates(false, true).await;
        assert_eq!(
            mentions_a_chat(&inserts(&requests)),
            Vec::<String>::new(),
            "the sweep's filter alone keeps every chat node out of the inserts"
        );
        assert!(
            requests.iter().any(|(_, _, b)| b.contains(ORDINARY_NOTE)),
            "the ordinary graph is still swept"
        );

        let (requests, _state) = sweep_with_gates(true, false).await;
        assert_eq!(
            mentions_a_chat(&requests),
            Vec::<String>::new(),
            "the writer's gate alone keeps the chat off the wire"
        );
        assert!(
            requests.iter().any(|(_, _, b)| b.contains(ORDINARY_NOTE)),
            "the ordinary graph is still swept"
        );

        // With both open the chat does go (so the assertions above are not vacuous).
        let (requests, _state) = sweep_with_gates(true, true).await;
        assert!(
            requests.iter().any(|(_, _, b)| b.contains(CHAT_ID)),
            "both layers open: the chat is swept: {requests:?}"
        );
    }

    /// With chat sync ON the sweep's own candidate filter still holds a chat this database
    /// did not create back, even if the writer's gate would let it through: each layer
    /// applies the admission rule alone (ADR-085 §5).
    #[tokio::test]
    async fn with_chat_sync_on_the_sweeps_filter_alone_holds_a_foreign_chat_back() {
        let dir = tempfile::tempdir().unwrap();
        let ns = local_graph_with_a_chat(dir.path()).await;
        let (base, seen) = spawn_scripted_cloud(accepting_cloud()).await;
        let (mut ctx, _state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        // The writer's gate admits the chat graph; the sweep's gate is on but admits none.
        ctx.writer = ctx.writer.clone().with_chat_gate(gate_for(&ns, true));
        let unadmitted = nodespace_sync::chat_policy::ChatSyncSetting::unknown();
        unadmitted.set_read(Some(true));
        unadmitted.set_private_collection(Some(PRIVATE_COLLECTION));
        ctx.chat_gate = ChatGate::new(unadmitted, ns.clone());
        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();
        let requests = seen.lock().unwrap().clone();
        let inserts: Vec<SeenRequest> = requests
            .iter()
            .filter(|(_, p, _)| p.starts_with("/rest/v1/rpc/insert_node_with_member_of"))
            .cloned()
            .collect();
        assert_eq!(mentions_a_chat(&inserts), Vec::<String>::new());
        assert!(
            requests.iter().any(|(_, _, b)| b.contains(ORDINARY_NOTE)),
            "the ordinary graph is still swept"
        );
    }

    /// The stored setting, not a test knob, is what turns chat sync on: the database's
    /// state cell drives the gate the sweep reads.
    #[tokio::test]
    async fn the_sweep_sends_a_chat_once_the_stored_setting_is_on() {
        let dir = tempfile::tempdir().unwrap();
        let ns = local_graph_with_a_chat(dir.path()).await;
        let (base, seen) = spawn_scripted_cloud(accepting_cloud()).await;
        let (mut ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let gate = ChatGate::new(sync_state.lock().await.chat_sync_setting(), ns.clone());
        ctx.writer = ctx.writer.clone().with_chat_gate(gate.clone());
        ctx.chat_gate = gate;
        ctx.writer
            .typed_wire()
            .set_level(nodespace_sync::typed_wire::REQUIRED_LEVEL);
        sync_state.lock().await.set_sync_ai_chats(true);
        admit_the_chats(&sync_state.lock().await.chat_sync_setting());

        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        let chat_insert = requests
            .iter()
            .find(|(_, p, b)| {
                p.starts_with("/rest/v1/rpc/insert_node_with_member_of") && b.contains(CHAT_ID)
            })
            .unwrap_or_else(|| {
                panic!("the chat is swept when the person turned chat sync on: {requests:?}")
            });
        let body: serde_json::Value = serde_json::from_str(&chat_insert.2).unwrap();
        assert_eq!(
            body["p_collection_id"], PRIVATE_COLLECTION,
            "filed into the private collection"
        );
        for part in [CHAT_MSG, CHAT_NOTE] {
            let insert = requests
                .iter()
                .find(|(_, p, b)| {
                    p.starts_with("/rest/v1/rpc/insert_node_with_member_of") && b.contains(part)
                })
                .unwrap_or_else(|| panic!("{part} under the chat is swept too: {requests:?}"));
            let body: serde_json::Value = serde_json::from_str(&insert.2).unwrap();
            assert_eq!(body["p_collection_id"], PRIVATE_COLLECTION, "{part}");
        }
        for (_, p, b) in &requests {
            if p.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                && b.contains("ordinary note")
            {
                let body: serde_json::Value = serde_json::from_str(b).unwrap();
                assert_ne!(
                    body["p_collection_id"], PRIVATE_COLLECTION,
                    "an ordinary note is not filed privately"
                );
            }
        }
    }

    /// Chat sync on is not enough for a chat the cloud sent (never created here): the
    /// sweep leaves it out.
    #[tokio::test]
    async fn the_sweep_never_sends_a_chat_this_database_did_not_create_even_when_on() {
        let dir = tempfile::tempdir().unwrap();
        let ns = local_graph_with_a_chat(dir.path()).await;
        let (base, seen) = spawn_scripted_cloud(accepting_cloud()).await;
        let (mut ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let gate = ChatGate::new(sync_state.lock().await.chat_sync_setting(), ns.clone());
        ctx.writer = ctx.writer.clone().with_chat_gate(gate.clone());
        ctx.chat_gate = gate;
        sync_state.lock().await.set_sync_ai_chats(true);
        // The collection is known, but the chat graph was never recorded as created here.
        sync_state
            .lock()
            .await
            .chat_sync_setting()
            .set_private_collection(Some(PRIVATE_COLLECTION));

        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        assert_eq!(mentions_a_chat(&requests), Vec::<String>::new());
        assert!(
            requests.iter().any(|(_, _, b)| b.contains(ORDINARY_NOTE)),
            "the ordinary graph is still swept"
        );
    }

    /// A secondary collection membership of a chat is not swept: its existence would
    /// leak the chat's. The same membership of an ordinary note is. Each layer alone.
    #[tokio::test]
    async fn the_membership_sweep_skips_a_chats_memberships() {
        for (sweep_on, writer_on) in [(false, false), (false, true), (true, false)] {
            let dir = tempfile::tempdir().unwrap();
            let ns = local_graph_with_a_chat(dir.path()).await;
            // Two plain collections stand in (the store does not type-check the target).
            let coll_a = ns
                .create_node(nodespace_core::Node::new(
                    "text".into(),
                    "A".into(),
                    serde_json::json!({}),
                ))
                .await
                .unwrap();
            let coll_b = ns
                .create_node(nodespace_core::Node::new(
                    "text".into(),
                    "B".into(),
                    serde_json::json!({}),
                ))
                .await
                .unwrap();
            // Membership is for roots only: a root chat and a root note.
            let root_chat = "cccccccc-0000-0000-0000-0000000000a1";
            let root_note = "bbbbbbbb-0000-0000-0000-0000000000a2";
            ns.create_node(nodespace_core::Node::new_with_id(
                root_chat.into(),
                "ai-chat-native".into(),
                "Root chat".into(),
                serde_json::json!({ "agent": "nodespace" }),
            ))
            .await
            .unwrap();
            ns.create_node(nodespace_core::Node::new_with_id(
                root_note.into(),
                "text".into(),
                "Root note".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
            for member in [root_chat, root_note] {
                for coll in [&coll_a, &coll_b] {
                    ns.store()
                        .add_to_collection(member, coll, &serde_json::json!({}))
                        .await
                        .unwrap();
                }
            }
            let (base, seen) = spawn_scripted_cloud(accepting_cloud()).await;
            let (mut ctx, _sync_state) =
                scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
            ctx.writer = ctx.writer.clone().with_chat_gate(gate_for(&ns, writer_on));
            ctx.chat_gate = gate_for(&ns, sweep_on);

            ctx.push_unsynced_memberships_once("jwt", &CancellationToken::new())
                .await
                .unwrap();

            let requests = seen.lock().unwrap().clone();
            assert!(
                requests
                    .iter()
                    .all(|(_, p, b)| !p.contains(root_chat) && !b.contains(root_chat)),
                "sweep gate on={sweep_on}, writer gate on={writer_on}: no membership edge of a chat is sent: {requests:?}"
            );
            assert!(
                requests.iter().any(|(_, _, b)| b.contains(root_note)),
                "an ordinary note's membership is still swept: {requests:?}"
            );
        }
    }

    /// Enable-sync kick: opting into sync on an already-live connection (the
    /// sign-in-first consent flow) must trigger a push sweep immediately, not wait
    /// for the next local node-create or reconnect. Drives the sweep loop and asserts
    /// the stand-in cloud is contacted only after the EnableSync bump.
    #[tokio::test]
    async fn enable_sync_bump_kicks_the_push_sweep() {
        use nodespace_core::SqliteStore;
        use std::sync::atomic::{AtomicBool, Ordering};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let connected = Arc::new(AtomicBool::new(false));
        let flag = connected.clone();
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                flag.store(true, Ordering::SeqCst);
                drop(socket);
            }
        });

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );

        let writer = PostgrestWriter::new(
            PostgrestConfig::new(format!("http://{addr}"), "anon", "tenant_test").with_typed_wire(
                nodespace_sync::typed_wire::TypedWire::with_level(
                    nodespace_sync::typed_wire::REQUIRED_LEVEL,
                ),
            ),
            Arc::new(EchoGuard::new()),
        );
        let ctx = PushSweepContext {
            writer,
            node_service: ns.clone(),
            sync_state: Arc::new(Mutex::new(
                SyncStateManager::load(dir.path().join("state.json")).unwrap(),
            )),
            cloud_time: Arc::new(CloudTimeCache::new()),
            echo: Arc::new(EchoGuard::new()),
            collection: "c0000000-0000-0000-0000-000000000001".to_string(),
            catch_up: Arc::new(Notify::new()),
            poisoned: Arc::new(Mutex::new(HashMap::new())),
            swept_memberships: Default::default(),
            swept_mentions: Default::default(),
            edge_retry: Default::default(),
            settled_at_local_version: Default::default(),
            conflicts: None,
            chat_gate: ChatGate::by_type_only(),
            reconcile_backoff: Default::default(),
            refused_links_checked: Default::default(),
        };

        let (_token_tx, token_rx) = watch::channel("jwt".to_string());
        let events = ns.subscribe_to_events();
        let (enable_sync_tx, enable_sync_rx) = watch::channel(0u64);
        let cancel = CancellationToken::new();
        let sweep = {
            let cancel = cancel.clone();
            tokio::spawn(async move {
                ctx.run(
                    token_rx,
                    events,
                    enable_sync_rx,
                    PushRetrySignals::new(Arc::new(Notify::new()), Arc::new(Notify::new())),
                    cancel,
                )
                .await
            })
        };

        // Let the loop run its connect-time heal (gated → no-op) and park in the
        // select before we bump, so the EnableSync generation isn't marked seen first.
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !connected.load(Ordering::SeqCst),
            "the connect-time heal stays gated while sync is disabled"
        );

        // Opt in, then kick: the sweep should now reach the stand-in cloud without
        // waiting for a new local create or the debounce window.
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        enable_sync_tx.send_modify(|g| *g = g.wrapping_add(1));
        for _ in 0..200 {
            if connected.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            connected.load(Ordering::SeqCst),
            "EnableSync kicks an immediate push sweep on the live connection"
        );

        cancel.cancel();
        let _ = sweep.await;
    }

    // ── Pushes that fail are offered again (#741) ──────────────────────────────────

    const ACCESS_REFUSED_BODY: &str =
        r#"{"code":"42501","message":"not authorized to insert a node","hint":"access_refused"}"#;

    /// A cloud that answers `status`/`body` to every request while `down` is set and
    /// 201 (nodes), 200 (everything else) once it is cleared. Counts mutating requests.
    fn flaky_cloud_script(
        down: Arc<std::sync::atomic::AtomicBool>,
        posts: Arc<std::sync::atomic::AtomicUsize>,
        down_status: u16,
        down_body: &'static str,
    ) -> Arc<CloudScript> {
        use std::sync::atomic::Ordering;
        Arc::new(move |method, _path| {
            if method == "POST" {
                posts.fetch_add(1, Ordering::SeqCst);
            }
            if down.load(std::sync::atomic::Ordering::SeqCst) {
                return (down_status, down_body.to_string());
            }
            match method {
                "POST" => (201, String::new()),
                _ => (200, "[]".to_string()),
            }
        })
    }

    async fn wait_for(what: &str, secs: u64, mut ok: impl FnMut() -> bool) {
        for _ in 0..(secs * 100) {
            if ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("timed out waiting for: {what}");
    }

    #[test]
    fn retry_backoff_doubles_to_the_cap_with_bounded_jitter_and_runs_out() {
        let mut b = PushRetryBackoff::new(Duration::from_secs(2));
        // jitter 0.5 is the exact midpoint: factor 1.0.
        assert_eq!(b.delay(0.5), Some(Duration::from_secs(2)));
        assert_eq!(b.delay(0.0), Some(Duration::from_millis(1500)));
        assert_eq!(b.delay(1.0), Some(Duration::from_millis(2500)));
        let mut prev = Duration::ZERO;
        let mut hit_cap = false;
        for _ in 0..PUSH_RETRY_MAX_ATTEMPTS {
            let d = b.delay(0.5).expect("attempts remain");
            assert!(d >= prev, "never shrinks");
            assert!(d <= PUSH_RETRY_CAP, "capped: {d:?}");
            hit_cap |= d == PUSH_RETRY_CAP;
            prev = d;
            b.attempts += 1;
        }
        assert!(hit_cap, "the wait reaches the cap");
        assert_eq!(b.delay(0.5), None, "a spent schedule stops the timer");
        b.reset();
        assert_eq!(b.delay(0.5), Some(Duration::from_secs(2)));
        // jitter is clamped even for an out-of-range draw.
        assert_eq!(b.delay(7.0), b.delay(1.0));
    }

    #[tokio::test]
    async fn a_5xx_on_the_node_push_asks_for_a_retry_and_a_clean_pass_does_not() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let (ns, _id) = local_node_with_edits(dir.path(), &[]).await;
        let down = Arc::new(AtomicBool::new(true));
        let posts = Arc::new(AtomicUsize::new(0));
        let (base, _seen) =
            spawn_scripted_cloud(flaky_cloud_script(down.clone(), posts.clone(), 503, "{}")).await;
        let (ctx, _state) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let cancel = CancellationToken::new();

        assert!(
            ctx.push_unsynced_once("jwt", &cancel).await.unwrap(),
            "a 503 leaves work to retry"
        );
        down.store(false, Ordering::SeqCst);
        ctx.push_unsynced_once("jwt", &cancel).await.unwrap();
        assert!(
            !ctx.push_unsynced_once("jwt", &cancel).await.unwrap(),
            "once everything landed nothing is owed"
        );
    }

    #[tokio::test]
    async fn an_access_refusal_is_an_answer_not_a_fault_and_never_asks_for_a_retry() {
        use std::sync::atomic::{AtomicBool, AtomicUsize};
        let dir = tempfile::tempdir().unwrap();
        let (ns, _id) = local_node_with_edits(dir.path(), &[]).await;
        let down = Arc::new(AtomicBool::new(true));
        let posts = Arc::new(AtomicUsize::new(0));
        let (base, _seen) =
            spawn_scripted_cloud(flaky_cloud_script(down, posts, 403, ACCESS_REFUSED_BODY)).await;
        let (ctx, _state) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let cancel = CancellationToken::new();
        for _ in 0..3 {
            assert!(
                !ctx.push_unsynced_once("jwt", &cancel).await.unwrap(),
                "a refused insert is not retried on a timer"
            );
            assert!(
                !ctx.push_unsynced_memberships_once("jwt", &cancel)
                    .await
                    .unwrap(),
                "nor is a refused membership"
            );
        }
    }

    /// The probe of an already-present row failing with a 5xx used to settle the node
    /// at its local version ("deferred"), which hid it from every later pass until a new
    /// local edit. It must stay eligible and be reconciled once the cloud answers.
    #[tokio::test]
    async fn a_failed_probe_is_offered_again_instead_of_settled() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let (ns, id) = local_node_with_edits(dir.path(), &["offline edit"]).await;
        let probe_down = Arc::new(AtomicBool::new(true));
        let down = probe_down.clone();
        let script: Arc<CloudScript> = Arc::new(move |method, path| {
            match method {
            "POST" if path.starts_with("/rest/v1/relationships") => (201, String::new()),
            "POST" => (409, DUPLICATE_PK.to_string()),
            "GET" if down.load(std::sync::atomic::Ordering::SeqCst) => (503, "{}".to_string()),
            "GET" => (
                200,
                r#"[{"version":7,"modified_at":"2020-01-01T00:00:00Z","is_deleted":false,"relationships":[]}]"#.to_string(),
            ),
            "PATCH" => (200, r#"[{"version":8}]"#.to_string()),
            _ => (500, format!("unexpected {method} {path}")),
        }
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        {
            let mut st = sync_state.lock().await;
            st.mark_synced(&id, 1);
            st.save().unwrap();
        }
        let cancel = CancellationToken::new();

        assert!(
            ctx.push_unsynced_once("jwt", &cancel).await.unwrap(),
            "a probe that hit a 5xx asks for a retry"
        );
        assert!(
            !seen.lock().unwrap().iter().any(|(m, _, _)| m == "PATCH"),
            "nothing was written while the probe failed"
        );
        probe_down.store(false, Ordering::SeqCst);
        ctx.push_unsynced_once("jwt", &cancel).await.unwrap();
        assert!(
            seen.lock()
                .unwrap()
                .iter()
                .any(|(m, p, _)| m == "PATCH" && p.contains(&format!("id=eq.{id}"))),
            "the next pass reconciles the node although it was not edited again"
        );
    }

    #[tokio::test]
    async fn a_delete_the_cloud_will_not_take_asks_for_a_retry_but_a_refused_one_does_not() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let (ns, _id) = local_node_with_edits(dir.path(), &[]).await;
        let gone = uuid::Uuid::new_v4().to_string();
        let down = Arc::new(AtomicBool::new(true));
        let refused = Arc::new(AtomicBool::new(false));
        let (d, r) = (down.clone(), refused.clone());
        let script: Arc<CloudScript> = Arc::new(move |method, _path| {
            if method == "PATCH" && d.load(Ordering::SeqCst) {
                return (503, "{}".to_string());
            }
            if method == "PATCH" && r.load(Ordering::SeqCst) {
                return (403, ACCESS_REFUSED_BODY.to_string());
            }
            match method {
                "POST" => (201, String::new()),
                _ => (200, "[]".to_string()),
            }
        });
        let (base, _seen) = spawn_scripted_cloud(script).await;
        let (ctx, state) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        {
            let mut st = state.lock().await;
            st.mark_pending_delete(&gone);
            st.save().unwrap();
        }
        let cancel = CancellationToken::new();
        assert!(
            ctx.push_unsynced_once("jwt", &cancel).await.unwrap(),
            "a delete stuck in the outbox is owed a retry"
        );
        // The cloud now refuses the person's access: the delete leaves the outbox and
        // nothing is owed.
        down.store(false, Ordering::SeqCst);
        refused.store(true, Ordering::SeqCst);
        ctx.push_unsynced_once("jwt", &cancel).await.unwrap();
        assert!(state.lock().await.pending_deletes().is_empty());
        assert!(!ctx.push_unsynced_once("jwt", &cancel).await.unwrap());
    }

    /// A scripted cloud that takes every node delete, for the lost-delete tests.
    fn lost_delete_cloud() -> Arc<CloudScript> {
        Arc::new(|method, _path| match method {
            "POST" => (201, String::new()),
            "PATCH" => (
                200,
                r#"[{"id":"x","version":3,"is_deleted":true}]"#.to_string(),
            ),
            _ => (200, "[]".to_string()),
        })
    }

    fn node_patches(seen: &Arc<std::sync::Mutex<Vec<SeenRequest>>>) -> Vec<String> {
        seen.lock()
            .unwrap()
            .iter()
            .filter(|(m, p, _)| m == "PATCH" && p.contains("/nodes"))
            .map(|(_, p, _)| p.clone())
            .collect()
    }

    /// A delete the push consumer never saw (the broadcast skipped it) leaves the cloud
    /// row live and the note is gone from the local snapshot. The record of what the cloud
    /// was seen to hold finds it: a first pass only suspects the id, the next parks the
    /// delete, the one after sends it, and the record forgets the note once the cloud has
    /// answered.
    #[tokio::test]
    async fn a_note_gone_here_that_the_cloud_holds_has_its_delete_sent() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, kept) = local_node_with_edits(dir.path(), &[]).await;
        let lost = uuid::Uuid::new_v4().to_string();
        let (base, seen) = spawn_scripted_cloud(lost_delete_cloud()).await;
        let (ctx, state) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        {
            let mut st = state.lock().await;
            st.begin_db_stamp(None, "stamp-1");
            st.commit_db_stamp();
            st.set_lost_delete_confirm_after(std::time::Duration::ZERO);
            st.record_synced_id(&kept);
            st.record_synced_id(&lost);
            st.save().unwrap();
        }
        let cancel = CancellationToken::new();
        assert!(
            ctx.push_unsynced_once("jwt", &cancel).await.unwrap(),
            "a note missing for the first time asks for another pass to confirm it"
        );
        assert!(
            state.lock().await.pending_deletes().is_empty(),
            "one sighting owes nothing"
        );
        assert!(ctx.push_unsynced_once("jwt", &cancel).await.unwrap());
        assert_eq!(
            state.lock().await.pending_deletes(),
            std::slice::from_ref(&lost)
        );
        ctx.push_unsynced_once("jwt", &cancel).await.unwrap();
        let sent = node_patches(&seen);
        assert!(
            sent.iter().any(|p| p.contains(&format!("id=eq.{lost}"))),
            "the lost delete reached the cloud: {sent:?}"
        );
        assert!(
            !sent.iter().any(|p| p.contains(&format!("id=eq.{kept}"))),
            "a note still here is never deleted"
        );
        let st = state.lock().await;
        assert!(st.pending_deletes().is_empty());
        assert!(
            !st.has_synced_id(&lost),
            "the answered delete leaves the record"
        );
        assert!(st.has_synced_id(&kept));
    }

    /// Passes close together do not owe anything: a removal the pull is still making, or
    /// an event the consumer has not handled, can explain a missing note for a while.
    #[tokio::test]
    async fn a_missing_note_is_not_owed_by_passes_close_together_or_while_events_are_unhandled() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _kept) = local_node_with_edits(dir.path(), &[]).await;
        let lost = uuid::Uuid::new_v4().to_string();
        let (base, seen) = spawn_scripted_cloud(lost_delete_cloud()).await;
        let (ctx, state) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        {
            let mut st = state.lock().await;
            st.begin_db_stamp(None, "stamp-1");
            st.commit_db_stamp();
            st.record_synced_id(&lost);
            st.save().unwrap();
        }
        let cancel = CancellationToken::new();
        // The default confirm delay: back-to-back passes are one sighting, not two.
        for _ in 0..3 {
            ctx.push_unsynced_once("jwt", &cancel).await.unwrap();
        }
        assert!(state.lock().await.pending_deletes().is_empty());
        // Past the delay, but the consumer still has events to handle.
        let gauge = {
            let mut st = state.lock().await;
            st.set_lost_delete_confirm_after(std::time::Duration::ZERO);
            st.intake_pending_handle()
        };
        gauge.store(2, std::sync::atomic::Ordering::Relaxed);
        for _ in 0..3 {
            ctx.push_unsynced_once("jwt", &cancel).await.unwrap();
        }
        assert!(state.lock().await.pending_deletes().is_empty());
        assert!(node_patches(&seen).is_empty(), "nothing was sent");
    }

    /// The record is only read for a database this session has tied the state to: without
    /// a committed stamp it might describe another database.
    #[tokio::test]
    async fn a_state_not_tied_to_the_database_owes_no_lost_delete() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _kept) = local_node_with_edits(dir.path(), &[]).await;
        let lost = uuid::Uuid::new_v4().to_string();
        let (base, seen) = spawn_scripted_cloud(lost_delete_cloud()).await;
        let (ctx, state) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        {
            let mut st = state.lock().await;
            st.set_lost_delete_confirm_after(std::time::Duration::ZERO);
            st.record_synced_id(&lost);
            st.save().unwrap();
        }
        let cancel = CancellationToken::new();
        for _ in 0..3 {
            ctx.push_unsynced_once("jwt", &cancel).await.unwrap();
        }
        assert!(state.lock().await.pending_deletes().is_empty());
        assert!(node_patches(&seen).is_empty());
    }

    /// A tuned run loop over a fresh sweep context, for the schedule tests.
    struct RetryRig {
        ns: Arc<NodeService>,
        state: Arc<Mutex<SyncStateManager>>,
        id: String,
        failed: Arc<Notify>,
        recovered: Arc<Notify>,
        _enable_tx: watch::Sender<u64>,
        cancel: CancellationToken,
        task: tokio::task::JoinHandle<()>,
        _dir: tempfile::TempDir,
    }

    async fn retry_rig(
        script: Arc<CloudScript>,
        base: Duration,
        sync_on: bool,
    ) -> (RetryRig, Arc<std::sync::Mutex<Vec<SeenRequest>>>) {
        let dir = tempfile::tempdir().unwrap();
        let (ns, id) = local_node_with_edits(dir.path(), &[]).await;
        if !sync_on {
            crate::sync_settings::set_sync_enabled(&ns, false)
                .await
                .unwrap();
        }
        let (url, seen) = spawn_scripted_cloud(script).await;
        let (ctx, state) = scripted_sweep_ctx(&url, ns.clone(), dir.path().join("state.json"));
        mark_seeded_roots_synced(&ns, &state).await;
        let failed = Arc::new(Notify::new());
        let recovered = Arc::new(Notify::new());
        let (_token_tx, token_rx) = watch::channel("jwt".to_string());
        std::mem::forget(_token_tx);
        let events = ns.subscribe_to_events();
        let (enable_tx, enable_rx) = watch::channel(0u64);
        let cancel = CancellationToken::new();
        let signals = PushRetrySignals {
            push_failed: failed.clone(),
            recovered: recovered.clone(),
            base,
            min_spacing: Duration::ZERO,
        };
        let task = {
            let cancel = cancel.clone();
            tokio::spawn(async move { ctx.run(token_rx, events, enable_rx, signals, cancel).await })
        };
        (
            RetryRig {
                ns,
                state,
                id,
                failed,
                recovered,
                _enable_tx: enable_tx,
                cancel,
                task,
                _dir: dir,
            },
            seen,
        )
    }

    impl RetryRig {
        async fn stop(self) {
            self.cancel.cancel();
            let _ = self.task.await;
        }
    }

    /// The change reached the cloud and was recorded as synced there (a failed attempt records
    /// nothing).
    fn landed(rig: &RetryRig, _seen: &Arc<std::sync::Mutex<Vec<SeenRequest>>>) -> bool {
        rig.state.try_lock().is_ok_and(|s| {
            s.get_node_state(&rig.id)
                .is_some_and(|n| n.last_synced_cloud_version > 0)
        })
    }

    /// The reported bug: the cloud answers 5xx while a change waits, then recovers, and
    /// nothing else happens (no create, no restart). The retry timer must send it,
    /// without a hot loop in between.
    #[tokio::test]
    async fn a_change_that_failed_is_sent_after_the_cloud_recovers_without_a_new_create() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        let down = Arc::new(AtomicBool::new(true));
        let posts = Arc::new(AtomicUsize::new(0));
        let script = flaky_cloud_script(down.clone(), posts.clone(), 503, "{}");
        let (rig, seen) = retry_rig(script, Duration::from_millis(40), true).await;

        // While down, attempts back off instead of spinning.
        tokio::time::sleep(Duration::from_millis(800)).await;
        let attempts = posts.load(Ordering::SeqCst);
        assert!(attempts >= 2, "failed pushes are retried: {attempts}");
        assert!(attempts <= 12, "and backed off, not spun: {attempts}");

        down.store(false, Ordering::SeqCst);
        wait_for(
            "the waiting change to reach the recovered cloud",
            15,
            || landed(&rig, &seen) && posts.load(Ordering::SeqCst) > attempts,
        )
        .await;
        // Converged: no further attempts once it landed.
        let after = posts.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert_eq!(
            posts.load(Ordering::SeqCst),
            after,
            "nothing re-sent once landed"
        );
        rig.stop().await;
    }

    /// A refusal of the person's access is not retried on a timer.
    #[tokio::test]
    async fn a_refused_push_is_not_retried_by_the_timer() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        let down = Arc::new(AtomicBool::new(true));
        let posts = Arc::new(AtomicUsize::new(0));
        let script = flaky_cloud_script(down, posts.clone(), 403, ACCESS_REFUSED_BODY);
        let (rig, _seen) = retry_rig(script, Duration::from_millis(20), true).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        let first = posts.load(Ordering::SeqCst);
        assert!(first >= 1, "the connect heal tried once");
        tokio::time::sleep(Duration::from_millis(800)).await;
        assert_eq!(
            posts.load(Ordering::SeqCst),
            first,
            "no timer retries after a refusal"
        );
        rig.stop().await;
    }

    /// The realtime catch-up finishing is the "cloud is back" signal: it sends what is
    /// owed at once, ahead of the (here, hour-long) backoff.
    #[tokio::test]
    async fn the_recovery_signal_sends_what_is_owed_ahead_of_the_backoff() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        let down = Arc::new(AtomicBool::new(true));
        let posts = Arc::new(AtomicUsize::new(0));
        let script = flaky_cloud_script(down.clone(), posts.clone(), 503, "{}");
        let (rig, _seen) = retry_rig(script, Duration::from_secs(3600), true).await;
        wait_for("the connect heal to fail once", 10, || {
            posts.load(Ordering::SeqCst) >= 1
        })
        .await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        down.store(false, Ordering::SeqCst);
        rig.recovered.notify_one();
        wait_for("the recovery pass to send the change", 10, || {
            posts.load(Ordering::SeqCst) >= 2
        })
        .await;
        let mut recorded = false;
        for _ in 0..500 {
            if rig.state.lock().await.get_node_state(&rig.id).is_some() {
                recorded = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(recorded, "the change is recorded as synced");
        rig.stop().await;
    }

    /// A retry that fires while a realtime gap is unreplayed would reconcile stale local
    /// edits against cloud rows whose newer content has not been pulled, and win a
    /// comparison it should lose. The timer waits; the replay finishing (`recovered`) runs
    /// the pass.
    ///
    /// Each step waits for the sweep's own "retry deferred" line rather than for a span of
    /// time: the connect heal's requests are all sent before the loop defers its first
    /// retry, so the cloud comes back only once nothing but a retry could send the change.
    #[tokio::test]
    async fn a_retry_waits_for_the_pull_gap_replay_then_the_recovery_signal_sends() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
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
        // The test runtime runs the sweep on this thread, so a scoped subscriber sees it.
        crate::test_log::keep_every_callsite_enabled();
        let logs = LogBuf::default();
        let _guard = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_writer(logs.clone())
                .with_ansi(false)
                .with_max_level(tracing::Level::DEBUG)
                .finish(),
        );
        let deferred = |trigger: &str| {
            let text = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
            text.lines()
                .filter(|l| {
                    l.contains("retry deferred until the pull side has caught up")
                        && l.contains(&format!("trigger=\"{trigger}\""))
                })
                .count()
        };

        let down = Arc::new(AtomicBool::new(true));
        let posts = Arc::new(AtomicUsize::new(0));
        let script = flaky_cloud_script(down.clone(), posts.clone(), 503, "{}");
        let (rig, seen) = retry_rig(script, Duration::from_millis(400), true).await;
        rig.state.lock().await.open_pull_gap();
        // The connect heal fails against the down cloud and arms the retry timer, whose
        // first pass finds the gap open.
        wait_for("a retry timer pass to be deferred", 15, || {
            deferred("timer") >= 1
        })
        .await;
        assert!(posts.load(Ordering::SeqCst) >= 1, "the connect heal tried");
        let before = posts.load(Ordering::SeqCst);
        // The cloud is back, but the gap is still open: timer passes must not push.
        down.store(false, Ordering::SeqCst);
        let timer_passes = deferred("timer");
        for _ in 0..1500 {
            assert_eq!(
                posts.load(Ordering::SeqCst),
                before,
                "no retry pass runs while the pull side is behind"
            );
            assert!(!landed(&rig, &seen));
            if deferred("timer") >= timer_passes + 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            deferred("timer") >= timer_passes + 2,
            "two more retry timer passes ran with the cloud back"
        );
        // A recovery signal that arrives while the gap is still open waits too.
        rig.recovered.notify_one();
        for _ in 0..1500 {
            assert!(
                !landed(&rig, &seen),
                "the recovery pass waits for the replay"
            );
            assert_eq!(posts.load(Ordering::SeqCst), before);
            if deferred("recovered") >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            deferred("recovered") >= 1,
            "the recovery pass found the gap open and waited"
        );
        // The replay completes (the gap closes) and raises the signal again.
        {
            let mut st = rig.state.lock().await;
            st.mark_subscription_covering();
            let snapshot = st.capture_freezes();
            st.release_freezes(snapshot);
            assert!(st.pull_gap().is_none());
        }
        rig.recovered.notify_one();
        wait_for("the replay's completion to run the pass", 10, || {
            landed(&rig, &seen)
        })
        .await;
        rig.stop().await;
    }

    /// A live push that could not send arms the retry even though no pass was running
    /// and none was scheduled.
    #[tokio::test]
    async fn a_failed_live_push_arms_a_retry_pass() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        let down = Arc::new(AtomicBool::new(false));
        let posts = Arc::new(AtomicUsize::new(0));
        let script = flaky_cloud_script(down, posts.clone(), 503, "{}");
        // Sync starts off, so the connect heal does nothing and nothing is scheduled.
        let (rig, seen) = retry_rig(script, Duration::from_millis(40), false).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(posts.load(Ordering::SeqCst), 0);
        // Consent arrives without an EnableSync bump (the live path owns that case).
        crate::sync_settings::set_sync_enabled(&rig.ns, true)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            posts.load(Ordering::SeqCst),
            0,
            "no timer is armed before a failure is reported"
        );
        rig.failed.notify_one();
        wait_for("the reported failure to schedule a pass", 10, || {
            landed(&rig, &seen)
        })
        .await;
        rig.stop().await;
    }

    /// A minimal `OrchestratorHandles` for the in-session-refresh tests.
    /// The returned `TempDir` must outlive it (backs the sync-state file).
    fn test_handles() -> (OrchestratorHandles, tempfile::TempDir) {
        super::super::tests::libsql_first();
        let dir = tempfile::tempdir().unwrap();
        let (auth_state_tx, _rx) = watch::channel(AuthState::ReauthRequired {
            reason: ReauthReason::NeverAuthenticated,
        });
        let sync_state = SyncStateManager::load(dir.path().join("state.json")).unwrap();
        let handles = OrchestratorHandles {
            secrets: Arc::new(crate::auth::keychain::InMemoryStoreFactory::default()),
            token_store: TokenStore::new(),
            auth_state_tx,
            supabase_url: String::new(),
            anon_key: String::new(),
            refresh_lock: Arc::new(Mutex::new(RefreshGate::default())),
            sync_state: Arc::new(Mutex::new(sync_state)),
            schema: "tenant_test".to_string(),
            signout_rx: watch::channel(0u64).1,
            enable_sync_rx: watch::channel(0u64).1,
            enable_sync_tx: watch::channel(0u64).0,
            chat_policy: super::super::ChatPolicyHub::default(),
            user_email_tx: watch::channel(String::new()).0,
            workspace_tx: watch::channel(String::new()).0,
            state_root: dir.path().to_path_buf(),
            conflict_tx: nodespace_sync::conflict_journal::notice_channel(),
            transition_lock: Arc::new(Mutex::new(())),
            service_source: None,
            update_gate: Default::default(),
        };
        (handles, dir)
    }

    #[test]
    fn wake_lead_sits_inside_the_refresh_margin() {
        let margin =
            ChronoDuration::from_std(nodespace_sync::auth::refresh::REFRESH_MARGIN).unwrap();
        assert_eq!(WAKE_BEFORE_EXPIRY, ChronoDuration::minutes(2));
        // The wake must land inside the proactive window or `refresh_if_due`
        // would skip the refresh and the loop would spin on the floor.
        assert!(WAKE_BEFORE_EXPIRY < margin);
        // A token expiring exactly at the wake lead is due under the daemon's threshold.
        let now = Utc::now();
        let entry = TokenEntry {
            access_token: "a".into(),
            refresh_token: Some("r".into()),
            expires_at: now + WAKE_BEFORE_EXPIRY,
        };
        assert!(entry.is_due_for_refresh(crate::auth::refresh::proactive_threshold(), now));
        // And the rig's 240 s tokens must outlive the margin.
        assert!(ChronoDuration::seconds(240) > margin);
    }

    #[test]
    fn in_session_refresh_delay_floors_and_schedules() {
        let now = ts("2026-06-16T10:00:00+00:00");
        // 60-min token ⇒ wake 2 min before expiry = 58 min out.
        let exp = ts("2026-06-16T11:00:00+00:00");
        assert_eq!(
            in_session_refresh_delay(exp, now),
            Duration::from_secs(58 * 60)
        );
        // Already-expired (or exactly-now) ⇒ floored at MIN_SLEEP, never zero/neg.
        assert_eq!(in_session_refresh_delay(now, now), IN_SESSION_MIN_SLEEP);
        assert_eq!(
            in_session_refresh_delay(ts("2026-06-16T09:00:00+00:00"), now),
            IN_SESSION_MIN_SLEEP
        );
        // Token expiring inside the wake lead ⇒ floored too.
        assert_eq!(
            in_session_refresh_delay(ts("2026-06-16T10:01:00+00:00"), now),
            IN_SESSION_MIN_SLEEP
        );
    }

    #[test]
    fn in_session_error_retry_delay_follows_the_gate_within_bounds() {
        let now = ts("2026-06-16T10:00:00+00:00");
        // No recorded delay: the fixed fallback.
        assert_eq!(
            in_session_error_retry_delay(None, now),
            IN_SESSION_ERR_RETRY
        );
        // A Retry-After of 60s recorded on the gate: wait exactly that.
        assert_eq!(
            in_session_error_retry_delay(Some(now + ChronoDuration::seconds(60)), now),
            Duration::from_secs(60)
        );
        // Already past (or now): floored at one second, never a spin.
        assert_eq!(
            in_session_error_retry_delay(Some(now - ChronoDuration::seconds(5)), now),
            Duration::from_secs(1)
        );
        // Absurdly far: capped.
        assert_eq!(
            in_session_error_retry_delay(Some(now + ChronoDuration::hours(5)), now),
            IN_SESSION_ERR_RETRY_MAX
        );
    }

    /// An empty token store under a live session means the session has no sign-in
    /// left (a refresh rejected outside it, or a sign-out): the in-session refresh
    /// stops the live service and reports it at once, for the loop to end the session
    /// (or leave it to the sign-out). It must not spin, and must not leave the live
    /// service running with no way to renew its token.
    #[tokio::test]
    async fn in_session_refresh_on_an_empty_store_stops_the_live_session() {
        let (handles, _dir) = test_handles();
        let (token_tx, _rx) = watch::channel(String::new());
        let stop_session = CancellationToken::new();
        let res = tokio::time::timeout(
            Duration::from_secs(2),
            run_in_session_token_refresh(
                handles,
                "u".into(),
                token_tx,
                CancellationToken::new(),
                stop_session.clone(),
            ),
        )
        .await;
        assert_eq!(
            res.expect("should return promptly on an empty store"),
            InSessionRefreshEnd::Rejected
        );
        assert!(stop_session.is_cancelled(), "the live service is stopped");
    }

    /// Spawn the in-session refresh on `handles` (holding a token that is not due for
    /// an hour) and let it reach its wait.
    async fn in_session_refresh_waiting(
        handles: &OrchestratorHandles,
    ) -> (
        tokio::task::JoinHandle<InSessionRefreshEnd>,
        CancellationToken,
        CancellationToken,
    ) {
        handles
            .token_store
            .set(TokenEntry {
                access_token: "jwt".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;
        let (token_tx, _rx) = watch::channel(String::new());
        let (cancel, stop_session) = (CancellationToken::new(), CancellationToken::new());
        let task = tokio::spawn(run_in_session_token_refresh(
            handles.clone(),
            "u".into(),
            token_tx,
            cancel.clone(),
            stop_session.clone(),
        ));
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        assert!(!task.is_finished(), "the refresh waits for its time");
        (task, cancel, stop_session)
    }

    /// The token store is emptied while the in-session refresh waits for its time (a
    /// `TriggerSync` whose refresh Supabase Auth rejected, which empties the store
    /// outside the session): the refresh stops the live service at once instead of an
    /// hour later, so the session does not run on, reporting its old email and
    /// status, with no sign-in left.
    #[tokio::test]
    async fn a_store_emptied_while_the_in_session_refresh_waits_stops_the_live_session_at_once() {
        let (handles, _dir) = test_handles();
        let (task, _cancel, stop_session) = in_session_refresh_waiting(&handles).await;

        handles.token_store.clear().await;

        let end = tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("the refresh ends as soon as the store is emptied")
            .unwrap();
        assert_eq!(end, InSessionRefreshEnd::Rejected);
        assert!(stop_session.is_cancelled(), "the live service is stopped");
    }

    /// A token set while the in-session refresh waits (a sign-in, or a `TriggerSync`
    /// that rotated the token) leaves the session running and the refresh waiting.
    #[tokio::test]
    async fn a_token_set_while_the_in_session_refresh_waits_keeps_the_live_session() {
        let (handles, _dir) = test_handles();
        let (task, cancel, stop_session) = in_session_refresh_waiting(&handles).await;

        handles
            .token_store
            .set(TokenEntry {
                access_token: "jwt-rotated".into(),
                refresh_token: Some("rt-rotated".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;
        tokio::time::sleep(Duration::from_millis(200)).await;

        assert!(!task.is_finished(), "the refresh keeps waiting");
        assert!(
            !stop_session.is_cancelled(),
            "the live service keeps running"
        );
        cancel.cancel();
        assert_eq!(task.await.unwrap(), InSessionRefreshEnd::Stopped);
    }

    /// A token rotated outside the session while its refresh waits (a `TriggerSync`
    /// refresh) is published on the live bus at once, instead of the session riding
    /// the old JWT until it expires.
    #[tokio::test]
    async fn a_token_rotated_elsewhere_while_the_in_session_refresh_waits_reaches_the_live_bus() {
        let (handles, _dir) = test_handles();
        handles
            .token_store
            .set(TokenEntry {
                access_token: "jwt".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;
        let (token_tx, token_rx) = watch::channel("jwt".to_string());
        let (cancel, stop_session) = (CancellationToken::new(), CancellationToken::new());
        let task = tokio::spawn(run_in_session_token_refresh(
            handles.clone(),
            "u".into(),
            token_tx,
            cancel.clone(),
            stop_session.clone(),
        ));
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }

        handles
            .token_store
            .set(TokenEntry {
                access_token: "jwt-rotated".into(),
                refresh_token: Some("rt-rotated".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;
        tokio::time::timeout(Duration::from_secs(5), async {
            while *token_rx.borrow() != "jwt-rotated" {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the rotated token reaches the live bus");

        assert_eq!(*token_rx.borrow(), "jwt-rotated");
        assert!(!task.is_finished());
        cancel.cancel();
        assert_eq!(task.await.unwrap(), InSessionRefreshEnd::Stopped);
    }

    /// A due token is redeemed with the refresh grant directly at the configured
    /// Supabase Auth URL, and the rotated refresh token lands in the store AND in
    /// the workspace's keychain item.
    #[tokio::test]
    async fn refresh_if_due_redeems_the_grant_at_supabase_auth_and_saves_the_rotation() {
        let auth = crate::auth::fake_worker::FakeWorker::start().await;
        let (mut handles, _dir) = test_handles();
        handles.supabase_url = auth.url.clone();
        handles.anon_key = "anon".into();
        handles
            .token_store
            .set(TokenEntry {
                access_token: "jwt".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::seconds(30),
            })
            .await;

        let outcome = handles.refresh_if_due("u1").await;
        assert!(
            matches!(outcome, Some(Ok(RefreshOutcome::Refreshed))),
            "got {outcome:?}"
        );
        let reqs = auth.refresh_requests();
        assert_eq!(reqs.len(), 1);
        assert_eq!(reqs[0]["refresh_token"], "rt");
        assert!(
            auth.token_requests().is_empty(),
            "the Worker's /token is not on the refresh path"
        );
        let cur = handles.token_store.current().await.unwrap();
        assert_eq!(cur.refresh_token.as_deref(), Some("refreshed-rt"));
        let saved = crate::auth::session::load(&*handles.secrets.store_for("tenant_test"), "u1")
            .expect("rotation saved to the keychain");
        assert_eq!(saved.refresh_token, "refreshed-rt");
    }

    /// With no Supabase URL / anon key configured there is genuinely
    /// nothing to refresh against, so the handle returns `None` and the in-session
    /// loop logs + stops rather than spinning.
    #[tokio::test]
    async fn refresh_if_due_none_when_no_backend_configured() {
        let (handles, _dir) = test_handles(); // no Supabase URL
        handles
            .token_store
            .set(TokenEntry {
                access_token: "jwt".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;
        assert!(
            handles.refresh_if_due("u1").await.is_none(),
            "no Supabase URL ⇒ nothing to refresh against"
        );
    }

    #[tokio::test]
    async fn in_session_refresh_stops_on_cancel() {
        // With a valid token the loop parks in its pre-expiry sleep; cancelling must
        // wake it and return (clean shutdown / reconnect).
        let (handles, _dir) = test_handles();
        handles
            .token_store
            .set(TokenEntry {
                access_token: "jwt".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;
        let (token_tx, _rx) = watch::channel(String::new());
        let cancel = CancellationToken::new();
        let stop_session = CancellationToken::new();
        let handle = tokio::spawn(run_in_session_token_refresh(
            handles,
            "u".into(),
            token_tx,
            cancel.clone(),
            stop_session.clone(),
        ));
        cancel.cancel();
        let res = tokio::time::timeout(Duration::from_secs(2), handle).await;
        assert_eq!(
            res.expect("should stop on cancel").unwrap(),
            InSessionRefreshEnd::Stopped
        );
        assert!(
            !stop_session.is_cancelled(),
            "a cancel is not a rejection: the live session is left to its owner"
        );
    }

    /// A session whose refresh token was rejected is ended (its saved sign-in dropped, the
    /// email cleared, "sign in again" reported) only while nothing took over: a sign-in
    /// that filled the store since keeps its saved sign-in, email and status, and so does
    /// whoever cancelled the session (a sign-out, a switch, a sign-in).
    #[tokio::test]
    async fn a_rejected_session_is_ended_only_while_no_sign_in_or_sign_out_took_over() {
        let config = SyncConfig {
            base_url: String::new(),
            anon_key: String::new(),
            schema: "tenant_test".into(),
            collection: String::new(),
            user_id: "u1".into(),
            worker_host: String::new(),
            #[cfg(debug_assertions)]
            access_token: String::new(),
        };
        let signed_in = SyncStatusEvent {
            state: PbState::Connected as i32,
            ..Default::default()
        };
        // What each case checks: was the session ended, and what did it leave.
        let ended = |handles: &OrchestratorHandles, status: &watch::Sender<SyncStatusEvent>| {
            (
                crate::auth::session::load(&*handles.secrets.store_for("tenant_test"), "u1")
                    .is_none(),
                handles.user_email_tx.borrow().is_empty(),
                status.borrow().reason == PbReason::SessionExpired as i32,
            )
        };
        let setup = || {
            let (handles, dir) = test_handles();
            crate::auth::session::save(&*handles.secrets.store_for("tenant_test"), "u1", "rt")
                .unwrap();
            handles
                .user_email_tx
                .send_replace("alice@example.test".into());
            (handles, dir, watch::channel(signed_in.clone()).0)
        };

        // Nothing took over: the session ends as expired.
        let (handles, _dir, status) = setup();
        assert!(end_rejected_session(&handles, &config, &status, &CancellationToken::new()).await);
        assert_eq!(ended(&handles, &status), (true, true, true));

        // A sign-in filled the store after the rejection.
        let (handles, _dir, status) = setup();
        handles
            .token_store
            .set(TokenEntry {
                access_token: "jwt-new-sign-in".into(),
                refresh_token: Some("rt-new-sign-in".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;
        assert!(!end_rejected_session(&handles, &config, &status, &CancellationToken::new()).await);
        assert_eq!(
            ended(&handles, &status),
            (false, false, false),
            "a sign-in that landed after the rejection stands"
        );

        // The session was cancelled.
        let (handles, _dir, status) = setup();
        let cancelled = CancellationToken::new();
        cancelled.cancel();
        assert!(!end_rejected_session(&handles, &config, &status, &cancelled).await);
        assert_eq!(
            ended(&handles, &status),
            (false, false, false),
            "whoever cancelled the session owns what it leaves"
        );
    }

    /// Handles whose refresh grant goes to `supabase_url`, holding a token that is due
    /// for refresh and still authenticates, as a live session's does an hour in.
    async fn live_session_handles(supabase_url: &str) -> (OrchestratorHandles, tempfile::TempDir) {
        let (mut handles, dir) = test_handles();
        handles.supabase_url = supabase_url.to_string();
        handles.anon_key = "anon".into();
        handles
            .token_store
            .set(TokenEntry {
                access_token: "jwt".into(),
                refresh_token: Some("rt-live".into()),
                expires_at: Utc::now() + ChronoDuration::seconds(60),
            })
            .await;
        (handles, dir)
    }

    /// Supabase Auth rejects the refresh token while the session is live (400, a 401
    /// that names the grant, 403, 422): the refresh empties the token store, and the
    /// in-session refresh stops the live service and reports the rejection, for the
    /// loop to end the session as expired. Before, it only stopped itself, and the live
    /// service ran on with no way to renew its token.
    #[tokio::test]
    async fn a_refresh_token_rejected_in_session_stops_the_live_session() {
        let rejections: [(&'static str, &str); 4] = [
            ("400 Bad Request", r#"{"error":"invalid_grant"}"#),
            (
                "401 Unauthorized",
                r#"{"error_code":"refresh_token_not_found"}"#,
            ),
            ("403 Forbidden", r#"{"error":"user_banned"}"#),
            ("422 Unprocessable Entity", "{}"),
        ];
        for (status, body) in rejections {
            let auth = crate::auth::fake_worker::FakeWorker::start().await;
            auth.set_refresh_response(status, body);
            let (handles, _dir) = live_session_handles(&auth.url).await;
            let (token_tx, _rx) = watch::channel(String::new());
            let stop_session = CancellationToken::new();
            let task = tokio::spawn(run_in_session_token_refresh(
                handles.clone(),
                "u1".into(),
                token_tx,
                CancellationToken::new(),
                stop_session.clone(),
            ));
            skip_to_the_in_session_refresh().await;

            let end = tokio::time::timeout(Duration::from_secs(10), task)
                .await
                .unwrap_or_else(|_| panic!("{status}: the in-session refresh ends"))
                .unwrap();
            assert_eq!(end, InSessionRefreshEnd::Rejected, "{status}");
            assert!(
                stop_session.is_cancelled(),
                "{status}: the live service is stopped"
            );
            assert_eq!(auth.refresh_requests().len(), 1, "{status}");
            assert!(
                handles.token_store.current().await.is_none(),
                "{status}: the dead token is gone"
            );
        }
    }

    /// A refresh that fails for a reason that says nothing about the token (an outage,
    /// a throttle, a 401 that does not name the grant, no network) keeps the live
    /// session and its token, and is retried.
    #[tokio::test]
    async fn a_transient_in_session_refresh_failure_keeps_the_live_session() {
        let auth = crate::auth::fake_worker::FakeWorker::start().await;
        let answered = |status: &'static str, body: &'static str| {
            (status, auth.url.clone(), Some((status, body)))
        };
        let cases = [
            answered("503 Service Unavailable", "{}"),
            answered("429 Too Many Requests", "{}"),
            answered("401 Unauthorized", r#"{"message":"Invalid API key"}"#),
            // Nothing listens on port 1.
            ("no network", "http://127.0.0.1:1".to_string(), None),
        ];
        for (case, url, answer) in cases {
            if let Some((status, body)) = answer {
                auth.set_refresh_response(status, body);
            }
            let (handles, _dir) = live_session_handles(&url).await;
            let (token_tx, _rx) = watch::channel(String::new());
            let (cancel, stop_session) = (CancellationToken::new(), CancellationToken::new());
            let task = tokio::spawn(run_in_session_token_refresh(
                handles.clone(),
                "u1".into(),
                token_tx,
                cancel.clone(),
                stop_session.clone(),
            ));
            skip_to_the_in_session_refresh().await;

            // The failure is recorded on the refresh gate, which the retry waits out.
            let deadline = Instant::now() + Duration::from_secs(10);
            while handles.refresh_lock.lock().await.retry_at().is_none() {
                assert!(
                    Instant::now() < deadline,
                    "{case}: the refresh is attempted"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(!task.is_finished(), "{case}: the refresh is retried");
            assert!(
                !stop_session.is_cancelled(),
                "{case}: the live service keeps running"
            );
            let entry = handles
                .token_store
                .current()
                .await
                .unwrap_or_else(|| panic!("{case}: the token is kept"));
            assert_eq!(entry.refresh_token.as_deref(), Some("rt-live"), "{case}");
            cancel.cancel();
            assert_eq!(task.await.unwrap(), InSessionRefreshEnd::Stopped, "{case}");
        }
    }

    /// The cloud's "JWT expired" is kept while the forced refresh fails transiently, so the
    /// refresh is tried again; it is dropped once a refresh succeeds.
    #[tokio::test]
    async fn the_recorded_expiry_survives_a_failed_forced_refresh() {
        let auth = crate::auth::fake_worker::FakeWorker::start().await;
        auth.set_refresh_response("503 Service Unavailable", "{}");
        let (handles, _dir) = live_session_handles(&auth.url).await;
        let (token_tx, _rx) = watch::channel(String::new());
        let cancel = CancellationToken::new();
        let task = tokio::spawn(run_in_session_token_refresh(
            handles.clone(),
            "u1".into(),
            token_tx,
            cancel.clone(),
            CancellationToken::new(),
        ));
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        handles.sync_state.lock().await.note_jwt_expired();
        skip_to_the_in_session_refresh().await;
        let deadline = Instant::now() + Duration::from_secs(10);
        while handles.refresh_lock.lock().await.retry_at().is_none() {
            assert!(Instant::now() < deadline, "the forced refresh is attempted");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            handles.sync_state.lock().await.jwt_expired_reported(),
            "a refresh that failed does not drop the recorded refusal"
        );
        assert_eq!(
            handles.sync_state.lock().await.sign_in_expiry_next(),
            Some(SignInNext::RetryLater),
            "the status says the refresh will be tried again"
        );
        cancel.cancel();
        assert_eq!(task.await.unwrap(), InSessionRefreshEnd::Stopped);
    }

    /// The cloud says the token expired and the refresh token is dead: the status asks for a
    /// new sign-in, and the refusal is not kept to drive another refresh.
    #[tokio::test]
    async fn a_dead_refresh_token_after_an_expiry_asks_for_a_new_sign_in() {
        let auth = crate::auth::fake_worker::FakeWorker::start().await;
        auth.set_refresh_response("400 Bad Request", r#"{"error":"invalid_grant"}"#);
        let (handles, _dir) = live_session_handles(&auth.url).await;
        handles.sync_state.lock().await.note_jwt_expired();
        let (token_tx, _rx) = watch::channel(String::new());
        let task = tokio::spawn(run_in_session_token_refresh(
            handles.clone(),
            "u1".into(),
            token_tx,
            CancellationToken::new(),
            CancellationToken::new(),
        ));
        skip_to_the_in_session_refresh().await;
        let end = tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .expect("the in-session refresh ends")
            .unwrap();
        assert_eq!(end, InSessionRefreshEnd::Rejected);
        let st = handles.sync_state.lock().await;
        assert_eq!(st.sign_in_expiry_next(), Some(SignInNext::SignInAgain));
        assert!(!st.jwt_expired_reported());
        assert!(st.status_notice().unwrap().contains("Sign in again"));
    }

    /// A refresh that succeeds after the cloud said the token expired ends the expiry.
    #[tokio::test]
    async fn a_refresh_that_succeeds_ends_the_expiry() {
        let auth = crate::auth::fake_worker::FakeWorker::start().await;
        let (handles, _dir) = live_session_handles(&auth.url).await;
        handles.sync_state.lock().await.note_jwt_expired();
        let (token_tx, _rx) = watch::channel(String::new());
        let cancel = CancellationToken::new();
        let task = tokio::spawn(run_in_session_token_refresh(
            handles.clone(),
            "u1".into(),
            token_tx,
            cancel.clone(),
            CancellationToken::new(),
        ));
        skip_to_the_in_session_refresh().await;
        let deadline = Instant::now() + Duration::from_secs(10);
        while handles
            .sync_state
            .lock()
            .await
            .sign_in_expiry_next()
            .is_some()
        {
            assert!(
                Instant::now() < deadline,
                "the expiry ends with the refresh"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        cancel.cancel();
        assert_eq!(task.await.unwrap(), InSessionRefreshEnd::Stopped);
    }

    /// The Mac sleeps past the token's expiry: tokio's clock stands still while the wall
    /// clock jumps, so a wait worked out once from the wall clock would run on for most of
    /// an hour. The wall clock moves here by giving the store a token whose expiry is
    /// already past, while the timer only advances by half a minute; the refresh must
    /// go out at the next look at the wall clock.
    #[tokio::test]
    async fn a_token_that_expired_while_the_timer_stood_still_is_refreshed_within_a_tick() {
        let auth = crate::auth::fake_worker::FakeWorker::start().await;
        let (handles, _dir) = live_session_handles(&auth.url).await;
        let entry = |expires_in: i64| TokenEntry {
            access_token: "jwt".into(),
            refresh_token: Some("rt-live".into()),
            expires_at: Utc::now() + ChronoDuration::seconds(expires_in),
        };
        handles.token_store.set(entry(3600)).await;
        let (token_tx, _rx) = watch::channel(String::new());
        let cancel = CancellationToken::new();
        let task = tokio::spawn(run_in_session_token_refresh(
            handles.clone(),
            "u1".into(),
            token_tx,
            cancel.clone(),
            CancellationToken::new(),
        ));
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        handles.token_store.set(entry(-3600)).await;
        skip_to_the_in_session_refresh().await;

        let deadline = Instant::now() + Duration::from_secs(10);
        while auth.refresh_requests().is_empty() {
            assert!(
                Instant::now() < deadline,
                "an expired token is refreshed at the next look at the wall clock"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        cancel.cancel();
        assert_eq!(task.await.unwrap(), InSessionRefreshEnd::Stopped);
    }

    /// The cloud answers "JWT expired" for a token the wall clock still calls fresh (a
    /// skewed clock): the session refreshes once, at the next look, and a cloud that
    /// keeps saying so does not start a refresh loop.
    #[tokio::test]
    async fn a_cloud_answer_that_the_token_expired_refreshes_once_and_never_loops() {
        let auth = crate::auth::fake_worker::FakeWorker::start().await;
        let (handles, _dir) = live_session_handles(&auth.url).await;
        handles
            .token_store
            .set(TokenEntry {
                access_token: "jwt".into(),
                refresh_token: Some("rt-live".into()),
                expires_at: Utc::now() + ChronoDuration::seconds(3600),
            })
            .await;
        let (token_tx, _rx) = watch::channel(String::new());
        let cancel = CancellationToken::new();
        let task = tokio::spawn(run_in_session_token_refresh(
            handles.clone(),
            "u1".into(),
            token_tx,
            cancel.clone(),
            CancellationToken::new(),
        ));
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        skip_to_the_in_session_refresh().await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            auth.refresh_requests().is_empty(),
            "a fresh token is not refreshed without the cloud saying so"
        );

        handles.sync_state.lock().await.note_jwt_expired();
        skip_to_the_in_session_refresh().await;
        let deadline = Instant::now() + Duration::from_secs(10);
        while auth.refresh_requests().is_empty() {
            assert!(Instant::now() < deadline, "the refusal makes a refresh");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // The cloud refuses the new token as well, again and again.
        for _ in 0..3 {
            handles.sync_state.lock().await.note_jwt_expired();
            skip_to_the_in_session_refresh().await;
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        assert_eq!(auth.refresh_requests().len(), 1, "no refresh loop");
        cancel.cancel();
        assert_eq!(task.await.unwrap(), InSessionRefreshEnd::Stopped);
    }

    #[tokio::test]
    async fn wait_or_cancel_returns_immediately_on_cancellation() {
        let cancel = CancellationToken::new();
        cancel.cancel();
        let start = Instant::now();
        wait_or_cancel(&cancel, Duration::from_secs(60)).await;
        assert!(start.elapsed() < Duration::from_millis(100));
    }

    #[tokio::test]
    async fn wait_or_cancel_sleeps_when_not_cancelled() {
        let cancel = CancellationToken::new();
        let start = Instant::now();
        wait_or_cancel(&cancel, Duration::from_millis(50)).await;
        let elapsed = start.elapsed();
        assert!(elapsed >= Duration::from_millis(40));
        assert!(elapsed < Duration::from_millis(500));
    }

    /// S3: resuming a persisted session loads the saved refresh token into the
    /// bus as an already-expired entry (so the proactive refresh fires at once and
    /// mints a fresh JWT) — the contract the no-UI
    /// auto-auth launch depends on.
    #[tokio::test]
    async fn seed_resumed_session_loads_refresh_token_into_bus() {
        let (handles, _dir) = test_handles();
        let before = Utc::now();
        seed_resumed_session(
            &handles,
            crate::auth::session::PersistedSession {
                refresh_token: "rt-resume".into(),
            },
        )
        .await;

        let entry = handles.token_store.current().await.expect("token seeded");
        assert_eq!(entry.refresh_token.as_deref(), Some("rt-resume"));
        assert!(
            entry.access_token.is_empty(),
            "no JWT yet — the refresh grant mints it"
        );
        assert!(
            entry.expires_at <= Utc::now() && entry.expires_at >= before,
            "seeded already-expired so the first refresh tick fires immediately"
        );
    }

    /// Only an access token that has not expired starts a session after a failed
    /// refresh: not the seeded entry of a resumed session, nor an expired token.
    #[test]
    fn only_an_unexpired_access_token_authenticates() {
        let now = ts("2026-06-16T10:00:00+00:00");
        let entry = |access_token: &str, expires_at| TokenEntry {
            access_token: access_token.into(),
            refresh_token: Some("rt".into()),
            expires_at,
        };
        assert!(authenticates(
            &entry("jwt", now + ChronoDuration::minutes(2)),
            now
        ));
        assert!(!authenticates(
            &entry("", now + ChronoDuration::hours(1)),
            now
        ));
        assert!(!authenticates(&entry("jwt", now), now));
        assert!(!authenticates(
            &entry("jwt", now - ChronoDuration::minutes(5)),
            now
        ));
    }

    /// sync#463 regression: sign-out must not just stop OBSERVING `svc.run()` — it
    /// must cancel it and wait for its own graceful shutdown to finish. `run` here
    /// stands in for a real `SupabaseSyncService::run()`: it blocks until it sees
    /// `svc_cancel` fire, then does its own teardown work (recorded in
    /// `torn_down`) before returning — exactly the shape `run()` has (join its
    /// spawned realtime/apply/push tasks, then return). The bug this guards
    /// against: a bare `tokio::select! { r = run => r, _ = signout_rx.changed() =>
    /// Ok(()) }` drops `run` the instant sign-out fires, which drops the
    /// `JoinHandle`s it holds WITHOUT aborting the tasks they name — so `run`'s own
    /// teardown code, sitting just past the await point that got dropped, never
    /// executes, and the old session's tasks keep running unjoined (see this
    /// function's doc comment).
    #[tokio::test]
    async fn run_until_signed_out_awaits_the_runs_own_graceful_shutdown() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let svc_cancel = CancellationToken::new();
        let torn_down = Arc::new(AtomicBool::new(false));
        let torn_down_in_run = torn_down.clone();
        let cancel_in_run = svc_cancel.clone();
        let run = async move {
            cancel_in_run.cancelled().await;
            // Stand-in for `run()` joining its spawned sub-tasks after observing
            // cancellation — give the scheduler a real chance to run something
            // else first, so a shape that merely stops polling (rather than
            // driving this future to completion) would visibly fail to reach it.
            tokio::task::yield_now().await;
            tokio::task::yield_now().await;
            torn_down_in_run.store(true, Ordering::SeqCst);
            Ok(())
        };

        let (signout_tx, mut signout_rx) = watch::channel(0u64);
        signout_rx.borrow_and_update();

        let signaler = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            let _ = signout_tx.send(1);
        });

        let result = run_until_signed_out(run, &svc_cancel, &mut signout_rx).await;
        signaler.await.unwrap();

        assert!(result.is_ok(), "sign-out tears down cleanly: Ok(())");
        assert!(
            svc_cancel.is_cancelled(),
            "sign-out must cancel svc_cancel so run()'s own tasks observe it"
        );
        assert!(
            torn_down.load(Ordering::SeqCst),
            "run_until_signed_out must await run() to its own real completion — a \
             dropped future never reaches its post-cancellation teardown, which is \
             exactly the leak sync#463 reports"
        );
    }

    /// The non-sign-out path: when `run` finishes on its own, its result passes
    /// through untouched and `svc_cancel` is left alone (a switch or shutdown
    /// cancels it elsewhere — sign-out has no reason to).
    #[tokio::test]
    async fn run_until_signed_out_passes_through_runs_own_result_when_uninterrupted() {
        let svc_cancel = CancellationToken::new();
        let run = async { Ok(()) };
        let (_signout_tx, mut signout_rx) = watch::channel(0u64);
        signout_rx.borrow_and_update();

        let result = run_until_signed_out(run, &svc_cancel, &mut signout_rx).await;

        assert!(result.is_ok());
        assert!(
            !svc_cancel.is_cancelled(),
            "no sign-out fired — svc_cancel must stay untouched"
        );
    }

    /// The push sweep uploads the ordinary nodes of a bound, consented database and
    /// nothing of the settings node or its `has_role` edge: no request names either,
    /// whatever its state. The control is that the sweep did push the other nodes.
    #[tokio::test]
    async fn the_push_sweep_never_uploads_the_settings_node_or_its_edge() {
        use nodespace_core::{Node, SqliteStore};
        use nodespace_sync::device_local::SETTINGS_NODE_ID;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(SqliteStore::new(dir.path().join("db")).await.unwrap());
        let ns = Arc::new(
            NodeService::new_with_extensions(
                &mut store,
                crate::sync_settings::daemon_extensions().data(),
            )
            .await
            .unwrap(),
        );
        crate::sync_settings::set_bound_tenant(&ns, "tenant_test", "collection-a")
            .await
            .unwrap();
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        let ordinary = ns
            .create_node(Node::new(
                "text".into(),
                "an ordinary node".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        let owner = ns.get_local_person().await.unwrap().expect("an owner").id;

        let script: Arc<CloudScript> = Arc::new(|method, path| match method {
            "POST" if path.starts_with("/rest/v1/rpc/insert_node_with_member_of") => {
                (204, String::new())
            }
            "POST" => (201, String::new()),
            _ => (200, "[]".to_string()),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, _state) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));

        ctx.push_unsynced_once("jwt", &CancellationToken::new())
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        assert!(
            requests.iter().any(|(_, _, body)| body.contains(&ordinary)),
            "the sweep pushed the ordinary node: {requests:?}"
        );
        assert!(
            requests.iter().any(|(_, _, body)| body.contains(&owner)),
            "the sweep pushed the owner's person node: {requests:?}"
        );
        for (method, path, body) in &requests {
            assert!(
                !path.contains(SETTINGS_NODE_ID)
                    && !body.contains(SETTINGS_NODE_ID)
                    && !body.contains("has_role"),
                "a request named the settings node or its edge: {method} {path} {body}"
            );
        }
    }

    // ── Conflict journal in the sweep (ADR-096 §7) ────────────────────────────────

    use nodespace_sync::conflict_handling::{BoxFut, LocalResolver};

    fn test_journal(dir: &std::path::Path) -> Arc<ConflictJournal> {
        Arc::new(ConflictJournal::at(
            dir.join("journal.jsonl"),
            ConflictJournal::DEFAULT_MAX_BYTES,
            nodespace_sync::conflict_journal::notice_channel(),
        ))
    }

    /// Records what the sweep asked the local side to do.
    struct RecordingLocal {
        active: bool,
        calls: std::sync::Mutex<Vec<(String, LocalAction)>>,
    }

    impl LocalResolver for RecordingLocal {
        fn drop_preview<'a>(
            &'a self,
            _id: &'a str,
        ) -> BoxFut<'a, anyhow::Result<Vec<nodespace_sync::conflict_handling::LostNode>>> {
            Box::pin(async move { Ok(Vec::new()) })
        }
        fn identity_active(&self) -> BoxFut<'_, bool> {
            Box::pin(async move { self.active })
        }
        fn replace_with_cloud<'a>(
            &'a self,
            id: &'a str,
            _at: Option<i64>,
        ) -> BoxFut<'a, anyhow::Result<bool>> {
            Box::pin(async move {
                self.calls
                    .lock()
                    .unwrap()
                    .push((id.to_string(), LocalAction::ReplaceWithCloud));
                Ok(true)
            })
        }
        fn drop_local<'a>(
            &'a self,
            id: &'a str,
            _at: Option<i64>,
            _journaled: &'a nodespace_sync::conflict_handling::Journaled,
            _created: &'a nodespace_sync::conflict_handling::JournaledCreated,
        ) -> BoxFut<'a, anyhow::Result<bool>> {
            Box::pin(async move {
                self.calls
                    .lock()
                    .unwrap()
                    .push((id.to_string(), LocalAction::DropLocal));
                Ok(true)
            })
        }
    }

    /// The owner's seeded person node: the cloud refuses every person through the node
    /// RPC and, when it already holds the id (the sign-in bind created it), the sweep
    /// must treat it as present: no insert attempt, no `rls` conflict, no drop. When
    /// the cloud does not hold it, a repeated refusal still never drops the person.
    #[tokio::test]
    async fn push_sweep_never_inserts_or_drops_the_owners_person_node() {
        for cloud_holds_it in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
            let person = ns
                .query_nodes_by_type("person", false)
                .await
                .unwrap()
                .remove(0)
                .id;
            let person_for_script = person.clone();
            let script: Arc<CloudScript> = Arc::new(move |method, path| {
                match method {
                "POST" if path.starts_with("/rest/v1/rpc/insert_node_with_member_of") => (
                    403,
                    r#"{"code":"42501","message":"not authorized to insert a person node via insert_node_with_member_of","hint":"access_refused"}"#
                        .to_string(),
                ),
                "GET" if cloud_holds_it
                    && path.starts_with("/rest/v1/nodes")
                    && path.contains(&format!("id=eq.{person_for_script}")) =>
                {
                    (
                        200,
                        r#"[{"version":1,"modified_at":"2026-10-09T15:00:00+00:00","is_deleted":false,"relationships":[]}]"#
                            .to_string(),
                    )
                }
                _ => (200, "[]".to_string()),
            }
            });
            let (base, seen) = spawn_scripted_cloud(script).await;
            let (mut ctx, _state) =
                scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
            let journal = test_journal(dir.path());
            let local = Arc::new(RecordingLocal {
                active: true,
                calls: Default::default(),
            });
            ctx.conflicts = Some(
                ConflictHandling::new(journal.clone(), local.clone())
                    .with_repeat_gap(std::time::Duration::ZERO),
            );

            for _ in 0..3 {
                ctx.push_unsynced_once("jwt", &CancellationToken::new())
                    .await
                    .unwrap();
            }

            assert!(
                local
                    .calls
                    .lock()
                    .unwrap()
                    .iter()
                    .all(|(n, _)| *n != person),
                "the person is never dropped (cloud holds it: {cloud_holds_it})"
            );
            assert!(
                journal.read_all().iter().all(|e| e.node_id != person),
                "no conflict is journaled for the person (cloud holds it: {cloud_holds_it})"
            );
            assert!(ns.get_node(&person).await.unwrap().is_some());
            if cloud_holds_it {
                assert!(
                    seen.lock()
                        .unwrap()
                        .iter()
                        .filter(|(_, path, _)| path.starts_with("/rest/v1/rpc/"))
                        .all(|(_, _, body)| !body.contains(&person)),
                    "no insert is attempted for a person the cloud holds"
                );
            }
        }
    }

    /// A contact (a person node nobody bound) is uploaded by the sweep as a plain
    /// `POST nodes` row: not through the membership RPC (the cloud refuses every
    /// person there), and with no `member_of` edge, so it is never a member of anything.
    /// When the cloud refuses it, the node stays (never dropped, never poisoned) and the
    /// refusal is reported once for the process.
    #[tokio::test]
    async fn push_sweep_uploads_a_contact_as_a_plain_row_and_reports_a_refusal_once() {
        for refused in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
            let contact = ns
                .create_node(nodespace_core::Node::new(
                    "person".into(),
                    String::new(),
                    serde_json::json!({ "person": { "first_name": "Ada" } }),
                ))
                .await
                .unwrap();
            let script: Arc<CloudScript> = Arc::new(move |method, path| {
                match method {
                "POST" if path.starts_with("/rest/v1/rpc/insert_node_with_member_of") => (
                    403,
                    r#"{"code":"42501","message":"not authorized to insert a person node via insert_node_with_member_of","hint":"access_refused"}"#
                        .to_string(),
                ),
                "POST" if refused && path == "/rest/v1/nodes" => (
                    403,
                    r#"{"code":"42501","message":"new row violates row-level security policy for table \"nodes\""}"#
                        .to_string(),
                ),
                "POST" => (201, String::new()),
                _ => (200, "[]".to_string()),
            }
            });
            let (base, seen) = spawn_scripted_cloud(script).await;
            let (ctx, state) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));

            for _ in 0..3 {
                ctx.push_unsynced_once("jwt", &CancellationToken::new())
                    .await
                    .unwrap();
            }

            let requests = seen.lock().unwrap().clone();
            let contact_posts: Vec<_> = requests
                .iter()
                .filter(|(m, p, b)| m == "POST" && p == "/rest/v1/nodes" && b.contains(&contact))
                .collect();
            assert!(
                !contact_posts.is_empty(),
                "the contact goes out as a plain nodes row (refused: {refused}): {requests:?}"
            );
            for (_, path, body) in &requests {
                assert!(
                    !(path.contains("rpc/insert_node_with_member_of") && body.contains(&contact)),
                    "no membership RPC for a contact: {path} {body}"
                );
                assert!(
                    !(path.contains("relationships") && body.contains(&contact)),
                    "no membership edge for a contact: {path} {body}"
                );
            }
            assert!(ns.get_node(&contact).await.unwrap().is_some());
            let v = ns.get_node(&contact).await.unwrap().unwrap().version.max(0) as u64;
            let unsynced = state
                .lock()
                .await
                .find_unsynced_nodes(&std::collections::HashMap::from([(contact.clone(), v)]));
            assert_eq!(
                unsynced.contains(&contact),
                refused,
                "synced exactly when the cloud took it"
            );
            if refused {
                assert!(
                    !nodespace_sync::migration::push::first_refusal_report(&contact),
                    "the sweep already reported this refusal"
                );
            }
        }
    }

    /// A first-sync INSERT the database refuses (`42501`): the sweep drops the local
    /// node like a lost-access subtree and journals it with cause `rls` — unless the
    /// identity is no longer an active member, which short-circuits both.
    #[tokio::test]
    async fn push_sweep_rls_rejected_insert_drops_local_and_journals_rls() {
        for active in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let (ns, id) = local_node_with_edits(dir.path(), &["private draft"]).await;
            let script: Arc<CloudScript> = Arc::new(|method, path| match method {
                "POST" if path.starts_with("/rest/v1/rpc/insert_node_with_member_of") => (
                    403,
                    r#"{"code":"42501","message":"new row violates row-level security policy"}"#
                        .to_string(),
                ),
                _ => (200, "[]".to_string()),
            });
            let (base, _seen) = spawn_scripted_cloud(script).await;
            let (mut ctx, _state) =
                scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
            let journal = test_journal(dir.path());
            let local = Arc::new(RecordingLocal {
                active,
                calls: Default::default(),
            });
            ctx.conflicts = Some(
                ConflictHandling::new(journal.clone(), local.clone())
                    .with_repeat_gap(std::time::Duration::ZERO),
            );

            // First refusal: the node stays (membership may not have propagated).
            ctx.push_unsynced_once("jwt", &CancellationToken::new())
                .await
                .unwrap();
            assert!(
                local.calls.lock().unwrap().is_empty() && journal.read_all().is_empty(),
                "a first refusal drops and journals nothing"
            );
            // Second refusal: now it is dropped.
            ctx.push_unsynced_once("jwt", &CancellationToken::new())
                .await
                .unwrap();

            // The seed scaffolding in a fresh database is rejected too; look at the
            // node this test created.
            let recorded: Vec<_> = journal
                .read_all()
                .into_iter()
                .filter(|e| e.node_id == id)
                .collect();
            let calls: Vec<_> = local
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(n, _)| *n == id)
                .cloned()
                .collect();
            if active {
                assert_eq!(recorded.len(), 1, "{recorded:?}");
                assert_eq!(recorded[0].cause, ConflictCause::Rls);
                assert_eq!(recorded[0].losing_content.as_deref(), Some("private draft"));
                assert_eq!(calls, vec![(id.clone(), LocalAction::DropLocal)]);
            } else {
                assert!(
                    journal.read_all().is_empty(),
                    "inactive identity journals nothing"
                );
                assert!(
                    local.calls.lock().unwrap().is_empty(),
                    "inactive identity drops nothing"
                );
            }
        }
    }
    // ── Parent link heal (#733) ───────────────────────────────────────────────────

    /// A document imported the way `nodespace import` writes it: one bulk insert of a
    /// root and two children. Returns `(root, [child, child])`, every one marked synced
    /// at its local version, as the live push leaves them (it inserts each node as a
    /// plain row and never sends the link).
    async fn imported_document_marked_synced(
        ns: &Arc<NodeService>,
        sync_state: &Arc<Mutex<SyncStateManager>>,
    ) -> (String, Vec<String>) {
        let rows = vec![
            (
                "00000000-0000-4000-8000-0000000000a1".to_string(),
                "text".to_string(),
                "# Heading".to_string(),
                None,
                1.0,
                serde_json::json!({}),
            ),
            (
                "00000000-0000-4000-8000-0000000000a2".to_string(),
                "text".to_string(),
                "child one".to_string(),
                Some("00000000-0000-4000-8000-0000000000a1".to_string()),
                1.0,
                serde_json::json!({}),
            ),
            (
                "00000000-0000-4000-8000-0000000000a3".to_string(),
                "text".to_string(),
                "child two".to_string(),
                Some("00000000-0000-4000-8000-0000000000a1".to_string()),
                2.0,
                serde_json::json!({}),
            ),
        ];
        ns.bulk_create_hierarchy_trusted(rows).await.unwrap();
        let ids = [
            "00000000-0000-4000-8000-0000000000a1",
            "00000000-0000-4000-8000-0000000000a2",
            "00000000-0000-4000-8000-0000000000a3",
        ];
        for id in ids {
            let node = ns.get_node(id).await.unwrap().expect("imported node");
            let mut st = sync_state.lock().await;
            st.mark_synced(id, node.version.max(1) as u64);
            st.confirm_local(id, node.version.max(1) as u64);
        }
        (
            ids[0].to_string(),
            vec![ids[1].to_string(), ids[2].to_string()],
        )
    }

    fn edge_posts(seen: &[(String, String, String)]) -> Vec<String> {
        seen.iter()
            .filter(|(m, p, _)| m == "POST" && p.contains("/relationships"))
            .map(|(_, _, b)| b.clone())
            .collect()
    }

    /// The imported children are synced rows with no parent link in the cloud: the heal
    /// writes the link for each, under the parent, and reports nothing deferred.
    #[tokio::test]
    async fn parent_link_heal_writes_the_links_a_bulk_import_never_announced() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let script: Arc<CloudScript> = Arc::new(|method, _path| match method {
            "POST" => (201, String::new()),
            _ => (200, "[]".to_string()),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let (root, kids) = imported_document_marked_synced(&ns, &sync_state).await;

        let heal = ctx
            .heal_parent_edges("jwt", &CancellationToken::new(), None)
            .await
            .unwrap();

        let posts = edge_posts(&seen.lock().unwrap());
        for kid in &kids {
            assert!(
                posts.iter().any(|b| b.contains(kid) && b.contains(&root)),
                "the link {root} -> {kid} is written: {posts:?}"
            );
        }
        assert_eq!(heal.pushed, 2);
        assert!(heal.deferred.is_empty(), "{:?}", heal.deferred);
    }

    /// A child the cloud already links is left alone: re-writing it would replace the
    /// link's real sibling order with a position.
    #[tokio::test]
    async fn parent_link_heal_leaves_existing_links_alone() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let script: Arc<CloudScript> = Arc::new(|method, _path| {
            match method {
            "POST" => (201, String::new()),
            _ => (
                200,
                r#"[{"out_node":"00000000-0000-4000-8000-0000000000a2"},{"out_node":"00000000-0000-4000-8000-0000000000a3"}]"#
                    .to_string(),
            ),
        }
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        imported_document_marked_synced(&ns, &sync_state).await;

        let heal = ctx
            .heal_parent_edges("jwt", &CancellationToken::new(), None)
            .await
            .unwrap();

        assert!(edge_posts(&seen.lock().unwrap()).is_empty());
        assert_eq!(heal.pushed, 0);
    }

    /// A child (or parent) the cloud may not hold yet takes no link: the foreign key
    /// would refuse it. It is deferred for a later pass and nothing is sent.
    #[tokio::test]
    async fn parent_link_heal_defers_children_the_cloud_does_not_hold_yet() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let script: Arc<CloudScript> = Arc::new(|method, _path| match method {
            "POST" => (201, String::new()),
            _ => (200, "[]".to_string()),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let (_root, kids) = imported_document_marked_synced(&ns, &sync_state).await;
        // The second child's push has not landed (its mark is gone).
        sync_state.lock().await.remove_node(&kids[1]);

        let heal = ctx
            .heal_parent_edges("jwt", &CancellationToken::new(), None)
            .await
            .unwrap();

        assert_eq!(heal.deferred, HashSet::from([kids[1].clone()]));
        let posts = edge_posts(&seen.lock().unwrap());
        assert!(
            posts.iter().all(|b| !b.contains(&kids[1])),
            "no link for the child the cloud lacks: {posts:?}"
        );
    }

    /// An admitted chat nested under a shared page locally has no parent link to heal
    /// (the policy never lets that edge out). The heal leaves it out: the cloud is not
    /// asked about the chat's link, and no edge from the page to the chat is written,
    /// so it does not come round again on every connect. The chat's own messages (both
    /// ends admitted) are still healed.
    #[tokio::test]
    async fn parent_link_heal_leaves_an_admitted_chat_under_a_shared_page_alone() {
        let dir = tempfile::tempdir().unwrap();
        let ns = local_graph_with_a_chat(dir.path()).await;
        let script: Arc<CloudScript> = Arc::new(|method, _path| match method {
            "POST" => (201, String::new()),
            _ => (200, "[]".to_string()),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (mut ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let gate = gate_for(&ns, true);
        ctx.writer = ctx.writer.clone().with_chat_gate(gate.clone());
        ctx.chat_gate = gate;
        ctx.writer
            .typed_wire()
            .set_level(nodespace_sync::typed_wire::REQUIRED_LEVEL);
        for id in [ORDINARY_PAGE, ORDINARY_NOTE, CHAT_ID, CHAT_MSG, CHAT_NOTE] {
            let node = ns.get_node(id).await.unwrap().expect("node");
            let mut st = sync_state.lock().await;
            st.mark_synced(id, node.version.max(1) as u64);
            st.confirm_local(id, node.version.max(1) as u64);
        }

        ctx.heal_parent_edges("jwt", &CancellationToken::new(), None)
            .await
            .unwrap();

        let requests = seen.lock().unwrap().clone();
        assert!(
            requests
                .iter()
                .filter(|(m, p, _)| m == "GET" && p.contains("out_node="))
                .all(|(_, p, _)| !p.contains(CHAT_ID)),
            "the cloud is not asked about the chat's link: {requests:?}"
        );
        assert!(
            edge_posts(&requests)
                .iter()
                .all(|b| !(b.contains(ORDINARY_PAGE) && b.contains(CHAT_ID))),
            "no edge from the shared page to the chat: {requests:?}"
        );
        assert!(
            edge_posts(&requests)
                .iter()
                .any(|b| b.contains(ORDINARY_NOTE)),
            "the ordinary note is still healed"
        );
    }

    /// Restricted to a burst's nodes, the heal looks at those and nothing else: a root
    /// has no parent link to heal, so no request is made.
    #[tokio::test]
    async fn parent_link_heal_for_a_burst_only_looks_at_the_burst() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let (base, seen) = spawn_scripted_cloud(Arc::new(|_, _| (200, "[]".to_string()))).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let (root, kids) = imported_document_marked_synced(&ns, &sync_state).await;

        let only_root = HashSet::from([root.clone()]);
        let heal = ctx
            .heal_parent_edges("jwt", &CancellationToken::new(), Some(&only_root))
            .await
            .unwrap();
        assert_eq!(heal.pushed, 0);
        assert!(seen.lock().unwrap().is_empty(), "a root needs no link");

        let only_kid = HashSet::from([kids[0].clone()]);
        ctx.heal_parent_edges("jwt", &CancellationToken::new(), Some(&only_kid))
            .await
            .unwrap();
        assert!(
            !edge_posts(&seen.lock().unwrap()).is_empty(),
            "a created child with no link gets one"
        );
    }

    /// Nothing is pushed until the person has opted in to sync.
    #[tokio::test]
    async fn parent_link_heal_sends_nothing_while_sync_is_disabled() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let (base, seen) = spawn_scripted_cloud(Arc::new(|_, _| (200, "[]".to_string()))).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        imported_document_marked_synced(&ns, &sync_state).await;
        crate::sync_settings::set_sync_enabled(&ns, false)
            .await
            .unwrap();

        ctx.heal_parent_edges("jwt", &CancellationToken::new(), None)
            .await
            .unwrap();
        assert!(seen.lock().unwrap().is_empty());
    }
    /// A parent's pass writes the links of all its children: a sibling the cloud does
    /// not hold yet must not be among them, or its foreign key fails the whole pass.
    #[tokio::test]
    async fn parent_link_heal_leaves_an_unsynced_sibling_out_of_the_parents_pass() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let script: Arc<CloudScript> = Arc::new(|method, _path| match method {
            "POST" => (201, String::new()),
            _ => (200, "[]".to_string()),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let (_root, kids) = imported_document_marked_synced(&ns, &sync_state).await;
        sync_state.lock().await.remove_node(&kids[1]);

        // Only the first child is a candidate; the second is its unsynced sibling.
        let only = HashSet::from([kids[0].clone()]);
        ctx.heal_parent_edges("jwt", &CancellationToken::new(), Some(&only))
            .await
            .unwrap();

        let posts = edge_posts(&seen.lock().unwrap());
        assert!(posts.iter().any(|b| b.contains(&kids[0])), "{posts:?}");
        assert!(
            posts.iter().all(|b| !b.contains(&kids[1])),
            "no link for the sibling the cloud lacks: {posts:?}"
        );
    }

    /// Spawn the sweep loop over a scripted cloud and return what it needs to be driven.
    fn spawn_sweep_loop(
        ctx: PushSweepContext,
        events: broadcast::Receiver<EventEnvelope>,
    ) -> (CancellationToken, tokio::task::JoinHandle<()>) {
        let (_token_tx, token_rx) = watch::channel("jwt".to_string());
        let (_enable_tx, enable_rx) = watch::channel(0u64);
        let cancel = CancellationToken::new();
        let task = {
            let cancel = cancel.clone();
            tokio::spawn(async move {
                let _keep = (_token_tx, _enable_tx);
                ctx.run(
                    token_rx,
                    events,
                    enable_rx,
                    PushRetrySignals::new(Arc::new(Notify::new()), Arc::new(Notify::new())),
                    cancel,
                )
                .await
            })
        };
        (cancel, task)
    }

    /// The connect-time heal repairs links lost before this fix: a database whose
    /// imported notes were all marked synced without a link gets them on connect.
    #[tokio::test]
    async fn the_connect_time_heal_restores_links_missing_in_the_cloud() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let script: Arc<CloudScript> = Arc::new(|method, _path| match method {
            "POST" => (201, String::new()),
            _ => (200, "[]".to_string()),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let (_root, kids) = imported_document_marked_synced(&ns, &sync_state).await;
        let events = ns.subscribe_to_events();

        let (cancel, task) = spawn_sweep_loop(ctx, events);
        let landed = until_true(|| {
            let posts = edge_posts(&seen.lock().unwrap());
            kids.iter().all(|k| posts.iter().any(|b| b.contains(k)))
        })
        .await;
        cancel.cancel();
        let _ = task.await;
        assert!(
            landed,
            "the connect heal wrote both links: {:?}",
            edge_posts(&seen.lock().unwrap())
        );
    }

    /// A document imported while connected: the live push marks every node synced and
    /// sends no link, and the loop's heal (after the burst settles) sends them.
    #[tokio::test]
    async fn the_loop_heals_the_links_of_a_burst_of_created_nodes() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let script: Arc<CloudScript> = Arc::new(|method, _path| match method {
            "POST" => (201, String::new()),
            _ => (200, "[]".to_string()),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let events = ns.subscribe_to_events();
        let (cancel, task) = spawn_sweep_loop(ctx, events);
        // Past the connect-time heal, which finds nothing to do.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(edge_posts(&seen.lock().unwrap()).is_empty());

        // The import (a bulk insert: node events only), then the live push's marks.
        let (_root, kids) = imported_document_marked_synced(&ns, &sync_state).await;

        let landed = until_true(|| {
            let posts = edge_posts(&seen.lock().unwrap());
            kids.iter().all(|k| posts.iter().any(|b| b.contains(k)))
        })
        .await;
        cancel.cancel();
        let _ = task.await;
        assert!(
            landed,
            "the burst heal wrote both links: {:?}",
            edge_posts(&seen.lock().unwrap())
        );
    }

    /// Poll `cond` for up to 15 seconds (the burst debounce is 3).
    async fn until_true(cond: impl Fn() -> bool) -> bool {
        for _ in 0..150 {
            if cond() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        cond()
    }
    /// A connect-time check that cannot reach the cloud is retried, not dropped: the
    /// workspace-wide read fails once, then the timer runs it again and the links land.
    #[tokio::test]
    async fn a_failed_connect_time_heal_is_retried() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = reads.clone();
        let script: Arc<CloudScript> =
            Arc::new(
                move |method, path| match (method, path.split('?').next().unwrap_or("")) {
                    ("POST", _) => (201, String::new()),
                    ("GET", "/rest/v1/relationships")
                        if counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 =>
                    {
                        (503, "down".to_string())
                    }
                    _ => (200, "[]".to_string()),
                },
            );
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, sync_state) =
            scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let (_root, kids) = imported_document_marked_synced(&ns, &sync_state).await;
        let events = ns.subscribe_to_events();

        let (cancel, task) = spawn_sweep_loop(ctx, events);
        let landed = until_true(|| {
            let posts = edge_posts(&seen.lock().unwrap());
            kids.iter().all(|k| posts.iter().any(|b| b.contains(k)))
        })
        .await;
        cancel.cancel();
        let _ = task.await;
        assert!(
            landed,
            "the retry wrote the links after the first read failed"
        );
        assert!(reads.load(std::sync::atomic::Ordering::SeqCst) >= 2);
    }

    // ── Collection removals while a side was away (#737) ──────────────────────────

    const COLL: &str = "00000000-0000-4000-8000-0000000000c1";
    const MEMBER: &str = "00000000-0000-4000-8000-0000000000d1";

    /// A collection and a note, the note filed in it locally; the membership is
    /// recorded in the sync state as a synced cloud edge (`recorded`).
    async fn filed_note(
        ns: &Arc<NodeService>,
        sync_state: &Arc<Mutex<SyncStateManager>>,
        recorded: bool,
        still_filed: bool,
    ) {
        use nodespace_core::Node;
        ns.create_node(Node::new_with_id(
            COLL.into(),
            "collection".into(),
            "Docs".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_node(Node::new_with_id(
            MEMBER.into(),
            "text".into(),
            "a note".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_relationship(MEMBER, "member_of", COLL, serde_json::json!({}))
            .await
            .unwrap();
        if !still_filed {
            ns.delete_relationship(MEMBER, "member_of", COLL)
                .await
                .unwrap();
        }
        if recorded {
            sync_state.lock().await.record_edge_endpoints(
                &nodespace_sync::push::postgrest::member_of_edge_id(COLL, MEMBER),
                COLL,
                MEMBER,
            );
        }
    }

    /// A cloud stand-in: `relationships` reads answer `cloud_has` (the membership or
    /// nothing), `nodes` count reads answer `visible`, DELETEs answer `delete_rows`.
    fn membership_cloud(
        cloud_has: bool,
        visible: u32,
        delete_rows: &'static str,
    ) -> Arc<CloudScript> {
        Arc::new(
            move |method, path| match (method, path.split('?').next().unwrap_or("")) {
                ("DELETE", _) => (200, delete_rows.to_string()),
                ("GET", "/rest/v1/relationships") if cloud_has => (
                    200,
                    format!(
                        r#"[{{"id":"00000000-0000-4000-8000-0000000e0001","in_node":"{COLL}","out_node":"{MEMBER}"}}]"#
                    ),
                ),
                ("GET", "/rest/v1/nodes") => (200, format!(r#"[{{"count":{visible}}}]"#)),
                _ => (200, "[]".to_string()),
            },
        )
    }

    fn deletes(seen: &[(String, String, String)]) -> Vec<String> {
        seen.iter()
            .filter(|(m, _, _)| m == "DELETE")
            .map(|(_, p, _)| p.clone())
            .collect()
    }

    async fn member_collections(ns: &Arc<NodeService>) -> Vec<String> {
        nodespace_core::services::CollectionService::new(ns.store(), ns)
            .get_node_collections(MEMBER)
            .await
            .unwrap()
    }

    /// A filed root is taken out of its collection and nested under another note, and the
    /// live `member_of` delete could not be sent (it is owed in the sync state, as the
    /// live push leaves it). The session stays connected, so no connect heal will run:
    /// the retry passes the failed push arms must send the delete until the cloud answers,
    /// or the cloud keeps filing a nested note.
    #[tokio::test]
    async fn a_nested_notes_owed_membership_removal_is_retried_while_connected() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let failing = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let down = failing.clone();
        let (base, seen) = spawn_scripted_cloud(Arc::new(move |method, path| {
            match (method, path.split('?').next().unwrap_or("")) {
                ("DELETE", _) if down.load(std::sync::atomic::Ordering::SeqCst) => {
                    (503, "down".to_string())
                }
                ("DELETE", _) => (200, r#"[{"id":"e"}]"#.to_string()),
                ("GET", "/rest/v1/relationships") => (
                    200,
                    format!(r#"[{{"id":"00000000-0000-4000-8000-0000000e0001","in_node":"{COLL}","out_node":"{MEMBER}"}}]"#),
                ),
                ("GET", "/rest/v1/nodes") => (200, r#"[{"count":3}]"#.to_string()),
                _ => (200, "[]".to_string()),
            }
        }))
        .await;
        let (ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        // Filed, synced, then unfiled and nested in the store, the way core allows it.
        filed_note(&ns, &st, true, false).await;
        let parent = ns
            .create_node_with_parent(create_params(None, "text", "new parent"))
            .await
            .unwrap();
        let version = ns.get_node(MEMBER).await.unwrap().unwrap().version;
        ns.move_node(
            MEMBER,
            version,
            Some(&parent),
            nodespace_core::services::InsertPosition::End,
        )
        .await
        .unwrap();
        // What the live push's failed delete leaves behind.
        st.lock().await.mark_pending_member_removal(COLL, MEMBER);
        let cancel = CancellationToken::new();
        // The connect heal's reconcile has already run: nothing else asks again.
        let mut reconcile_pending = false;

        let again = ctx
            .run_pass("jwt", &cancel, "timer", &mut reconcile_pending)
            .await;

        assert!(again, "an unsent removal asks for another pass");
        assert_eq!(deletes(&seen.lock().unwrap()).len(), 1, "it was tried");
        assert!(st.lock().await.has_pending_member_removal(COLL, MEMBER));

        failing.store(false, std::sync::atomic::Ordering::SeqCst);
        ctx.run_pass("jwt", &cancel, "timer", &mut reconcile_pending)
            .await;

        let d = deletes(&seen.lock().unwrap());
        assert_eq!(d.len(), 2, "{d:?}");
        assert!(
            d[1].contains(&format!("in_node=eq.{COLL}"))
                && d[1].contains(&format!("out_node=eq.{MEMBER}"))
        );
        assert!(!st.lock().await.has_pending_member_removal(COLL, MEMBER));
        let edge = nodespace_sync::push::postgrest::member_of_edge_id(COLL, MEMBER);
        assert!(st.lock().await.edge_endpoints(&edge).is_none());
        let again = ctx
            .run_pass("jwt", &cancel, "timer", &mut reconcile_pending)
            .await;
        assert!(!again, "nothing is owed any more");
        assert_eq!(deletes(&seen.lock().unwrap()).len(), 2, "no further delete");
    }

    /// One owed removal whose note cannot be read stays owed on its own: the reconcile
    /// still sends the others and still answers, so the membership sweep is not held back.
    #[tokio::test]
    async fn an_unreadable_owed_note_does_not_block_the_other_removals() {
        const BAD: &str = "00000000-0000-4000-8000-0000000000e1";
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let (base, seen) = spawn_scripted_cloud(membership_cloud(true, 2, r#"[{"id":"e"}]"#)).await;
        let (ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        filed_note(&ns, &st, true, false).await;
        ns.create_node(nodespace_core::Node::new_with_id(
            BAD.into(),
            "text".into(),
            "unreadable".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        {
            let conn = rusqlite::Connection::open(dir.path().join("db")).unwrap();
            conn.execute(
                "UPDATE node SET created_at = 'not a time' WHERE id = ?1",
                [BAD],
            )
            .unwrap();
        }
        assert!(
            ns.get_node(BAD).await.is_err(),
            "the fixture note is unreadable"
        );
        {
            let mut s = st.lock().await;
            s.mark_pending_member_removal(COLL, BAD);
            s.mark_pending_member_removal(COLL, MEMBER);
        }

        let done = ctx
            .reconcile_member_of_removals("jwt", &CancellationToken::new())
            .await
            .expect("one unreadable note does not fail the reconcile");

        assert_eq!(done.removed_in_cloud, 1);
        assert_eq!(done.still_owed, 1);
        assert_eq!(deletes(&seen.lock().unwrap()).len(), 1);
        let s = st.lock().await;
        assert!(!s.has_pending_member_removal(COLL, MEMBER));
        assert!(s.has_pending_member_removal(COLL, BAD), "kept owed");
    }

    /// The database's final refusal (a 4xx other than 408/429) settles the debt: it is
    /// cleared, the person is told, and no further pass is asked for.
    #[tokio::test]
    async fn a_permanently_refused_owed_removal_is_cleared_and_stops_the_retries() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let (base, seen) = spawn_scripted_cloud(Arc::new(|method, path| {
            match (method, path.split('?').next().unwrap_or("")) {
                ("DELETE", _) => (403, r#"{"code":"42501","message":"denied"}"#.to_string()),
                ("GET", "/rest/v1/relationships") => (
                    200,
                    format!(r#"[{{"id":"00000000-0000-4000-8000-0000000e0001","in_node":"{COLL}","out_node":"{MEMBER}"}}]"#),
                ),
                ("GET", "/rest/v1/nodes") => (200, r#"[{"count":3}]"#.to_string()),
                _ => (200, "[]".to_string()),
            }
        }))
        .await;
        let (ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        filed_note(&ns, &st, true, false).await;
        st.lock().await.mark_pending_member_removal(COLL, MEMBER);
        let mut reconcile_pending = false;

        let again = ctx
            .run_pass(
                "jwt",
                &CancellationToken::new(),
                "timer",
                &mut reconcile_pending,
            )
            .await;

        assert!(!again, "a refusal is final: no further pass");
        assert!(!st.lock().await.has_pending_member_removal(COLL, MEMBER));
        assert_eq!(deletes(&seen.lock().unwrap()).len(), 1);
    }

    /// The whole path: the real push consumer receives the `member_of` delete core raised
    /// for a note taken out of its collection, the cloud is down, so the debt exists and
    /// the failure signal fires; the retry pass of a connected session (no connect heal)
    /// then clears it once the cloud is back.
    #[tokio::test]
    async fn a_failed_live_member_of_delete_is_owed_signalled_and_retried_by_the_sweep() {
        use nodespace_sync::built_in_policy::BuiltInGate;
        use nodespace_sync::push::supabase::{SupabasePushConsumer, SupabasePushConsumerParams};

        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let failing = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let down = failing.clone();
        let (base, seen) = spawn_scripted_cloud(Arc::new(move |method, path| {
            match (method, path.split('?').next().unwrap_or("")) {
                ("DELETE", _) if down.load(std::sync::atomic::Ordering::SeqCst) => {
                    (503, "down".to_string())
                }
                ("DELETE", _) => (200, r#"[{"id":"e"}]"#.to_string()),
                ("GET", "/rest/v1/relationships") => (
                    200,
                    format!(r#"[{{"id":"00000000-0000-4000-8000-0000000e0001","in_node":"{COLL}","out_node":"{MEMBER}"}}]"#),
                ),
                ("GET", "/rest/v1/nodes") => (200, r#"[{"count":3}]"#.to_string()),
                _ => (200, "[]".to_string()),
            }
        }))
        .await;
        let (ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        filed_note(&ns, &st, true, false).await;

        let (tx, rx) = broadcast::channel::<EventEnvelope>(8);
        let (_token_tx, token_rx) = watch::channel("jwt".to_string());
        let (_gate_tx, gate_rx) = watch::channel(true);
        let push_failed = Arc::new(Notify::new());
        let cancel = CancellationToken::new();
        let consumer = SupabasePushConsumer::new(SupabasePushConsumerParams {
            rx,
            echo: ctx.echo.clone(),
            cloud_time: ctx.cloud_time.clone(),
            writer: ctx.writer.clone(),
            token_rx,
            sync_enabled_rx: gate_rx,
            fetch: build_fetch(ns.clone(), String::new(), Some(st.clone())),
            cancel: cancel.clone(),
            sync_state: Some(st.clone()),
            conflicts: None,
            rls_rejection: None,
            push_failed: Some(push_failed.clone()),
            built_in_gate: BuiltInGate::new(ns.clone()),
        });
        let run = tokio::spawn(consumer.run());
        tx.send(EventEnvelope {
            event: DomainEvent::RelationshipDeleted {
                id: format!("relationship:{MEMBER}:{COLL}"),
                from_id: format!("node:{MEMBER}"),
                to_id: format!("node:{COLL}"),
                relationship_type: "member_of".to_string(),
            },
            metadata: nodespace_core::EventMetadata {
                source_client_id: None,
                playbook_context: None,
            },
        })
        .unwrap();

        tokio::time::timeout(Duration::from_secs(10), push_failed.notified())
            .await
            .expect("the failed send raises the push-failed signal");
        assert!(st.lock().await.has_pending_member_removal(COLL, MEMBER));
        assert_eq!(deletes(&seen.lock().unwrap()).len(), 1);

        failing.store(false, std::sync::atomic::Ordering::SeqCst);
        let mut reconcile_pending = false;
        ctx.run_pass(
            "jwt",
            &CancellationToken::new(),
            "timer",
            &mut reconcile_pending,
        )
        .await;

        assert!(!st.lock().await.has_pending_member_removal(COLL, MEMBER));
        assert_eq!(deletes(&seen.lock().unwrap()).len(), 2);
        cancel.cancel();
        let _ = run.await;
    }

    /// Removed here while the cloud could not be told: the connect-time reconcile
    /// deletes the cloud edge and forgets the base.
    #[tokio::test]
    async fn reconcile_sends_a_removal_made_here_while_offline() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let (base, seen) = spawn_scripted_cloud(membership_cloud(true, 2, r#"[{"id":"e"}]"#)).await;
        let (ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        filed_note(&ns, &st, true, false).await;

        let done = ctx
            .reconcile_member_of_removals("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert_eq!(done.removed_in_cloud, 1);
        let d = deletes(&seen.lock().unwrap());
        assert_eq!(d.len(), 1, "{d:?}");
        assert!(
            d[0].contains(&format!("in_node=eq.{COLL}"))
                && d[0].contains(&format!("out_node=eq.{MEMBER}"))
        );
        let edge = nodespace_sync::push::postgrest::member_of_edge_id(COLL, MEMBER);
        assert!(st.lock().await.edge_endpoints(&edge).is_none());
    }

    /// The collection end of a synced membership is gone here (the reconnect reconcile
    /// dropped a collection the person can no longer read; the note is kept because it is
    /// filed elsewhere too). That is not "removed here": nothing is sent and the record
    /// is forgotten.
    #[tokio::test]
    async fn reconcile_forgets_a_membership_whose_collection_is_gone_here() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let (base, seen) = spawn_scripted_cloud(membership_cloud(true, 2, r#"[{"id":"e"}]"#)).await;
        let (ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        filed_note(&ns, &st, true, true).await;
        let coll = ns.get_node(COLL).await.unwrap().unwrap();
        nodespace_sync::echo::replicated_apply_service(&ns)
            .delete_node(COLL, coll.version)
            .await
            .unwrap();
        assert!(ns.get_node(MEMBER).await.unwrap().is_some());

        let done = ctx
            .reconcile_member_of_removals("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert_eq!(done.removed_in_cloud, 0);
        assert!(deletes(&seen.lock().unwrap()).is_empty(), "nothing is sent");
        let edge = nodespace_sync::push::postgrest::member_of_edge_id(COLL, MEMBER);
        assert!(st.lock().await.edge_endpoints(&edge).is_none(), "forgotten");
    }

    /// A database holding `COLL` and a bound person `MEMBER` that is not filed in it.
    async fn database_with_a_sync_person_member(dir: &std::path::Path) -> Arc<NodeService> {
        use nodespace_core::Node;
        let mut store = Arc::new(
            nodespace_core::SqliteStore::new(dir.join("db"))
                .await
                .unwrap(),
        );
        let ns = Arc::new(
            NodeService::new_with_extensions(
                &mut store,
                crate::sync_settings::daemon_extensions().data(),
            )
            .await
            .unwrap(),
        );
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        ns.create_node(Node::new_with_id(
            COLL.into(),
            "collection".into(),
            "Docs".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_node(Node::new_with_id(
            MEMBER.into(),
            "person".into(),
            String::new(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns
    }

    /// A person's membership is the roster: a base entry for a bound person that is no
    /// longer filed here is not read as "removed here", so no cloud delete is sent.
    #[tokio::test]
    async fn reconcile_never_removes_the_membership_of_a_sync_person() {
        let dir = tempfile::tempdir().unwrap();
        let ns = database_with_a_sync_person_member(dir.path()).await;
        let (base, seen) = spawn_scripted_cloud(membership_cloud(true, 2, r#"[{"id":"e"}]"#)).await;
        let (ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        st.lock().await.record_edge_endpoints(
            &nodespace_sync::push::postgrest::member_of_edge_id(COLL, MEMBER),
            COLL,
            MEMBER,
        );

        let done = ctx
            .reconcile_member_of_removals("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert_eq!(done, MemberOfReconcile::default());
        assert!(deletes(&seen.lock().unwrap()).is_empty());
    }

    /// An owed removal naming a bound person is settled without a cloud delete, as
    /// it is for a `person`.
    #[tokio::test]
    async fn an_owed_removal_of_a_sync_person_is_not_sent() {
        let dir = tempfile::tempdir().unwrap();
        let ns = database_with_a_sync_person_member(dir.path()).await;
        let (base, seen) = spawn_scripted_cloud(membership_cloud(true, 2, r#"[{"id":"e"}]"#)).await;
        let (ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        st.lock().await.mark_pending_member_removal(COLL, MEMBER);

        let done = ctx
            .reconcile_member_of_removals("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert_eq!(done.removed_in_cloud, 0);
        assert!(deletes(&seen.lock().unwrap()).is_empty());
        assert!(!st.lock().await.has_pending_member_removal(COLL, MEMBER));
    }

    /// An owed removal whose note the gate cannot classify (an ancestry deeper than the
    /// gate's bound) stays owed through the whole reconcile: nothing is sent, and the debt
    /// is still recorded for the next connect.
    #[tokio::test]
    async fn an_owed_removal_the_gate_cannot_classify_is_kept_by_the_reconcile() {
        use nodespace_core::{CreateNodeParams, InsertPositionOwned, Node};
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        ns.create_node(Node::new_with_id(
            COLL.into(),
            "collection".into(),
            "Docs".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        let id = |i: u128| uuid::Uuid::from_u128(i + 1).to_string();
        // Deeper than the gate's ancestry bound.
        let depth = 140u128;
        for i in 0..=depth {
            ns.create_node_with_parent(CreateNodeParams {
                id: Some(id(i)),
                node_type: "text".into(),
                content: "deep".into(),
                parent_id: (i > 0).then(|| id(i - 1)),
                position: InsertPositionOwned::End,
                properties: serde_json::json!({}),
                lifecycle_status: None,
            })
            .await
            .unwrap();
        }
        let member = id(depth);
        let (base, seen) = spawn_scripted_cloud(membership_cloud(true, 2, r#"[{"id":"e"}]"#)).await;
        let (mut ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        ctx.chat_gate = ChatGate::new(
            nodespace_sync::chat_policy::ChatSyncSetting::unknown(),
            ns.clone(),
        );
        st.lock().await.mark_pending_member_removal(COLL, &member);

        let done = ctx
            .reconcile_member_of_removals("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert_eq!(done.removed_in_cloud, 0);
        assert!(deletes(&seen.lock().unwrap()).is_empty());
        assert!(
            st.lock().await.has_pending_member_removal(COLL, &member),
            "an unclassifiable removal stays owed"
        );
    }

    /// Removed elsewhere while this device was away (the cloud edge is gone, both
    /// nodes still visible): the local membership is dropped, nothing is sent.
    #[tokio::test]
    async fn reconcile_applies_a_removal_made_elsewhere_while_offline() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let (base, seen) = spawn_scripted_cloud(membership_cloud(false, 2, "[]")).await;
        let (ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        filed_note(&ns, &st, true, true).await;
        assert!(member_collections(&ns).await.contains(&COLL.to_string()));

        let done = ctx
            .reconcile_member_of_removals("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert_eq!(done.removed_locally, 1);
        assert!(!member_collections(&ns).await.contains(&COLL.to_string()));
        assert!(
            deletes(&seen.lock().unwrap()).is_empty(),
            "nothing is sent for it"
        );
        let edge = nodespace_sync::push::postgrest::member_of_edge_id(COLL, MEMBER);
        assert!(st.lock().await.edge_endpoints(&edge).is_none());
    }

    /// A cloud edge that reads as absent only because an endpoint is no longer visible
    /// (lost access) is not a removal: the local membership stays.
    #[tokio::test]
    async fn reconcile_does_not_mistake_a_hidden_edge_for_a_removal() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let (base, _seen) = spawn_scripted_cloud(membership_cloud(false, 1, "[]")).await;
        let (ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        filed_note(&ns, &st, true, true).await;

        let done = ctx
            .reconcile_member_of_removals("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert_eq!(done, MemberOfReconcile::default());
        assert!(member_collections(&ns).await.contains(&COLL.to_string()));
    }

    /// A membership that is not a recorded cloud edge (added here, not pushed yet) is
    /// never removed, whatever the cloud says, and costs no request.
    #[tokio::test]
    async fn reconcile_leaves_a_membership_it_has_no_base_for() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let (base, seen) = spawn_scripted_cloud(membership_cloud(false, 2, "[]")).await;
        let (ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        filed_note(&ns, &st, false, true).await;

        let done = ctx
            .reconcile_member_of_removals("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert_eq!(done, MemberOfReconcile::default());
        assert!(member_collections(&ns).await.contains(&COLL.to_string()));
        assert!(seen.lock().unwrap().is_empty());
    }

    /// The database refusing the removal (a restricted collection the person may not
    /// change) leaves the cloud edge and the base alone, so it is not forgotten.
    #[tokio::test]
    async fn reconcile_keeps_the_base_when_the_database_refuses_the_removal() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let (base, _seen) = spawn_scripted_cloud(membership_cloud(true, 2, "[]")).await;
        let (ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        filed_note(&ns, &st, true, false).await;

        let done = ctx
            .reconcile_member_of_removals("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert_eq!(done, MemberOfReconcile::default());
        let edge = nodespace_sync::push::postgrest::member_of_edge_id(COLL, MEMBER);
        assert!(st.lock().await.edge_endpoints(&edge).is_some());
    }

    /// A failed presence read stops the reconcile: it must not read "no answer" as
    /// "removed everywhere".
    #[tokio::test]
    async fn reconcile_does_nothing_when_the_cloud_cannot_be_read() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let (base, seen) = spawn_scripted_cloud(Arc::new(|_, _| (503, "down".to_string()))).await;
        let (ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        filed_note(&ns, &st, true, true).await;

        let r = ctx
            .reconcile_member_of_removals("jwt", &CancellationToken::new())
            .await;

        assert!(r.is_err());
        assert!(member_collections(&ns).await.contains(&COLL.to_string()));
        assert!(deletes(&seen.lock().unwrap()).is_empty());
    }

    /// The base is learned from the cloud: a local membership the cloud holds is
    /// recorded, one it does not hold is not.
    #[tokio::test]
    async fn synced_memberships_are_recorded_only_when_the_cloud_holds_them() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let edge = nodespace_sync::push::postgrest::member_of_edge_id(COLL, MEMBER);

        let (base, _seen) = spawn_scripted_cloud(membership_cloud(false, 2, "[]")).await;
        let (ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        filed_note(&ns, &st, false, true).await;
        ctx.record_synced_memberships("jwt", &CancellationToken::new())
            .await
            .unwrap();
        assert!(st.lock().await.edge_endpoints(&edge).is_none());

        let (base, _seen) = spawn_scripted_cloud(membership_cloud(true, 2, "[]")).await;
        let (ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state2.json"));
        ctx.record_synced_memberships("jwt", &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(st.lock().await.edge_endpoints(&edge), Some((COLL, MEMBER)));
    }
    /// While the removal reconcile could not judge (the cloud answers 500 to the read), a
    /// pass asks for a retry and keeps the reconcile owed (so the membership sweep, which
    /// would put a membership another device removed straight back, stays held back); the
    /// retry once the reconcile's wait is over reconciles again and clears it.
    #[tokio::test]
    async fn run_pass_holds_the_membership_sweep_until_the_reconcile_has_judged() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let unreadable = Arc::new(AtomicBool::new(true));
        let flag = unreadable.clone();
        let (base, _seen) = spawn_scripted_cloud(Arc::new(move |method, path| {
            match (method, path.split('?').next().unwrap_or("")) {
                ("GET", "/rest/v1/relationships") if flag.load(Ordering::SeqCst) => {
                    (500, r#"{"message":"down"}"#.to_string())
                }
                ("GET", "/rest/v1/relationships") => (
                    200,
                    format!(r#"[{{"id":"00000000-0000-4000-8000-0000000e0001","in_node":"{COLL}","out_node":"{MEMBER}"}}]"#),
                ),
                ("GET", "/rest/v1/nodes") => (200, r#"[{"count":2}]"#.to_string()),
                _ => (200, "[]".to_string()),
            }
        }))
        .await;
        let (ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        filed_note(&ns, &st, false, true).await;
        // A synced membership of another note: the base the reconcile has to judge.
        const OTHER: &str = "00000000-0000-4000-8000-0000000000d2";
        ns.create_node(nodespace_core::Node::new_with_id(
            OTHER.into(),
            "text".into(),
            "another note".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        st.lock().await.record_edge_endpoints(
            &nodespace_sync::push::postgrest::member_of_edge_id(COLL, OTHER),
            COLL,
            OTHER,
        );
        let mut pending = true;
        let again = ctx
            .run_pass("jwt", &CancellationToken::new(), "test", &mut pending)
            .await;
        assert!(again, "an unjudged reconcile asks for a retry");
        assert!(pending, "the reconcile is still owed");

        unreadable.store(false, Ordering::SeqCst);
        ctx.run_pass("jwt", &CancellationToken::new(), "test", &mut pending)
            .await;
        assert!(pending, "not read again before the wait is over");
        ctx.reconcile_backoff.lock().await.not_before = Some(tokio::time::Instant::now());
        ctx.run_pass("jwt", &CancellationToken::new(), "test", &mut pending)
            .await;
        assert!(!pending, "the retry reconciled");
    }

    /// A membership gone from both sides is only forgotten: nothing is sent or removed.
    #[tokio::test]
    async fn reconcile_forgets_a_membership_gone_from_both_sides() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let (base, seen) = spawn_scripted_cloud(membership_cloud(false, 2, "[]")).await;
        let (ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        filed_note(&ns, &st, true, false).await;

        let done = ctx
            .reconcile_member_of_removals("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert_eq!(done, MemberOfReconcile::default());
        assert!(deletes(&seen.lock().unwrap()).is_empty());
        let edge = nodespace_sync::push::postgrest::member_of_edge_id(COLL, MEMBER);
        assert!(st.lock().await.edge_endpoints(&edge).is_none());
    }

    /// The retired default collection is never touched by a reconcile, whichever side
    /// lacks the edge (the cloud no longer holds the row, so its absence is not a removal),
    /// and a base entry an older version saved for it is dropped.
    #[tokio::test]
    async fn reconcile_never_touches_the_retired_default_collection() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let (base, seen) = spawn_scripted_cloud(membership_cloud(true, 2, r#"[{"id":"e"}]"#)).await;
        let (ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        filed_note(&ns, &st, false, true).await;
        ns.delete_relationship(MEMBER, "member_of", COLL)
            .await
            .unwrap();
        let default = nodespace_sync::push::LEGACY_DEFAULT_COLLECTION_ID;
        st.lock().await.record_edge_endpoints(
            &nodespace_sync::push::postgrest::member_of_edge_id(default, MEMBER),
            default,
            MEMBER,
        );

        let done = ctx
            .reconcile_member_of_removals("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert_eq!(done, MemberOfReconcile::default());
        assert!(deletes(&seen.lock().unwrap()).is_empty(), "nothing deleted");
        assert!(
            st.lock()
                .await
                .edge_endpoints(&nodespace_sync::push::postgrest::member_of_edge_id(
                    default, MEMBER
                ))
                .is_none(),
            "the stale base entry for the retired collection is pruned"
        );
    }

    /// A person's membership is the roster: a reconcile never deletes it in the cloud,
    /// even when the person has no local edge.
    #[tokio::test]
    async fn reconcile_never_removes_a_persons_membership() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        // Core seeds a person node in every database.
        let person = super::super::bind::local_person(&ns)
            .await
            .unwrap()
            .expect("core seeds a person")
            .id;
        let cloud_row = format!(
            r#"[{{"id":"00000000-0000-4000-8000-0000000e0002","in_node":"{COLL}","out_node":"{person}"}}]"#
        );
        let (base, seen) = spawn_scripted_cloud(Arc::new(move |method, path| {
            match (method, path.split('?').next().unwrap_or("")) {
                ("DELETE", _) => (200, r#"[{"id":"e"}]"#.to_string()),
                ("GET", "/rest/v1/relationships") => (200, cloud_row.clone()),
                ("GET", "/rest/v1/nodes") => (200, r#"[{"count":2}]"#.to_string()),
                _ => (200, "[]".to_string()),
            }
        }))
        .await;
        let (ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        ns.create_node(nodespace_core::Node::new_with_id(
            COLL.into(),
            "collection".into(),
            "Docs".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        st.lock().await.record_edge_endpoints(
            &nodespace_sync::push::postgrest::member_of_edge_id(COLL, &person),
            COLL,
            &person,
        );

        ctx.reconcile_member_of_removals("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert!(
            deletes(&seen.lock().unwrap()).is_empty(),
            "the roster is not edited by a reconcile"
        );
    }

    /// The order on connect matters: a membership another device removed in the cloud is
    /// dropped locally BEFORE the membership sweep, which re-sends every membership of a
    /// note that is in two or more collections and would otherwise put the edge back.
    #[tokio::test]
    async fn the_connect_heal_does_not_resurrect_a_membership_removed_in_the_cloud() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let (base, seen) = spawn_scripted_cloud(membership_cloud(false, 2, "[]")).await;
        let (ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        filed_note(&ns, &st, true, true).await;
        // A second collection: the sweep only re-sends the memberships of notes in two or more.
        let other = "00000000-0000-4000-8000-0000000000c2";
        ns.create_node(nodespace_core::Node::new_with_id(
            other.into(),
            "collection".into(),
            "Other".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_relationship(MEMBER, "member_of", other, serde_json::json!({}))
            .await
            .unwrap();
        let events = ns.subscribe_to_events();

        let (cancel, task) = spawn_sweep_loop(ctx, events);
        let dropped = until_true_async(|| async {
            !member_collections(&ns).await.contains(&COLL.to_string())
        })
        .await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        cancel.cancel();
        let _ = task.await;

        assert!(dropped, "the removal made elsewhere was applied locally");
        let resent = seen.lock().unwrap().iter().any(|(m, p, b)| {
            m == "POST" && p.contains("/relationships") && b.contains(COLL) && b.contains(MEMBER)
        });
        assert!(!resent, "the membership removed in the cloud was sent back");
    }

    /// Every connect records the memberships the cloud holds, so a removal made while
    /// offline can be told from a membership that was never synced.
    #[tokio::test]
    async fn the_connect_heal_records_the_memberships_the_cloud_holds() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let (base, _seen) = spawn_scripted_cloud(membership_cloud(true, 2, "[]")).await;
        let (ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        filed_note(&ns, &st, false, true).await;
        let edge = nodespace_sync::push::postgrest::member_of_edge_id(COLL, MEMBER);
        let events = ns.subscribe_to_events();

        let (cancel, task) = spawn_sweep_loop(ctx, events);
        let recorded =
            until_true_async(|| async { st.lock().await.edge_endpoints(&edge).is_some() }).await;
        cancel.cancel();
        let _ = task.await;
        assert!(recorded);
    }

    async fn until_true_async<F, Fut>(cond: F) -> bool
    where
        F: Fn() -> Fut,
        Fut: Future<Output = bool>,
    {
        for _ in 0..100 {
            if cond().await {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        cond().await
    }
    /// A removal made here that could not be sent (offline) is flushed on connect: the
    /// cloud edge is deleted, and nothing is owed afterwards.
    #[tokio::test]
    async fn reconcile_flushes_a_removal_that_was_owed_to_the_cloud() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let (base, seen) = spawn_scripted_cloud(membership_cloud(true, 2, r#"[{"id":"e"}]"#)).await;
        let (ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        filed_note(&ns, &st, false, false).await;
        st.lock().await.mark_pending_member_removal(COLL, MEMBER);

        let done = ctx
            .reconcile_member_of_removals("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert_eq!(done.removed_in_cloud, 1);
        let d = deletes(&seen.lock().unwrap());
        assert_eq!(d.len(), 1, "{d:?}");
        assert!(!st.lock().await.has_pending_member_removal(COLL, MEMBER));
    }

    /// `n` notes filed in the collection, all recorded as synced cloud edges and then all
    /// taken out of it locally (the state a restored database looks like to the base).
    async fn many_filed_then_lost(
        ns: &Arc<NodeService>,
        sync_state: &Arc<Mutex<SyncStateManager>>,
        n: usize,
    ) -> Vec<String> {
        use nodespace_core::Node;
        ns.create_node(Node::new_with_id(
            COLL.into(),
            "collection".into(),
            "Docs".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        let mut members = Vec::new();
        for i in 0..n {
            let id = format!("00000000-0000-4000-8000-0000000002{i:02}");
            ns.create_node(Node::new_with_id(
                id.clone(),
                "text".into(),
                format!("note {i}"),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
            ns.create_relationship(&id, "member_of", COLL, serde_json::json!({}))
                .await
                .unwrap();
            ns.delete_relationship(&id, "member_of", COLL)
                .await
                .unwrap();
            sync_state.lock().await.record_edge_endpoints(
                &nodespace_sync::push::postgrest::member_of_edge_id(COLL, &id),
                COLL,
                &id,
            );
            members.push(id);
        }
        members
    }

    /// A cloud holding every membership in `members` for `COLL`.
    fn cloud_holding(members: &[String]) -> Arc<CloudScript> {
        let rows = format!(
            "[{}]",
            members
                .iter()
                .map(|m| {
                    format!(
                        r#"{{"id":"{}","in_node":"{COLL}","out_node":"{m}"}}"#,
                        nodespace_sync::push::postgrest::member_of_edge_id(COLL, m)
                    )
                })
                .collect::<Vec<_>>()
                .join(",")
        );
        Arc::new(
            move |method, path| match (method, path.split('?').next().unwrap_or("")) {
                ("DELETE", _) => (200, r#"[{"id":"e"}]"#.to_string()),
                ("GET", "/rest/v1/relationships") => (200, rows.clone()),
                _ => (200, "[]".to_string()),
            },
        )
    }

    /// A restored or rebuilt database that kept the old sync state has lost memberships
    /// nobody removed. A few look like a person's removals and are sent; more than the
    /// limit are what a restore looks like and none is deleted in the cloud, where they
    /// would disappear for everyone. They stay in the base for the next connect.
    #[tokio::test]
    async fn reconcile_does_not_delete_a_batch_of_inferred_removals() {
        for (n, deleted) in [
            (MAX_INFERRED_CLOUD_REMOVALS, true),
            (MAX_INFERRED_CLOUD_REMOVALS + 1, false),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
            let members: Vec<String> = (0..n)
                .map(|i| format!("00000000-0000-4000-8000-0000000002{i:02}"))
                .collect();
            let (base, seen) = spawn_scripted_cloud(cloud_holding(&members)).await;
            let (ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
            many_filed_then_lost(&ns, &st, n).await;

            let done = ctx
                .reconcile_member_of_removals("jwt", &CancellationToken::new())
                .await
                .unwrap();

            let sent = deletes(&seen.lock().unwrap()).len();
            let kept = st.lock().await.edge_endpoints_snapshot().len();
            if deleted {
                assert_eq!(sent, n, "{n} removals are within the limit");
                assert_eq!(done.removed_in_cloud, n);
                assert_eq!(kept, 0, "the sent removals leave the base");
            } else {
                assert_eq!(sent, 0, "{n} removals are past the limit: none deleted");
                assert_eq!(done, MemberOfReconcile::default());
                assert_eq!(kept, n, "and they stay in the base for the next connect");
            }
        }
    }

    /// An owed removal is settled without a send only when it is final (a chat, a gone
    /// note, a person); an endpoint the gate could not classify stays owed.
    #[test]
    fn an_owed_removal_the_gate_cannot_classify_stays_owed() {
        assert_eq!(
            owed_removal_disposition(Some(Judgement::Permitted)),
            OwedRemoval::Send
        );
        assert_eq!(
            owed_removal_disposition(Some(Judgement::Chat)),
            OwedRemoval::Settle,
            "a chat edge is withheld for good"
        );
        assert_eq!(owed_removal_disposition(None), OwedRemoval::Settle);
        assert_eq!(
            owed_removal_disposition(Some(Judgement::CouldNotClassify)),
            OwedRemoval::KeepOwed
        );
    }

    /// The database refusing a removal made here (a restricted collection) is reported:
    /// a record with the note's text in the local journal, once, while the cloud edge and
    /// the base stay.
    #[tokio::test]
    async fn reconcile_reports_a_removal_the_database_refuses() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let (base, _seen) = spawn_scripted_cloud(membership_cloud(true, 2, "[]")).await;
        let (mut ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let (journal, _local) = sweep_with_conflicts(&mut ctx, dir.path());
        filed_note(&ns, &st, true, false).await;

        for _ in 0..2 {
            ctx.reconcile_member_of_removals("jwt", &CancellationToken::new())
                .await
                .unwrap();
        }

        let records = journal.read_all();
        assert_eq!(
            records.len(),
            1,
            "told once, not on every connect: {records:?}"
        );
        assert_eq!(records[0].node_id, MEMBER);
        assert_eq!(records[0].cause, ConflictCause::Rls);
        assert_eq!(records[0].losing_content.as_deref(), Some("a note"));
    }

    /// An owed removal the database refuses when it is finally sent is reported too.
    #[tokio::test]
    async fn reconcile_reports_an_owed_removal_the_database_refuses() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let (base, _seen) = spawn_scripted_cloud(membership_cloud(true, 2, "[]")).await;
        let (mut ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let (journal, _local) = sweep_with_conflicts(&mut ctx, dir.path());
        filed_note(&ns, &st, false, false).await;
        st.lock().await.mark_pending_member_removal(COLL, MEMBER);

        let done = ctx
            .reconcile_member_of_removals("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert_eq!(done, MemberOfReconcile::default());
        assert!(!st.lock().await.has_pending_member_removal(COLL, MEMBER));
        let records = journal.read_all();
        assert_eq!(records.len(), 1, "{records:?}");
        assert_eq!(records[0].cause, ConflictCause::Rls);
    }

    /// A removal that was owed, then undone: the note was filed in the collection again
    /// while the live push was not running to withdraw the debt. Connecting must not
    /// delete the cloud edge the person put back.
    #[tokio::test]
    async fn reconcile_withdraws_an_owed_removal_the_note_was_filed_again() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let (base, seen) = spawn_scripted_cloud(membership_cloud(true, 2, r#"[{"id":"e"}]"#)).await;
        let (ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        // Filed and recorded as synced, and filed (still) here, with a removal owed.
        filed_note(&ns, &st, true, true).await;
        st.lock().await.mark_pending_member_removal(COLL, MEMBER);

        let done = ctx
            .reconcile_member_of_removals("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert_eq!(done, MemberOfReconcile::default());
        assert!(deletes(&seen.lock().unwrap()).is_empty(), "nothing deleted");
        assert!(!st.lock().await.has_pending_member_removal(COLL, MEMBER));
        let edge = nodespace_sync::push::postgrest::member_of_edge_id(COLL, MEMBER);
        assert!(
            st.lock().await.edge_endpoints(&edge).is_some(),
            "the membership is still a synced edge"
        );
    }

    /// A database restored from an older backup under the sync state that tracks it: the
    /// stamp the backup carries is not the one the state wrote last, so the session
    /// forgets the base before anything can read the memberships the backup lacks as
    /// removals. The same database restarted keeps its base.
    #[tokio::test]
    async fn a_restored_database_is_not_judged_against_the_base_of_the_one_it_replaced() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let st = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        let edge = nodespace_sync::push::postgrest::member_of_edge_id(COLL, MEMBER);

        // The first session stamps both and learns a membership.
        tie_state_to_database(&ns, &st, &test_journal(dir.path())).await;
        st.lock().await.record_edge_endpoints(&edge, COLL, MEMBER);
        let backup_stamp = crate::sync_settings::get_db_stamp(&ns)
            .await
            .unwrap()
            .unwrap();

        // The next session of the same database keeps the base and renews the stamp.
        tie_state_to_database(&ns, &st, &test_journal(dir.path())).await;
        assert!(st.lock().await.edge_endpoints(&edge).is_some());
        let renewed = crate::sync_settings::get_db_stamp(&ns)
            .await
            .unwrap()
            .unwrap();
        assert_ne!(renewed, backup_stamp, "renewed at every session start");

        // A restore: the database goes back to what the backup held.
        crate::sync_settings::set_db_stamp(&ns, &backup_stamp)
            .await
            .unwrap();
        tie_state_to_database(&ns, &st, &test_journal(dir.path())).await;
        assert!(
            st.lock().await.edge_endpoints(&edge).is_none(),
            "the base of the replaced database is forgotten"
        );
    }

    /// A copy of the database taken while the daemon ran carries the stamp the state still
    /// holds (the stamp is renewed only at a session start), so the stamp check passes it.
    /// The write generation, bumped since, is older in the copy: the state forgets the
    /// base and the owed deletes, so no note the copy lacks is owed as a delete.
    #[tokio::test]
    async fn a_same_stamp_restore_is_not_judged_against_what_the_later_database_held() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let st = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        let edge = nodespace_sync::push::postgrest::member_of_edge_id(COLL, MEMBER);

        tie_state_to_database(&ns, &st, &test_journal(dir.path())).await;
        // The copy is taken here, while the daemon runs: this stamp, this generation.
        let copy_generation = crate::sync_settings::get_db_generation(&ns)
            .await
            .unwrap()
            .unwrap();
        // Later the daemon learns a membership, owes a delete, and bumps the generation.
        {
            let mut guard = st.lock().await;
            guard.record_edge_endpoints(&edge, COLL, MEMBER);
            guard.mark_pending_delete("note-1");
            guard.record_synced_id("note-1");
        }
        bump_write_generation(&ns, &st).await;

        // The restore puts the copy's generation back; the stamp it carries is current.
        crate::sync_settings::set_db_generation(&ns, copy_generation)
            .await
            .unwrap();
        tie_state_to_database(&ns, &st, &test_journal(dir.path())).await;
        let guard = st.lock().await;
        assert!(
            guard.edge_endpoints(&edge).is_none(),
            "the base is forgotten"
        );
        assert!(guard.pending_deletes().is_empty(), "no delete is owed");
        assert!(
            !guard.has_synced_id("note-1"),
            "the record of the later contents is gone"
        );
    }

    /// The write generation goes up at every session start of the same database, and a
    /// restart keeps the history: only an older generation is a different database.
    #[tokio::test]
    async fn a_restart_of_the_same_database_advances_the_generation_and_keeps_the_history() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let st = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        tie_state_to_database(&ns, &st, &test_journal(dir.path())).await;
        st.lock().await.mark_pending_delete("note-1");
        bump_write_generation(&ns, &st).await;
        let before = crate::sync_settings::get_db_generation(&ns).await.unwrap();
        tie_state_to_database(&ns, &st, &test_journal(dir.path())).await;
        let after = crate::sync_settings::get_db_generation(&ns).await.unwrap();
        assert!(after > before, "{after:?} after {before:?}");
        assert_eq!(st.lock().await.db_generation(), after);
        assert_eq!(st.lock().await.pending_deletes(), ["note-1"]);
    }

    /// While writes happen the generation is bumped once per interval; an idle database
    /// and the settings node's own writes (the bump included) bump nothing.
    #[tokio::test]
    async fn the_write_generation_is_bumped_per_interval_only_while_writes_happen() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let st = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        tie_state_to_database(&ns, &st, &test_journal(dir.path())).await;
        let start = crate::sync_settings::get_db_generation(&ns).await.unwrap();
        let cancel = CancellationToken::new();
        let task = tokio::spawn(run_write_generation(
            ns.clone(),
            st.clone(),
            ns.subscribe_to_events(),
            Duration::from_millis(150),
            cancel.clone(),
        ));

        // Idle, and a settings-only write: no bump over several intervals.
        crate::sync_settings::set_db_stamp(&ns, "another")
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert_eq!(
            crate::sync_settings::get_db_generation(&ns).await.unwrap(),
            start
        );

        // A write of an ordinary node: one bump, and none after it while idle.
        ns.create_node(nodespace_core::Node::new_with_id(
            "0b5e0f64-4f5c-4a4e-9a5b-6a1f0d3c2e11".into(),
            "text".into(),
            "a note".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(600)).await;
        let bumped = crate::sync_settings::get_db_generation(&ns).await.unwrap();
        assert_eq!(bumped, start.map(|g| g + 1));
        assert_eq!(st.lock().await.db_generation(), bumped);
        cancel.cancel();
        task.await.unwrap();
    }

    /// An ordinary (not settings-node) write event, for driving the generation task.
    fn ordinary_write() -> EventEnvelope {
        envelope(
            DomainEvent::RelationshipDeleted {
                id: format!("relationship:{MEMBER}:{COLL}"),
                from_id: format!("node:{MEMBER}"),
                to_id: format!("node:{COLL}"),
                relationship_type: "member_of".to_string(),
            },
            None,
        )
    }

    /// A state left behind the database (an early return in the session-start tie) must
    /// not take the database's generation down: the bump is one above the larger.
    #[tokio::test]
    async fn a_bump_goes_one_above_the_larger_of_state_and_database() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let st = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        st.lock().await.record_db_generation(7);
        crate::sync_settings::set_db_generation(&ns, 9)
            .await
            .unwrap();

        assert!(bump_write_generation(&ns, &st).await);

        assert_eq!(
            crate::sync_settings::get_db_generation(&ns).await.unwrap(),
            Some(10)
        );
        assert_eq!(st.lock().await.db_generation(), Some(10));
    }

    /// A tampered `u64::MAX` neither overflows nor wraps.
    #[tokio::test]
    async fn a_bump_at_the_largest_generation_saturates() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let st = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        st.lock().await.record_db_generation(u64::MAX);
        crate::sync_settings::set_db_generation(&ns, u64::MAX)
            .await
            .unwrap();

        assert!(bump_write_generation(&ns, &st).await);

        assert_eq!(
            crate::sync_settings::get_db_generation(&ns).await.unwrap(),
            Some(u64::MAX)
        );
        assert_eq!(st.lock().await.db_generation(), Some(u64::MAX));
    }

    /// A bump that fails to write reports it, and the task keeps the written flag: once
    /// the database can be written again the next tick bumps.
    #[tokio::test]
    async fn a_failed_bump_is_retried_on_the_next_tick() {
        use nodespace_sync::device_local::SETTINGS_NODE_ID;
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let st = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        tie_state_to_database(&ns, &st, &test_journal(dir.path())).await;
        let start = crate::sync_settings::get_db_generation(&ns)
            .await
            .unwrap()
            .unwrap();
        // The settings node is gone: the write fails.
        let node = ns.get_node(SETTINGS_NODE_ID).await.unwrap().unwrap();
        ns.delete_node(SETTINGS_NODE_ID, node.version)
            .await
            .unwrap();
        assert!(!bump_write_generation(&ns, &st).await);

        let (tx, rx) = broadcast::channel::<EventEnvelope>(16);
        let cancel = CancellationToken::new();
        let task = tokio::spawn(run_write_generation(
            ns.clone(),
            st.clone(),
            rx,
            Duration::from_millis(200),
            cancel.clone(),
        ));
        tx.send(ordinary_write()).unwrap();
        // At least one failed tick, then the settings node is back (a write converts it).
        tokio::time::sleep(Duration::from_millis(500)).await;
        ns.create_node(nodespace_core::Node::new_with_id(
            SETTINGS_NODE_ID.into(),
            "database-settings".into(),
            "".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(700)).await;

        assert_eq!(
            crate::sync_settings::get_db_generation(&ns).await.unwrap(),
            Some(start + 1)
        );
        cancel.cancel();
        task.await.unwrap();
    }

    /// Events the receiver missed are writes missed: a lagged receiver bumps.
    #[tokio::test]
    async fn a_lagged_event_stream_counts_as_a_write() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let st = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        tie_state_to_database(&ns, &st, &test_journal(dir.path())).await;
        let start = crate::sync_settings::get_db_generation(&ns).await.unwrap();
        let (tx, rx) = broadcast::channel::<EventEnvelope>(1);
        // Overflow the capacity before the task reads: the first recv is `Lagged`, and
        // what is left afterwards is a settings-only event that is no write.
        tx.send(ordinary_write()).unwrap();
        tx.send(ordinary_write()).unwrap();
        tx.send(envelope(
            DomainEvent::NodeDeleted {
                id: nodespace_sync::device_local::SETTINGS_NODE_ID.to_string(),
                node_type: "text".to_string(),
            },
            None,
        ))
        .unwrap();
        let cancel = CancellationToken::new();
        let task = tokio::spawn(run_write_generation(
            ns.clone(),
            st.clone(),
            rx,
            Duration::from_millis(150),
            cancel.clone(),
        ));
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert_eq!(
            crate::sync_settings::get_db_generation(&ns).await.unwrap(),
            start.map(|g| g + 1)
        );
        cancel.cancel();
        task.await.unwrap();
    }

    /// Stopping the daemon bumps once more when writes are unrecorded, so a restore of a
    /// copy taken after the stop is older than the state; with no writes it bumps nothing.
    #[tokio::test]
    async fn cancel_bumps_once_when_writes_are_unrecorded_only() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let st = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        tie_state_to_database(&ns, &st, &test_journal(dir.path())).await;
        let start = crate::sync_settings::get_db_generation(&ns).await.unwrap();

        // Idle: cancel writes nothing.
        let (tx, rx) = broadcast::channel::<EventEnvelope>(16);
        let cancel = CancellationToken::new();
        let task = tokio::spawn(run_write_generation(
            ns.clone(),
            st.clone(),
            rx,
            Duration::from_secs(3600),
            cancel.clone(),
        ));
        tokio::time::sleep(Duration::from_millis(100)).await;
        cancel.cancel();
        task.await.unwrap();
        assert_eq!(
            crate::sync_settings::get_db_generation(&ns).await.unwrap(),
            start
        );

        // A write well inside the interval, then cancel: one bump before the task returns.
        let (tx2, rx2) = broadcast::channel::<EventEnvelope>(16);
        drop(tx);
        let cancel = CancellationToken::new();
        let task = tokio::spawn(run_write_generation(
            ns.clone(),
            st.clone(),
            rx2,
            Duration::from_secs(3600),
            cancel.clone(),
        ));
        tx2.send(ordinary_write()).unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        cancel.cancel();
        task.await.unwrap();
        assert_eq!(
            crate::sync_settings::get_db_generation(&ns).await.unwrap(),
            start.map(|g| g + 1)
        );
        assert_eq!(st.lock().await.db_generation(), start.map(|g| g + 1));
    }

    /// A removal held for the database a restore replaced goes with that database's
    /// history, and so does the protection of its journaled text: a held group kept for a
    /// list that no longer exists would stay protected forever. The same database
    /// restarted keeps both.
    #[tokio::test]
    async fn a_restored_database_releases_the_held_journal_groups_of_the_history_it_forgot() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let st = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        let journal = test_journal(dir.path());

        tie_state_to_database(&ns, &st, &journal).await;
        let backup_stamp = crate::sync_settings::get_db_stamp(&ns)
            .await
            .unwrap()
            .unwrap();
        // A removal held by the tenant's access check, its text only in the journal.
        st.lock().await.hold_tombstone("note-1");
        journal
            .protect("tombstone:note-1", ["note-1".to_string()])
            .unwrap();
        journal.hold("tombstone:note-1").unwrap();
        // Another database of the same user holds its own removal in the shared journal.
        journal
            .protect("tombstone:other-root", ["leaf".to_string()])
            .unwrap();
        journal.hold("tombstone:other-root").unwrap();

        // The next session of the same database keeps the held removal and its group.
        tie_state_to_database(&ns, &st, &journal).await;
        assert_eq!(st.lock().await.held_tombstones(), ["note-1"]);
        assert!(
            journal.is_held("tombstone:note-1"),
            "the same database keeps it"
        );

        // A restore: the held list is forgotten, so the group must not outlive it.
        crate::sync_settings::set_db_stamp(&ns, &backup_stamp)
            .await
            .unwrap();
        tie_state_to_database(&ns, &st, &journal).await;
        assert!(st.lock().await.held_tombstones().is_empty());
        assert!(!journal.is_held("tombstone:note-1"), "the hold is lifted");
        assert!(
            journal.protected_in("tombstone:note-1").is_empty(),
            "and so is the protection"
        );
        assert!(
            journal.is_held("tombstone:other-root"),
            "another database's held removal keeps its protection"
        );
    }

    /// A database file that changed identity drops the held list when the state is
    /// loaded; the journal groups of those removals are released at the session start,
    /// although the list the stamp check sees is already empty.
    #[tokio::test]
    async fn a_database_file_change_at_load_releases_the_held_journal_groups() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let state_root = dir.path().join("state");
        let path = crate::cloud_sync::sync_state_path(&state_root, "alice", "db-1");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        {
            // The state of an earlier database file, with a held removal.
            let mut old = SyncStateManager::load(path).unwrap();
            old.reset_cursors_if_db_changed("an-earlier-file");
            old.hold_tombstone("note-1");
            old.save().unwrap();
        }
        let journal = test_journal(dir.path());
        journal
            .protect("tombstone:note-1", ["note-1".to_string()])
            .unwrap();
        journal.hold("tombstone:note-1").unwrap();

        let st = crate::cloud_sync::load_sync_state_for_db(
            &state_root,
            "alice",
            "db-1",
            &dir.path().join("sync.db"),
        )
        .await
        .unwrap();
        assert!(st.lock().await.held_tombstones().is_empty());

        tie_state_to_database(&ns, &st, &journal).await;
        assert!(!journal.is_held("tombstone:note-1"), "the hold is lifted");
        assert!(journal.protected_in("tombstone:note-1").is_empty());
    }

    /// An owed removal the cloud answers with 401 (the token expired) was never judged
    /// by the database: it stays owed, with its synced base, and nobody is told of a
    /// refusal.
    #[tokio::test]
    async fn reconcile_keeps_an_owed_removal_answered_with_an_expired_token() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let (base, seen) = spawn_scripted_cloud(Arc::new(|method, path| {
            match (method, path.split('?').next().unwrap_or("")) {
                ("DELETE", _) => (
                    401,
                    r#"{"code":"PGRST303","message":"JWT expired"}"#.to_string(),
                ),
                ("GET", "/rest/v1/relationships") => (
                    200,
                    format!(r#"[{{"id":"00000000-0000-4000-8000-0000000e0001","in_node":"{COLL}","out_node":"{MEMBER}"}}]"#),
                ),
                ("GET", "/rest/v1/nodes") => (200, r#"[{"count":2}]"#.to_string()),
                _ => (200, "[]".to_string()),
            }
        }))
        .await;
        let (mut ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        let (journal, _local) = sweep_with_conflicts(&mut ctx, dir.path());
        filed_note(&ns, &st, true, false).await;
        st.lock().await.mark_pending_member_removal(COLL, MEMBER);

        let done = ctx
            .reconcile_member_of_removals("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert_eq!(
            deletes(&seen.lock().unwrap()).len(),
            1,
            "the delete was sent"
        );
        assert_eq!(
            done,
            MemberOfReconcile {
                still_owed: 1,
                ..Default::default()
            }
        );
        assert!(st.lock().await.has_pending_member_removal(COLL, MEMBER));
        let edge = nodespace_sync::push::postgrest::member_of_edge_id(COLL, MEMBER);
        assert!(
            st.lock().await.edge_endpoints(&edge).is_some(),
            "the synced base is kept for the retry"
        );
        assert!(journal.read_all().is_empty(), "no refusal is reported");
    }

    /// An owed removal the cloud cannot take yet stays owed for the next connect.
    #[tokio::test]
    async fn reconcile_keeps_an_owed_removal_when_it_cannot_be_sent() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _own) = local_node_with_edits(dir.path(), &[]).await;
        let (base, _seen) = spawn_scripted_cloud(Arc::new(|_, _| (503, "down".to_string()))).await;
        let (ctx, st) = scripted_sweep_ctx(&base, ns.clone(), dir.path().join("state.json"));
        filed_note(&ns, &st, false, false).await;
        st.lock().await.mark_pending_member_removal(COLL, MEMBER);

        let done = ctx
            .reconcile_member_of_removals("jwt", &CancellationToken::new())
            .await
            .unwrap();

        assert_eq!(
            done,
            MemberOfReconcile {
                still_owed: 1,
                ..Default::default()
            }
        );
        assert!(st.lock().await.has_pending_member_removal(COLL, MEMBER));
    }

    /// A reply made on one device appears on its comment on a second device of the same
    /// workspace. Device A writes a comment on a page and a reply to it, and its live push
    /// sends them; device B applies what A sent, with the author the workspace stamps on each
    /// row, whichever order the rows and links arrive in. The reply is a comment with a
    /// `reply_to` link on both devices, never a child of its comment.
    #[tokio::test]
    async fn a_reply_made_on_one_device_appears_on_its_comment_on_another() {
        use nodespace_core::{Node, SqliteStore};
        use nodespace_sync::built_in_policy::BuiltInGate;
        use nodespace_sync::push::supabase::{SupabasePushConsumer, SupabasePushConsumerParams};

        super::super::tests::libsql_first();
        const PAGE: &str = "00000000-0000-4000-8000-0000000e0001";
        const AUTHOR: &str = "00000000-0000-4000-8000-0000000e0009";
        let dir_a = tempfile::tempdir().unwrap();
        let (a, _) = local_node_with_edits(dir_a.path(), &[]).await;
        a.create_node(Node::new_with_id(
            PAGE.into(),
            "text".into(),
            "The quick brown fox".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();

        // Device A's live push, into a workspace that takes every write.
        let script: Arc<CloudScript> = Arc::new(|method, _| match method {
            "POST" => (201, String::new()),
            _ => (200, "[]".to_string()),
        });
        let (base, seen) = spawn_scripted_cloud(script).await;
        let (ctx, st) = scripted_sweep_ctx(&base, a.clone(), dir_a.path().join("state.json"));
        at_edge_level(&ctx);
        let (_token_tx, token_rx) = watch::channel("jwt".to_string());
        let (_gate_tx, gate_rx) = watch::channel(true);
        let cancel = CancellationToken::new();
        let consumer = SupabasePushConsumer::new(SupabasePushConsumerParams {
            rx: a.subscribe_to_events(),
            echo: ctx.echo.clone(),
            cloud_time: ctx.cloud_time.clone(),
            writer: ctx.writer.clone(),
            token_rx,
            sync_enabled_rx: gate_rx,
            fetch: build_fetch(a.clone(), String::new(), Some(st.clone())),
            cancel: cancel.clone(),
            sync_state: Some(st.clone()),
            conflicts: None,
            rls_rejection: None,
            push_failed: None,
            built_in_gate: BuiltInGate::new(a.clone()),
        });
        let run = tokio::spawn(consumer.run());

        let comment = a.create_comment(PAGE, "Looks right", None).await.unwrap();
        let reply = a.reply_to_comment(&comment, "Agreed").await.unwrap();
        let sent_node = |id: &str| {
            seen.lock().unwrap().iter().find_map(|(m, p, b)| {
                let body: serde_json::Value = serde_json::from_str(b).ok()?;
                let row = if p.starts_with("/rest/v1/rpc/insert_node") {
                    body["p_node"].clone()
                } else if p.starts_with("/rest/v1/nodes") {
                    body
                } else {
                    return None;
                };
                (m == "POST" && row["id"].as_str() == Some(id)).then_some(row)
            })
        };
        let sent_link = |kind: &str| {
            relationship_posts(&seen.lock().unwrap())
                .into_iter()
                .find(|l| l["relationship_type"].as_str() == Some(kind))
        };
        for _ in 0..200 {
            if [&comment, &reply].iter().all(|id| sent_node(id).is_some())
                && sent_link(nodespace_core::models::COMMENT_ON).is_some()
                && sent_link(nodespace_core::models::REPLY_TO).is_some()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        cancel.cancel();
        let _ = run.await;

        // What A sent: the reply as a comment, its `reply_to` link, and no parent link.
        let reply_row = sent_node(&reply).expect("the reply is sent");
        assert_eq!(reply_row["node_type"], "comment");
        let reply_link =
            sent_link(nodespace_core::models::REPLY_TO).expect("the reply's link is sent");
        assert_eq!(reply_link["in_node"].as_str(), Some(reply.as_str()));
        assert_eq!(reply_link["out_node"].as_str(), Some(comment.as_str()));
        assert!(
            relationship_posts(&seen.lock().unwrap())
                .iter()
                .all(|l| l["relationship_type"] != "has_child"
                    || l["out_node"].as_str() != Some(reply.as_str())),
            "the reply is sent as no one's child"
        );

        // The rows as the workspace delivers them: each stamped with its writer's person.
        let delivered_node = |row: serde_json::Value, seq: i64| {
            let mut row = row;
            row["sync_seq"] = serde_json::json!(seq);
            if row.get("created_at").is_none() {
                row["created_at"] = row["modified_at"].clone();
            }
            row["created_by_person"] = serde_json::json!(AUTHOR);
            row["modified_by_person"] = serde_json::json!(AUTHOR);
            nodespace_sync::pull::supabase::RemoteApply::NodeUpsert {
                node: Box::new(serde_json::from_value(row).unwrap()),
            }
        };
        let nodes = || {
            [comment.clone(), reply.clone()]
                .into_iter()
                .enumerate()
                .map(|(i, id)| delivered_node(sent_node(&id).unwrap(), 20 + i as i64))
                .collect::<Vec<_>>()
        };
        let links = || {
            [
                nodespace_core::models::COMMENT_ON,
                nodespace_core::models::REPLY_TO,
            ]
            .into_iter()
            .enumerate()
            .map(|(i, kind)| link_as_delivered(&sent_link(kind).unwrap(), 30 + i as i64))
            .collect::<Vec<_>>()
        };
        let in_order: Vec<_> = nodes().into_iter().chain(links()).collect();
        let mut links_first: Vec<_> = links().into_iter().rev().collect();
        links_first.extend(nodes().into_iter().rev());

        for arrivals in [in_order, links_first] {
            // Device B: a second database of the same workspace, which holds the page and
            // knows the writer.
            let dir_b = tempfile::tempdir().unwrap();
            let mut store_b = Arc::new(
                SqliteStore::new(dir_b.path().join("db"))
                    .await
                    .map_err(|e| e.to_string())
                    .unwrap(),
            );
            let b = Arc::new(
                NodeService::new(&mut store_b)
                    .await
                    .map_err(|e| e.to_string())
                    .unwrap(),
            );
            for (id, node_type, content) in [
                (AUTHOR, "person", ""),
                (PAGE, "text", "The quick brown fox"),
            ] {
                b.create_node(Node::new_with_id(
                    id.into(),
                    node_type.into(),
                    content.into(),
                    serde_json::json!({}),
                ))
                .await
                .unwrap();
            }
            let state_b = Arc::new(Mutex::new(
                SyncStateManager::load(dir_b.path().join("state.json")).unwrap(),
            ));
            let apply_b = Arc::new(replicated_apply_service(&b));
            let pe_b = Arc::new(Mutex::new(crate::cloud_sync::apply::PendingEdges::default()));
            let oc_b: crate::cloud_sync::apply::OrderCache = Arc::new(Mutex::new(
                crate::cloud_sync::apply::EdgeCache::persistent(&state_b).await,
            ));
            for change in arrivals {
                crate::cloud_sync::apply::apply_change(&apply_b, &pe_b, &oc_b, change)
                    .await
                    .unwrap();
            }

            let threads = b.get_comments(PAGE).await.unwrap();
            assert_eq!(threads.len(), 1, "the comment is on the page");
            assert_eq!(threads[0].comment.content, "Looks right");
            let replies: Vec<_> = threads[0]
                .replies
                .iter()
                .map(|r| (r.id.clone(), r.content.clone()))
                .collect();
            assert_eq!(replies, vec![(reply.clone(), "Agreed".to_string())]);
            let on_b = b.get_node(&reply).await.unwrap().unwrap();
            assert_eq!(on_b.node_type, "comment");
            let replied_to: Vec<_> = b
                .get_related_nodes(&reply, nodespace_core::models::REPLY_TO, "out")
                .await
                .unwrap()
                .into_iter()
                .map(|n| n.id)
                .collect();
            assert_eq!(replied_to, vec![comment.clone()]);
            assert!(
                b.get_parent(&reply).await.unwrap().is_none(),
                "no one's child"
            );
            assert_eq!(threads[0].authors[&reply].id, AUTHOR, "with its author");
            assert_eq!(
                state_b.lock().await.status_notice(),
                None,
                "nothing refused"
            );
        }
    }
}

#[cfg(test)]
mod wire_shape_tests {
    use super::*;
    use nodespace_sync::push::postgrest::{CloudNodeBody, CloudNodeProbe};
    use serde_json::json;

    fn probe(node_type: &str, properties: serde_json::Value) -> CloudNodeProbe {
        CloudNodeProbe {
            body: Some(CloudNodeBody {
                content: "Mine".into(),
                properties,
                node_type: node_type.into(),
                lifecycle_status: "active".into(),
            }),
            version: 2,
            modified_at: Utc::now(),
            is_deleted: false,
            parent_id: None,
            parent_edge_created_at: None,
            parent_edge_moved_at: None,
            parent_edge_sync_seq: None,
        }
    }

    /// The sweep writes a node only when the cloud row differs from what the node would
    /// write: the same content is not written again, and a row in a retired shape is not
    /// the same content.
    #[test]
    fn a_cloud_row_matches_only_when_it_is_the_same_content() {
        let node = nodespace_core::Node::new_with_id(
            "c1".into(),
            "collection".into(),
            "Mine".into(),
            json!({ "collection": { "description": "d", "owner_person_id": "p-1" } }),
        );
        let same = probe(
            "collection",
            json!({ "collection": { "description": "d", "owner_person_id": "p-1" } }),
        );
        assert!(cloud_row_matches(&same, &node));
        let other_owner = probe(
            "collection",
            json!({ "collection": { "description": "d", "owner_person_id": "p-2" } }),
        );
        assert!(!cloud_row_matches(&other_owner, &node));
        let other_text = probe(
            "collection",
            json!({ "collection": { "description": "x", "owner_person_id": "p-1" } }),
        );
        assert!(!cloud_row_matches(&other_text, &node));
        let retired_name = probe(
            nodespace_sync::node_kinds::LEGACY_SYNC_COLLECTION,
            json!({ "collection": { "description": "d", "owner_person_id": "p-1" } }),
        );
        assert!(!cloud_row_matches(&retired_name, &node));
    }
}
