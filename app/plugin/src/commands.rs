//! The plugin's commands: status, its subscription, sign-in, sign-out, sign-out-and-unbind,
//! the first-sync confirmation and the conflict subscription.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use serde::Serialize;
use tauri::{AppHandle, Emitter, Manager, Runtime};
use tokio_stream::StreamExt;

use crate::link::DaemonLink;
use crate::pb::cloud_sync_service_client::CloudSyncServiceClient;
use crate::pb::conflict_notification::Cause;
use crate::pb::sync_status_event::{Reason, State};
use crate::pb::{
    BindChoice, BindTenantRequest, CancelSignInRequest, ConfirmBindRequest,
    ConfirmFirstSyncRequest, ConflictNotification, InitiateOAuthRequest, SignOutRequest,
    SyncStatusEvent, WatchConflictsRequest, WatchSyncStatusRequest,
};

/// The event the status subscription emits, one per change the daemon reports.
pub const STATUS_EVENT: &str = "sync:status";

/// The event the conflict subscription emits, one per superseded local edit.
pub const CONFLICT_EVENT: &str = "sync:conflict";
/// Bound on the bind call: it creates a database, runs discovery and `bind_identity`.
const BIND_TIMEOUT: Duration = Duration::from_secs(60);
/// Bound on the first-sync confirmation call.
const CONFIRM_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a status read waits for the daemon's first event.
const READ_TIMEOUT: Duration = Duration::from_secs(2);
/// Bound on opening the status stream: a lazy channel has no timeout of its own.
const SUBSCRIBE_TIMEOUT: Duration = Duration::from_secs(5);
/// Wait before opening the stream again after it ended or failed (a channel rebuild skips it).
const RETRY_BACKOFF: Duration = Duration::from_secs(2);
/// Bound on the sign-out call.
const SIGN_OUT_TIMEOUT: Duration = Duration::from_secs(5);
/// Bound on the call that starts the browser sign-in. The call returns once the attempt is
/// started; the browser wait itself is reported on the status stream.
const SIGN_IN_TIMEOUT: Duration = Duration::from_secs(10);
/// Bound on the unbind call of "Sign out and unbind".
const UNBIND_TIMEOUT: Duration = Duration::from_secs(10);

const NO_LINK: &str = "the Sync daemon is not connected yet";

/// The daemon's sync status as the frontend receives it, from a read or on `sync:status`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SyncStatus {
    /// The daemon's `SyncStatusEvent.State` number.
    pub state: i32,
    /// That state's name in the proto, such as `AUTH_REQUIRED`; `UNKNOWN` for a number this
    /// plugin does not know (a newer daemon).
    pub state_name: String,
    /// The daemon's display text. The frontend shows it and never branches on it.
    pub detail: String,
    /// The daemon's `SyncStatusEvent.Reason` number: why the state is what it is.
    pub reason: i32,
    /// That reason's name in the proto, such as `REMOVED` or `BIND_REFUSED`
    /// (`REASON_UNSPECIFIED` when there is none); `UNKNOWN` for a number this plugin does
    /// not know (a newer daemon). This is what the frontend acts on.
    pub reason_name: String,
    /// Email of the signed-in user; empty when signed out.
    pub user_email: String,
    /// The workspace (tenant schema) the session is on; empty when signed out or from a daemon
    /// that does not report it.
    pub workspace: String,
    /// Present with `AWAITING_FIRST_SYNC_CONFIRMATION`: what the confirmation shows.
    pub first_sync: Option<FirstSyncPrompt>,
    /// Present with `AWAITING_BIND_CHOICE`: what the choice of database shows.
    pub bind_choice: Option<BindChoicePrompt>,
}

/// The bind choice's content (ADR-106): the workspace, whether this is the owner's first bind
/// (which may bind the database they have), and the name of the database that is kept and set aside.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BindChoicePrompt {
    pub workspace_name: String,
    pub owner_first_bind: bool,
    pub current_database_name: String,
}

/// The first-sync confirmation's content: the workspace and how many nodes the first push
/// would share with it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FirstSyncPrompt {
    pub workspace_name: String,
    pub node_count: u64,
    /// Present only when confirming also upgrades the owner's own existing database: the
    /// name and email the form is prefilled with. The confirmation must send them back.
    pub owner_details: Option<OwnerDetails>,
}

/// The owner's name and email, as the form shows and sends them.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, serde::Deserialize)]
pub struct OwnerDetails {
    pub first_name: String,
    pub last_name: String,
    pub email: String,
}

impl From<crate::pb::OwnerDetails> for OwnerDetails {
    fn from(d: crate::pb::OwnerDetails) -> Self {
        Self {
            first_name: d.first_name,
            last_name: d.last_name,
            email: d.email,
        }
    }
}

impl From<SyncStatusEvent> for SyncStatus {
    fn from(event: SyncStatusEvent) -> Self {
        let state_name = State::try_from(event.state)
            .map(|s| s.as_str_name())
            .unwrap_or("UNKNOWN")
            .to_string();
        let reason_name = Reason::try_from(event.reason)
            .map(|r| r.as_str_name())
            .unwrap_or("UNKNOWN")
            .to_string();
        Self {
            state: event.state,
            state_name,
            detail: event.detail,
            reason: event.reason,
            reason_name,
            user_email: event.user_email,
            workspace: event.workspace,
            first_sync: event.first_sync.map(|p| FirstSyncPrompt {
                workspace_name: p.workspace_name,
                node_count: p.node_count,
                owner_details: p.owner_details.map(Into::into),
            }),
            bind_choice: event.bind_choice.map(|p| BindChoicePrompt {
                workspace_name: p.workspace_name,
                owner_first_bind: p.owner_first_bind,
                current_database_name: p.current_database_name,
            }),
        }
    }
}

/// One local edit the daemon superseded and recorded in its conflict journal, as the frontend
/// receives it on `sync:conflict`. Thin on purpose: the journal holds the full record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Conflict {
    pub node_id: String,
    /// `OCC`, `DELETE_WINS`, `RLS`, `UNSYNCED_AT_REMOVAL`, `PUSHED_EDIT_LOST`, or `UNSPECIFIED` for a cause this plugin does not know.
    pub cause: String,
    /// RFC 3339 detection time.
    pub detected_at: String,
}

impl From<ConflictNotification> for Conflict {
    fn from(n: ConflictNotification) -> Self {
        let cause = match Cause::try_from(n.cause) {
            Ok(Cause::Occ) => "OCC",
            Ok(Cause::DeleteWins) => "DELETE_WINS",
            Ok(Cause::Rls) => "RLS",
            Ok(Cause::UnsyncedAtRemoval) => "UNSYNCED_AT_REMOVAL",
            Ok(Cause::PushedEditLost) => "PUSHED_EDIT_LOST",
            _ => "UNSPECIFIED",
        };
        Self {
            node_id: n.node_id,
            cause: cause.to_string(),
            detected_at: n.detected_at,
        }
    }
}

impl SyncStatus {
    /// The status the plugin reports itself when the stream to the daemon is gone.
    fn disconnected(reason: String) -> Self {
        SyncStatusEvent {
            state: State::Disconnected as i32,
            detail: reason,
            user_email: String::new(),
            workspace: String::new(),
            first_sync: None,
            bind_choice: None,
            reason: Reason::Unspecified as i32,
        }
        .into()
    }
}

fn link<R: Runtime>(app: &AppHandle<R>) -> Result<tauri::State<'_, DaemonLink>, String> {
    app.try_state::<DaemonLink>()
        .ok_or_else(|| NO_LINK.to_string())
}

/// The daemon's current sync status: the first event of its status stream. `None` when the
/// daemon does not answer within a short bound. The daemon pushes its state on subscribe, so
/// this re-hydrates a reloaded webview, which the change events alone cannot.
#[tauri::command]
pub async fn current_status<R: Runtime>(app: AppHandle<R>) -> Result<Option<SyncStatus>, String> {
    let channel = link(&app)?.channel().await;
    let mut client = CloudSyncServiceClient::new(channel);
    let first = async {
        let mut stream = client
            .watch_sync_status(WatchSyncStatusRequest {})
            .await?
            .into_inner();
        stream.next().await.transpose()
    };
    match tokio::time::timeout(READ_TIMEOUT, first).await {
        Ok(Ok(event)) => Ok(event.map(SyncStatus::from)),
        Ok(Err(status)) => Err(format!("WatchSyncStatus failed: {status}")),
        Err(_elapsed) => Ok(None),
    }
}

/// Starts forwarding the daemon's status changes to the frontend as `sync:status` events.
/// Idempotent: the forwarder runs once per process, so a reloaded webview calls it again
/// harmlessly. It re-subscribes by itself when the stream ends or core rebuilds the channel.
///
/// Asked before core has connected the plugin to the daemon (core does that only after its
/// daemon start attempt, which on a first launch takes seconds while the webview is already
/// up), the subscription is kept and the forwarder starts at [`crate::connect`]; its first
/// event is the daemon's current state, so the frontend needs no second call.
#[tauri::command]
pub async fn subscribe_status<R: Runtime>(app: AppHandle<R>) -> Result<(), String> {
    requested(&app).status.store(true, Ordering::SeqCst);
    start_status_forwarder(&app);
    Ok(())
}

/// The subscriptions the frontend asked for, kept so the ones asked before [`crate::connect`]
/// start when it runs. Managed on first use.
#[derive(Default)]
pub(crate) struct Requested {
    status: AtomicBool,
    conflicts: AtomicBool,
}

fn requested<R: Runtime>(app: &AppHandle<R>) -> tauri::State<'_, Requested> {
    // `manage` keeps the first value; later calls are no-ops.
    app.manage(Requested::default());
    app.state::<Requested>()
}

/// Starts the forwarders the frontend asked for so far; [`crate::connect`] calls it once the
/// link exists. A subscription asked at the same moment is not lost: it records its request
/// before it looks for the link, and this looks for requests after the link is in place.
pub(crate) fn start_requested_forwarders<R: Runtime>(app: &AppHandle<R>) {
    let requested = requested(app);
    if requested.status.load(Ordering::SeqCst) {
        start_status_forwarder(app);
    }
    if requested.conflicts.load(Ordering::SeqCst) {
        start_conflict_forwarder(app);
    }
}

/// Spawns the status forwarder unless it runs already; nothing before the link exists.
fn start_status_forwarder<R: Runtime>(app: &AppHandle<R>) {
    let Some(link) = app.try_state::<DaemonLink>() else {
        return;
    };
    if link.forwarding.swap(true, Ordering::SeqCst) {
        return;
    }
    let guard = ForwardingGuard(app.clone());
    tauri::async_runtime::spawn(async move {
        forward_status(guard.0.clone(), Timing::default()).await;
        drop(guard);
    });
}

/// Starts the browser sign-in (ADR-096 section 3): the daemon opens the system browser on the
/// Worker's sign-in page, listens for the callback and binds the workspace the person chose.
/// The call returns the attempt id as soon as the attempt has started; progress, a failure and
/// the signed-in state arrive on `sync:status`. The request carries nothing: the host comes from
/// the daemon's own environment and the provider is picked in the browser, so no email, password
/// or provider name passes through the app.
#[tauri::command]
pub async fn sign_in<R: Runtime>(app: AppHandle<R>) -> Result<String, String> {
    let channel = link(&app)?.channel().await;
    let mut client = CloudSyncServiceClient::new(channel);
    match tokio::time::timeout(
        SIGN_IN_TIMEOUT,
        client.initiate_o_auth(InitiateOAuthRequest::default()),
    )
    .await
    {
        Ok(Ok(response)) => Ok(response.into_inner().attempt_id),
        Ok(Err(status)) => Err(format!("InitiateOAuth failed: {}", status.message())),
        Err(_elapsed) => Err("InitiateOAuth timed out".to_string()),
    }
}

/// Cancels the browser sign-in in progress: the daemon closes its loopback listener, ends the
/// pending attempt and puts the status back to what it was before. Safe to call when nothing is
/// in progress (nothing changes). Returns whether a sign-in was in progress and was cancelled.
#[tauri::command]
pub async fn cancel_sign_in<R: Runtime>(app: AppHandle<R>) -> Result<bool, String> {
    let channel = link(&app)?.channel().await;
    let mut client = CloudSyncServiceClient::new(channel);
    match tokio::time::timeout(
        SIGN_IN_TIMEOUT,
        client.cancel_sign_in(CancelSignInRequest::default()),
    )
    .await
    {
        Ok(Ok(response)) => Ok(response.into_inner().was_in_progress),
        Ok(Err(status)) => Err(format!("CancelSignIn failed: {}", status.message())),
        Err(_elapsed) => Err("CancelSignIn timed out".to_string()),
    }
}

/// "Sign out and unbind" (ADR-096 section 7): unbinds the active database from its workspace
/// (a `BindTenant` with no workspace: the database goes local-only and keeps its content), then
/// signs out, which wipes the keychain item. The unbind comes first because it needs the
/// session. If the unbind fails nothing is signed out, so the person can retry.
#[tauri::command]
pub async fn sign_out_and_unbind<R: Runtime>(app: AppHandle<R>) -> Result<(), String> {
    let channel = link(&app)?.channel().await;
    let mut client = CloudSyncServiceClient::new(channel);
    match tokio::time::timeout(
        UNBIND_TIMEOUT,
        client.bind_tenant(BindTenantRequest::default()),
    )
    .await
    {
        Ok(Ok(_)) => {}
        Ok(Err(status)) => return Err(format!("BindTenant (unbind) failed: {}", status.message())),
        Err(_elapsed) => return Err("BindTenant (unbind) timed out".to_string()),
    }
    sign_out(app).await
}

/// The person's confirmation of the first sync of a freshly bound workspace: the daemon then
/// pushes the local content. Declining or closing the prompt is not calling this; the database
/// stays bound, nothing is pushed and the prompt returns on the next daemon start. The state
/// change arrives on `sync:status`. When the prompt carried `owner_details` the call must
/// carry the owner's first name, last name and email back; the daemon refuses without them.
#[tauri::command]
pub async fn confirm_first_sync<R: Runtime>(
    app: AppHandle<R>,
    owner_details: Option<OwnerDetails>,
) -> Result<(), String> {
    let channel = link(&app)?.channel().await;
    let mut client = CloudSyncServiceClient::new(channel);
    let owner_details = owner_details.map(|d| crate::pb::OwnerDetails {
        first_name: d.first_name,
        last_name: d.last_name,
        email: d.email,
    });
    match tokio::time::timeout(
        CONFIRM_TIMEOUT,
        client.confirm_first_sync(ConfirmFirstSyncRequest { owner_details }),
    )
    .await
    {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(status)) => Err(format!("ConfirmFirstSync failed: {}", status.message())),
        Err(_elapsed) => Err("ConfirmFirstSync timed out".to_string()),
    }
}

/// The person's answer to the bind choice: `use_current` (the owner's first bind only: bind the
/// database they have) or `start_fresh` (a new empty database; the current one is kept and set aside).
/// Nothing is created before this call. Declining is `cancel_sign_in`. The state change arrives on
/// `sync:status`.
#[tauri::command]
pub async fn confirm_bind<R: Runtime>(app: AppHandle<R>, choice: String) -> Result<(), String> {
    let choice = match choice.as_str() {
        "use_current" => BindChoice::UseCurrent,
        "start_fresh" => BindChoice::StartFresh,
        other => return Err(format!("unknown bind choice {other:?}")),
    };
    let channel = link(&app)?.channel().await;
    let mut client = CloudSyncServiceClient::new(channel);
    match tokio::time::timeout(
        BIND_TIMEOUT,
        client.confirm_bind(ConfirmBindRequest {
            choice: choice as i32,
        }),
    )
    .await
    {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(status)) => Err(format!("ConfirmBind failed: {}", status.message())),
        Err(_elapsed) => Err("ConfirmBind timed out".to_string()),
    }
}

/// Starts forwarding the daemon's conflict notifications to the frontend as `sync:conflict`
/// events. Idempotent like [`subscribe_status`], and like it kept when asked before the plugin is
/// connected; it re-subscribes by itself when the stream ends
/// or core rebuilds the channel. A notification missed while the stream was down is not replayed
/// (the journal holds the record; the toast is a courtesy).
#[tauri::command]
pub async fn subscribe_conflicts<R: Runtime>(app: AppHandle<R>) -> Result<(), String> {
    requested(&app).conflicts.store(true, Ordering::SeqCst);
    start_conflict_forwarder(&app);
    Ok(())
}

/// Spawns the conflict forwarder unless it runs already; nothing before the link exists.
fn start_conflict_forwarder<R: Runtime>(app: &AppHandle<R>) {
    let Some(link) = app.try_state::<DaemonLink>() else {
        return;
    };
    if link.forwarding_conflicts.swap(true, Ordering::SeqCst) {
        return;
    }
    let guard = ConflictForwardingGuard(app.clone());
    tauri::async_runtime::spawn(async move {
        forward_conflicts(guard.0.clone(), Timing::default()).await;
        drop(guard);
    });
}

/// Signs out of the daemon's session: it drops the session and wipes the stored refresh token,
/// so a restart does not sign back in. The resulting state change arrives on `sync:status`.
#[tauri::command]
pub async fn sign_out<R: Runtime>(app: AppHandle<R>) -> Result<(), String> {
    let channel = link(&app)?.channel().await;
    let mut client = CloudSyncServiceClient::new(channel);
    match tokio::time::timeout(SIGN_OUT_TIMEOUT, client.sign_out(SignOutRequest {})).await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(status)) => Err(format!("SignOut failed: {status}")),
        Err(_elapsed) => Err("SignOut timed out".to_string()),
    }
}

/// Clears the "forwarder running" flag when the task ends, however it ends (a panic included),
/// so the next `subscribe_status` starts a new one instead of reporting success forever.
struct ForwardingGuard<R: Runtime>(AppHandle<R>);

impl<R: Runtime> Drop for ForwardingGuard<R> {
    fn drop(&mut self) {
        if let Some(link) = self.0.try_state::<DaemonLink>() {
            link.forwarding.store(false, Ordering::SeqCst);
        }
    }
}

struct ConflictForwardingGuard<R: Runtime>(AppHandle<R>);

impl<R: Runtime> Drop for ConflictForwardingGuard<R> {
    fn drop(&mut self) {
        if let Some(link) = self.0.try_state::<DaemonLink>() {
            link.forwarding_conflicts.store(false, Ordering::SeqCst);
        }
    }
}

/// The forwarder's waits, so tests can shorten them.
#[derive(Clone, Copy)]
pub(crate) struct Timing {
    pub subscribe: Duration,
    pub backoff: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            subscribe: SUBSCRIBE_TIMEOUT,
            backoff: RETRY_BACKOFF,
        }
    }
}

fn emit<R: Runtime>(app: &AppHandle<R>, status: &SyncStatus) -> bool {
    match app.emit(STATUS_EVENT, status) {
        Ok(()) => true,
        Err(error) => {
            tracing::warn!(%error, "nodespace-sync: could not emit {STATUS_EVENT}");
            false
        }
    }
}

/// Forwards `WatchSyncStatus` events until the process ends. Opens the stream on a fresh
/// channel each time; reopens at once when core rebuilds the channel, and after a backoff when
/// the stream ends or fails (telling the frontend `DISCONNECTED` meanwhile).
pub(crate) async fn forward_status<R: Runtime>(app: AppHandle<R>, timing: Timing) {
    let Some(link) = app.try_state::<DaemonLink>() else {
        return;
    };
    let mut generation = link.generation.subscribe();
    // Whether the frontend was last told DISCONNECTED: one event per outage, not one per retry.
    let mut told_disconnected = false;
    loop {
        let mut client = CloudSyncServiceClient::new(link.channel().await);
        let subscribe = client.watch_sync_status(WatchSyncStatusRequest {});
        let mut stream = match tokio::time::timeout(timing.subscribe, subscribe).await {
            Ok(Ok(response)) => response.into_inner(),
            Ok(Err(status)) => {
                tracing::debug!(%status, "nodespace-sync: status subscribe failed");
                if !told_disconnected {
                    told_disconnected = emit(
                        &app,
                        &SyncStatus::disconnected(format!("status subscribe failed: {status}")),
                    );
                }
                wait_for_rebuild_or(&mut generation, timing.backoff).await;
                continue;
            }
            Err(_elapsed) => {
                tracing::warn!("nodespace-sync: status subscribe timed out; retrying");
                if !told_disconnected {
                    told_disconnected = emit(
                        &app,
                        &SyncStatus::disconnected("status subscribe timed out".to_string()),
                    );
                }
                wait_for_rebuild_or(&mut generation, timing.backoff).await;
                continue;
            }
        };

        // Forward until the stream ends or errors, or the channel is rebuilt.
        let rebuilt = loop {
            tokio::select! {
                biased;
                _ = generation.changed() => break true,
                item = stream.next() => match item {
                    Some(Ok(event)) => {
                        told_disconnected = false;
                        if !emit(&app, &event.into()) {
                            break false;
                        }
                    }
                    Some(Err(status)) => {
                        tracing::warn!(%status, "nodespace-sync: status stream error");
                        break false;
                    }
                    None => break false,
                },
            }
        };
        if rebuilt {
            continue;
        }
        if !told_disconnected {
            told_disconnected = emit(
                &app,
                &SyncStatus::disconnected("status stream ended".to_string()),
            );
        }
        wait_for_rebuild_or(&mut generation, timing.backoff).await;
    }
}

async fn wait_for_rebuild_or(
    generation: &mut tokio::sync::watch::Receiver<u64>,
    backoff: Duration,
) {
    tokio::select! {
        _ = generation.changed() => {}
        _ = tokio::time::sleep(backoff) => {}
    }
}

/// Forwards `WatchConflicts` events until the process ends. Reopens at once when core rebuilds
/// the channel and after a backoff when the stream ends or fails; nothing is told to the
/// frontend about an outage (the status stream owns that).
pub(crate) async fn forward_conflicts<R: Runtime>(app: AppHandle<R>, timing: Timing) {
    let Some(link) = app.try_state::<DaemonLink>() else {
        return;
    };
    let mut generation = link.generation.subscribe();
    loop {
        let mut client = CloudSyncServiceClient::new(link.channel().await);
        let subscribe = client.watch_conflicts(WatchConflictsRequest {});
        let mut stream = match tokio::time::timeout(timing.subscribe, subscribe).await {
            Ok(Ok(response)) => response.into_inner(),
            Ok(Err(status)) => {
                tracing::debug!(%status, "nodespace-sync: conflict subscribe failed");
                wait_for_rebuild_or(&mut generation, timing.backoff).await;
                continue;
            }
            Err(_elapsed) => {
                tracing::warn!("nodespace-sync: conflict subscribe timed out; retrying");
                wait_for_rebuild_or(&mut generation, timing.backoff).await;
                continue;
            }
        };
        let rebuilt = loop {
            tokio::select! {
                biased;
                _ = generation.changed() => break true,
                item = stream.next() => match item {
                    Some(Ok(notification)) => {
                        let conflict = Conflict::from(notification);
                        if let Err(error) = app.emit(CONFLICT_EVENT, &conflict) {
                            tracing::warn!(%error, "nodespace-sync: could not emit {CONFLICT_EVENT}");
                            break false;
                        }
                    }
                    Some(Err(status)) => {
                        tracing::warn!(%status, "nodespace-sync: conflict stream error");
                        break false;
                    }
                    None => break false,
                },
            }
        };
        if !rebuilt {
            wait_for_rebuild_or(&mut generation, timing.backoff).await;
        }
    }
}
