//! The plugin's commands: status, its subscription, sign-in, sign-out and sign-out-and-unbind.

use std::sync::atomic::Ordering;
use std::time::Duration;

use serde::Serialize;
use tauri::{AppHandle, Emitter, Manager, Runtime};
use tokio_stream::StreamExt;

use crate::link::DaemonLink;
use crate::pb::cloud_sync_service_client::CloudSyncServiceClient;
use crate::pb::sync_status_event::State;
use crate::pb::{
    BindTenantRequest, InitiateOAuthRequest, SignOutRequest, SyncStatusEvent,
    WatchSyncStatusRequest,
};

/// The event the status subscription emits, one per change the daemon reports.
pub const STATUS_EVENT: &str = "sync:status";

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
    pub detail: String,
    /// Email of the signed-in user; empty when signed out.
    pub user_email: String,
    /// Present with `AWAITING_FIRST_SYNC_CONFIRMATION`: what the confirmation shows.
    pub first_sync: Option<FirstSyncPrompt>,
}

/// The first-sync confirmation's content: the workspace and how many nodes the first push
/// would share with it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FirstSyncPrompt {
    pub workspace_name: String,
    pub node_count: u64,
}

impl From<SyncStatusEvent> for SyncStatus {
    fn from(event: SyncStatusEvent) -> Self {
        let state_name = State::try_from(event.state)
            .map(|s| s.as_str_name())
            .unwrap_or("UNKNOWN")
            .to_string();
        Self {
            state: event.state,
            state_name,
            detail: event.detail,
            user_email: event.user_email,
            first_sync: event.first_sync.map(|p| FirstSyncPrompt {
                workspace_name: p.workspace_name,
                node_count: p.node_count,
            }),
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
            first_sync: None,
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
#[tauri::command]
pub async fn subscribe_status<R: Runtime>(app: AppHandle<R>) -> Result<(), String> {
    let link = link(&app)?;
    if link.forwarding.swap(true, Ordering::SeqCst) {
        return Ok(());
    }
    let guard = ForwardingGuard(app.clone());
    tauri::async_runtime::spawn(async move {
        forward_status(guard.0.clone(), Timing::default()).await;
        drop(guard);
    });
    Ok(())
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
