//! `CloudSyncService` gRPC adapter + Supabase orchestrator launch.
//!
//! Decomposed by concern:
//! - [`grpc`] — the tonic `CloudSyncServiceGrpc` trait impl and proto mapping.
//! - [`orchestrator`] — the reconnect loop, in-session token refresh, and the
//!   post-import push-unsynced sweep.
//! - [`reconnect`] — node/relationship replay and membership reconciliation
//!   (the architecture doc's reconnect-flow phases 2-4).
//! - [`identity`] — PersonNode ↔ Supabase-identity bind and JWT claim decode.
//! - [`apply`] — the pull-apply engine: has_child ordering, orphan-edge buffer,
//!   and the recovered-items log.
//!
//! This module owns the shared state every submodule threads through: the
//! `ProConfig`, the `CloudSyncSvc` gRPC-service struct, and `OrchestratorHandles`
//! (the auth/sync-state plumbing carried across orchestrator iterations).
//!
//! Reconnect/replay/reconciliation-sweep (the SurrealDB 5-phase flow) were
//! removed with the SurrealDB transport in T6; the Realtime client keeps
//! socket-level reconnect, and the full Supabase reconnect/cursor work is T9/T10.

mod apply;
mod grpc;
mod identity;
mod orchestrator;
mod reconnect;

pub use orchestrator::{seed_resumed_session, spawn_orchestrator, AutoSignin};

use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use anyhow::Context;
use nodespace_core::NodeService;
use nodespace_sync::state::SyncStateManager;
use tokio::sync::{watch, Mutex};
use tokio_util::sync::CancellationToken;

use crate::auth::{
    refresh_if_due, AuthState, RefreshConfig, RefreshGate, RefreshOutcome, TokenEntry, TokenStore,
};
use crate::pb::sync_status_event::State as PbState;
use crate::pb::SyncStatusEvent;

/// Tables both sync directions replicate.
const SYNC_TABLES: &[&str] = &["nodes", "relationships"];

/// Per-daemon Pro config. Captured from CLI args at startup.
#[derive(Debug, Clone)]
pub struct ProConfig {
    /// Supabase project URL, e.g. `https://abc.supabase.co`.
    pub base_url: String,
    /// Project anon/publishable key.
    pub anon_key: String,
    /// Tenant schema, e.g. `tenant_demo`.
    pub schema: String,
    /// Default collection the daemon's new nodes join (the atomic
    /// node+`member_of` target). Two daemons must share one to see each other.
    pub collection: String,
    /// User identity tag (`<id>` → `<id>@local` dev email + per-user paths).
    pub user_id: String,
    /// Supabase Auth email for the `--auto-signin` password grant (dev/test).
    pub email: String,
    /// Supabase Auth password for `--auto-signin` (dev/test).
    pub password: String,
    /// Pre-acquired access-token JWT (dev/test). When non-empty, `--auto-signin`
    /// uses it directly instead of the password grant — lets a headless harness
    /// (two-daemon smoke / UI demo) mint JWTs via the admin flow and inject them
    /// without storing passwords.
    pub access_token: String,
}

/// gRPC service state.
pub struct CloudSyncSvc {
    pub config: ProConfig,
    /// Local NodeService — drives both push (subscribe to domain events) and the
    /// pull apply closure.
    pub node_service: Arc<NodeService>,
    /// Cancellation hands shutdown down to spawned orchestrator loops.
    pub cancel: CancellationToken,
    token_store: TokenStore,
    auth_state_tx: watch::Sender<AuthState>,
    /// Worker URL captured on the most recent successful PKCE (refresh target).
    last_worker_url: Arc<Mutex<Option<String>>>,
    refresh_lock: Arc<Mutex<RefreshGate>>,
    sync_state: Arc<Mutex<SyncStateManager>>,
    status_tx: watch::Sender<SyncStatusEvent>,
    status_rx: watch::Receiver<SyncStatusEvent>,
    /// Bumped by `SignOut` to tear down the live connection: the orchestrator
    /// loop selects on a subscriber of this and returns to its no-token path
    /// (S6). A generation counter (not a `Notify`) so a sign-out that
    /// lands between iterations can't leave a stray permit that would drop a
    /// later fresh session.
    signout_tx: watch::Sender<u64>,
    /// Bumped by `EnableSync` after it flips `sync_enabled` → true, to kick the
    /// push sweep now that the connection is already live. Without it, enabling
    /// sync after sign-in (the consent-after-auth flow) flips the flag but leaves
    /// the pre-existing local graph unpushed until the next local create or
    /// reconnect. Same generation-counter shape as `signout_tx` so a bump that
    /// lands between loop iterations isn't lost.
    enable_sync_tx: watch::Sender<u64>,
    /// Current signed-in user's email (decoded from the JWT), stamped onto every
    /// `WatchSyncStatus` event so the UI can show "signed in as <email>" (S6).
    /// Empty when signed out.
    user_email_tx: watch::Sender<String>,
    /// Set once the first orchestrator loop is spawned; suppresses duplicate
    /// spawns. `spawn_orchestrator` is reachable from three paths — boot session
    /// resume, every interactive `InitiateOAuth`, and `--auto-signin` — and the
    /// loop never exits (on sign-out it parks on the shared token store's
    /// `wait_for_change`), so a second spawn would build a second live
    /// `SupabaseSyncService`: a doubled startup catch-up sweep, doubled cloud
    /// reads/egress, and two connections joining the same channels. A later
    /// sign-in still works with the duplicate suppressed because it deposits its
    /// token into the shared store, which the parked loop wakes on.
    orchestrator_spawned: Arc<AtomicBool>,
}

impl CloudSyncSvc {
    pub fn new(
        config: ProConfig,
        node_service: Arc<NodeService>,
        sync_state: Arc<Mutex<SyncStateManager>>,
        cancel: CancellationToken,
    ) -> Self {
        let init = SyncStatusEvent {
            state: PbState::Disconnected as i32,
            detail: "daemon boot — no sign-in attempt yet".into(),
            ..Default::default()
        };
        let (status_tx, status_rx) = watch::channel(init);
        let (auth_state_tx, _auth_state_rx) = watch::channel(AuthState::ReauthRequired {
            reason: crate::auth::ReauthReason::NeverAuthenticated,
        });
        let (signout_tx, _) = watch::channel(0u64);
        let (enable_sync_tx, _) = watch::channel(0u64);
        let (user_email_tx, _) = watch::channel(String::new());
        Self {
            config,
            node_service,
            cancel,
            token_store: TokenStore::new(),
            auth_state_tx,
            last_worker_url: Arc::new(Mutex::new(None)),
            refresh_lock: Arc::new(Mutex::new(RefreshGate::default())),
            sync_state,
            status_tx,
            status_rx,
            signout_tx,
            enable_sync_tx,
            user_email_tx,
            orchestrator_spawned: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Clone the status sender so `--auto-signin` can drive the same channel
    /// `WatchSyncStatus` subscribers see.
    pub fn status_tx_handle(&self) -> watch::Sender<SyncStatusEvent> {
        self.status_tx.clone()
    }

    /// Group the orchestrator-loop plumbing for [`spawn_orchestrator`].
    pub fn handles(&self) -> OrchestratorHandles {
        OrchestratorHandles {
            token_store: self.token_store.clone(),
            auth_state_tx: self.auth_state_tx.clone(),
            last_worker_url: self.last_worker_url.clone(),
            refresh_lock: self.refresh_lock.clone(),
            sync_state: self.sync_state.clone(),
            schema: self.config.schema.clone(),
            signout_rx: self.signout_tx.subscribe(),
            enable_sync_rx: self.enable_sync_tx.subscribe(),
            user_email_tx: self.user_email_tx.clone(),
            orchestrator_spawned: self.orchestrator_spawned.clone(),
        }
    }
}

/// Auth + state plumbing the orchestrator loop carries across iterations.
#[derive(Clone)]
pub struct OrchestratorHandles {
    pub token_store: TokenStore,
    pub auth_state_tx: watch::Sender<AuthState>,
    pub last_worker_url: Arc<Mutex<Option<String>>>,
    pub refresh_lock: Arc<Mutex<RefreshGate>>,
    /// Per-user sync state — the `sync_seq` cursor the reconnect replay (T9/T10)
    /// reads and advances.
    pub sync_state: Arc<Mutex<SyncStateManager>>,
    /// Tenant schema — scopes the keychain session item so two tenants on one
    /// machine don't collide (S2). Lets `persist_session` build the
    /// tenant-scoped `KeychainStore` without threading config through the refresh
    /// loop.
    pub schema: String,
    /// Sign-out signal (S6): the loop selects on `changed` to tear down
    /// the current connection when the user signs out. A fresh subscriber per
    /// `handles()` call.
    pub signout_rx: watch::Receiver<u64>,
    /// Enable-sync signal: the push sweep selects on `changed()` to run an
    /// immediate heal pass when the user opts into sync on an already-live
    /// connection (consent-after-sign-in). A fresh subscriber per `handles()` call.
    pub enable_sync_rx: watch::Receiver<u64>,
    /// Publishes the signed-in user's email so `WatchSyncStatus` can stamp it
    /// onto outgoing events (S6). The loop sets it on each connect.
    pub user_email_tx: watch::Sender<String>,
    /// Shared spawn-once latch (see `CloudSyncSvc::orchestrator_spawned`).
    /// `spawn_orchestrator` compare-and-sets this false→true and returns early
    /// if it was already set, so no more than one orchestrator loop ever runs.
    pub orchestrator_spawned: Arc<AtomicBool>,
}

impl OrchestratorHandles {
    /// The current JWT + refresh-token entry, or `None` if signed out.
    pub async fn current_token(&self) -> Option<TokenEntry> {
        self.token_store.current().await
    }

    /// Proactive refresh through this handle's `token_store` + `refresh_lock` +
    /// `auth_state_tx` — the trio that always travels together at every refresh
    /// call site (boundary refresh, in-session refresh). Returns `None` on the
    /// password-grant / auto-signin path (no Worker URL recorded, so there is
    /// nothing to refresh against).
    pub async fn refresh_if_due(&self) -> Option<Result<RefreshOutcome, anyhow::Error>> {
        let worker_url = self.last_worker_url.lock().await.clone()?;
        let config = RefreshConfig::new(worker_url);
        Some(
            refresh_if_due(
                &self.token_store,
                &self.refresh_lock,
                &self.auth_state_tx,
                &config,
            )
            .await,
        )
    }

    /// Persist the current session — the rotating refresh token + worker URL —
    /// so the daemon resumes without a new sign-in after a restart.
    /// Best-effort: called after sign-in and after each successful refresh (the
    /// refresh token rotates, so the latest must be saved). Does nothing without
    /// a refresh token.
    pub async fn persist_session(&self, user_id: &str) {
        let worker = self.last_worker_url.lock().await.clone();
        let refresh = self
            .token_store
            .current()
            .await
            .and_then(|e| e.refresh_token);
        if let (Some(worker), Some(rt)) = (worker, refresh) {
            let store = crate::auth::keychain::KeychainStore::new(&self.schema);
            if let Err(e) = crate::auth::session::save(&store, user_id, &rt, &worker) {
                tracing::debug!(error = %e, "persist session: skipped");
            }
        }
    }
}

/// Per-user sync-state file path. Mirrors the per-user socket convention so two
/// daemons on the same machine don't share state.
pub fn sync_state_path(user_id: &str) -> anyhow::Result<std::path::PathBuf> {
    let home = std::env::var("HOME").context("HOME unset; cannot resolve sync-state path")?;
    Ok(std::path::PathBuf::from(home)
        .join(".nodespace")
        .join(format!("sync-state-{user_id}.json")))
}
