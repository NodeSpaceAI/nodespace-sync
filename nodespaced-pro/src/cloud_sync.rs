//! `CloudSyncService` gRPC adapter + Supabase orchestrator launch.
//!
//! Owns the `watch::Sender<SyncStatusEvent>` driving the `WatchSyncStatus`
//! stream. `InitiateOAuth` runs the PKCE flow (token brokered by the cloud
//! Worker — T13 wires it to Supabase Auth), stores the resulting JWT, and hands
//! off to [`spawn_orchestrator`], which builds a
//! [`nodespace_sync::SupabaseSyncService`] on that JWT and bridges its status
//! into the gRPC-facing watch channel.
//!
//! The boot path (`--auto-signin`) signs in via the Supabase Auth password grant
//! ([`nodespace_sync::auth::supabase::sign_in_password`]) and calls
//! [`spawn_orchestrator`] directly, so the daemon can come up with sync already
//! running for the two-daemon smoke that has no browser.
//!
//! Reconnect/replay/reconciliation-sweep (the SurrealDB 5-phase flow) were
//! removed with the SurrealDB transport in T6; the Realtime client keeps
//! socket-level reconnect, and the full Supabase reconnect/cursor work is T9/T10.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context};
use nodespace_core::services::node_service::extract_mentions;
use nodespace_core::{
    DomainEvent, EventEnvelope, InsertPosition, NodeFilter, NodeService, NodeServiceError,
    NodeUpdate,
};
use nodespace_sync::auth::supabase::sign_in_password;
use nodespace_sync::echo::EchoGuard;
use nodespace_sync::migration::push::{
    is_migratable_id, push_children_edges, push_node, NodePushOutcome,
};
use nodespace_sync::migration::{MigrationConfig, MigrationEvent, MigrationPhase, MigrationPlan};
use nodespace_sync::pull::membership::{
    call_membership_rpc, diff_membership, diff_membership_with_access,
    fetch_accessible_collections, fetch_my_collections, is_suspicious_wholesale_loss,
    redeem_my_invites,
};
use nodespace_sync::pull::realtime::RealtimeConfig;
use nodespace_sync::pull::replay::{replay_nodes_since, replay_relationships_since};
use nodespace_sync::pull::supabase::{ApplySupabase, RemoteApply};
use nodespace_sync::push::postgrest::{PostgrestConfig, PostgrestWriter};
use nodespace_sync::push::supabase::PushNode;
use nodespace_sync::{SupabaseSyncConfig, SupabaseSyncService, SyncStatus};
use tokio::sync::{broadcast, mpsc, watch, Mutex};
use tokio_stream::wrappers::WatchStream;
use tokio_stream::StreamExt;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status};
use tracing::{debug, error, info, warn};

use crate::auth::{
    refresh_if_due, AuthState, Pkce, ReauthReason, RefreshConfig, RefreshGate, RefreshOutcome,
    TokenEntry, TokenStore,
};
use crate::pb::cloud_sync_service_server::CloudSyncService as CloudSyncServiceGrpc;
use crate::pb::migration_progress_event::Phase as PbMigrationPhase;
use crate::pb::sync_status_event::State as PbState;
use crate::pb::{
    AcceptInviteRequest, ApproveRequestRequest, CreateInviteRequest, CreateInviteResponse,
    GetIdentityRequest, GetIdentityResponse, InitiateOAuthRequest, InitiateOAuthResponse, Invite,
    JoinRequest, LeaveCollectionRequest, ListInvitesRequest, ListInvitesResponse,
    ListMembersRequest, ListMembersResponse, ListRequestsRequest, ListRequestsResponse, Member,
    MembershipAck, MigrationProgressEvent, MigrationRequest, RemoveMemberRequest,
    RequestJoinRequest, RequestJoinResponse, RevokeInviteRequest, SetMemberRequest, SignOutRequest,
    SignOutResponse, SyncStatusEvent, TriggerSyncRequest, TriggerSyncResponse,
    WatchSyncStatusRequest,
};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use nodespace_sync::state::SyncStateManager;

/// Tables both sync directions replicate.
const SYNC_TABLES: &[&str] = &["nodes", "relationships"];

/// Safety cap on the live orphan-edge buffer (see [`DaemonApply::pending_edges`]).
/// An edge whose endpoint node never arrives (e.g. the node is outside this user's
/// access, or was deleted) would otherwise sit buffered for the daemon's lifetime.
/// Bounded well above any realistic in-flight backlog; on overflow the oldest is
/// dropped with a warning rather than growing without limit.
const MAX_PENDING_EDGES: usize = 50_000;

/// Apply-side cache for has_child edges seen on pull (epic #162).
#[derive(Default)]
struct EdgeCache {
    /// Cloud `order` (fractional sibling index) keyed by `(parent, child)` (S2).
    /// Local edge orders are assigned independently by the fractional calculator,
    /// so they don't equal the sender's floats — this remembers each child's
    /// authoritative cloud order so an arriving edge is placed *after* the local
    /// sibling whose cloud order is the greatest one below it, reproducing the
    /// sender's sibling order.
    order: HashMap<(String, String), f64>,
    /// Deterministic cloud edge `id` → `(parent, child)` (S4 / #105). Supabase
    /// Realtime delivers only the PK on DELETE (REPLICA IDENTITY FULL is not
    /// reflected in its payload), so a relationship DELETE can't carry endpoints —
    /// this resolves the id (recorded on every upsert) back to them.
    endpoints: HashMap<String, (String, String)>,
}

/// Reconnect replay re-applies every edge, so a cold cache (restart) refills
/// before it matters.
type OrderCache = Arc<Mutex<EdgeCache>>;

/// Map sync-crate migration phases onto the proto enum at the gRPC boundary.
fn migration_event_to_pb(ev: &MigrationEvent) -> MigrationProgressEvent {
    let phase = match ev.phase {
        MigrationPhase::Scanning => PbMigrationPhase::Scanning,
        // NOTE: under the Supabase rewrite (T16) `Stamping` means **pushing nodes
        // to cloud** — the proto name is kept only to avoid a frontend break; there
        // is no more access_tags stamping.
        MigrationPhase::Stamping => PbMigrationPhase::Stamping,
        // The proto enum has no separate VERIFYING phase — surface as UPLOADING
        // (the post-push readiness step) so the UI shows a final phase before
        // DONE without inventing a new variant.
        MigrationPhase::Verifying => PbMigrationPhase::Uploading,
        MigrationPhase::Done => PbMigrationPhase::Done,
        MigrationPhase::Error => PbMigrationPhase::Error,
    };
    MigrationProgressEvent {
        phase: phase as i32,
        nodes_processed: ev.processed,
        nodes_total: ev.total,
        detail: ev.detail.clone(),
    }
}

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
    /// (#199 S6). A generation counter (not a `Notify`) so a sign-out that
    /// lands between iterations can't leave a stray permit that would drop a
    /// later fresh session.
    signout_tx: watch::Sender<u64>,
    /// Current signed-in user's email (decoded from the JWT), stamped onto every
    /// `WatchSyncStatus` event so the UI can show "signed in as <email>" (#199
    /// S6). Empty when signed out.
    user_email_tx: watch::Sender<String>,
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
            reason: ReauthReason::NeverAuthenticated,
        });
        let (signout_tx, _) = watch::channel(0u64);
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
            user_email_tx,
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
            user_email_tx: self.user_email_tx.clone(),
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
    /// machine don't collide (#199 S2). Lets `persist_session` build the
    /// tenant-scoped `KeychainStore` without threading config through the refresh
    /// loop.
    pub schema: String,
    /// Sign-out signal (#199 S6): the loop selects on `changed()` to tear down
    /// the current connection when the user signs out. A fresh subscriber per
    /// `handles()` call.
    pub signout_rx: watch::Receiver<u64>,
    /// Publishes the signed-in user's email so `WatchSyncStatus` can stamp it
    /// onto outgoing events (#199 S6). The loop sets it on each connect.
    pub user_email_tx: watch::Sender<String>,
}

/// Per-user sync-state file path. Mirrors the per-user socket convention so two
/// daemons on the same machine don't share state.
pub fn sync_state_path(user_id: &str) -> anyhow::Result<std::path::PathBuf> {
    let home = std::env::var("HOME").context("HOME unset; cannot resolve sync-state path")?;
    Ok(std::path::PathBuf::from(home)
        .join(".nodespace")
        .join(format!("sync-state-{user_id}.json")))
}

/// Per-user **local-only** recovered-items log (core#1303 population). When a
/// conflict-loss is about to overwrite a genuine local edit on apply, the superseded
/// content is snapshotted here — one JSON object per line. It stays on THIS device
/// (never synced — collaborators must not see another user's superseded edit); a
/// future desktop viewer reads it back. Loser-preservation, not silent drop.
pub fn recovery_log_path(user_id: &str) -> anyhow::Result<std::path::PathBuf> {
    let home = std::env::var("HOME").context("HOME unset; cannot resolve recovery-log path")?;
    Ok(std::path::PathBuf::from(home)
        .join(".nodespace")
        .join(format!("recovered-items-{user_id}.jsonl")))
}

/// Process-global recovery-log path, set once at daemon startup so the free-function
/// apply path can record without threading it through every call site.
static RECOVERY_LOG: std::sync::OnceLock<Option<std::path::PathBuf>> = std::sync::OnceLock::new();

/// Initialise the recovery-log path for this daemon's user (first set wins).
fn init_recovery_log(user_id: &str) {
    let _ = RECOVERY_LOG.set(recovery_log_path(user_id).ok());
}

/// Append one superseded local edit to the recovery log. Best-effort: a recovery
/// failure (or an uninitialised log, e.g. in a unit test) must never break sync.
fn record_recovered_item(
    node_id: &str,
    superseded_content: &str,
    superseded_modified_at: DateTime<Utc>,
    winning_content: &str,
    winning_modified_at: DateTime<Utc>,
) {
    let Some(Some(path)) = RECOVERY_LOG.get() else {
        return;
    };
    let line = serde_json::json!({
        "node_id": node_id,
        "superseded_content": superseded_content,
        "superseded_modified_at": superseded_modified_at.to_rfc3339(),
        "winning_content": winning_content,
        "winning_modified_at": winning_modified_at.to_rfc3339(),
        "recovered_at": Utc::now().to_rfc3339(),
    })
    .to_string();
    use std::io::Write as _;
    let appended = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .and_then(|mut f| writeln!(f, "{line}"));
    match appended {
        Ok(()) => {
            info!(node_id, log = %path.display(), "recovered-items: snapshotted superseded local edit before LWW overwrite")
        }
        Err(e) => warn!(node_id, error = %e, "recovered-items: append failed (sync unaffected)"),
    }
}

/// Spawn the Supabase orchestrator loop.
///
/// Each iteration: read the current JWT from [`TokenStore`] (proactively
/// refreshing if a Worker is configured), build a [`SupabaseSyncService`] on it,
/// run until it exits `Degraded`, then back off and loop. Reconnect/replay/sweep
/// are deferred to T9/T10 — the Realtime client handles socket-level reconnect.
/// Seed a resumed Pro session (#199 S3) into the orchestrator handles so the
/// proactive-refresh step mints a fresh JWT and starts sync with no sign-in UI.
/// Loads the saved **refresh token** into the token bus as an already-expired
/// entry (so the first refresh tick fires immediately) and records the worker URL
/// the refresh grant targets. A revoked/expired token simply fails that refresh →
/// the orchestrator surfaces `ReauthRequired` and falls back to a normal sign-in
/// (no crash, no spin). Identity correctness on resume is guaranteed by the
/// reconciling bind (#199 1a); the tenant-recognition gate is S4.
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
    *handles.last_worker_url.lock().await = Some(session.worker_url);
}

pub fn spawn_orchestrator(
    handles: OrchestratorHandles,
    node_service: Arc<NodeService>,
    config: ProConfig,
    status_tx: watch::Sender<SyncStatusEvent>,
    cancel: CancellationToken,
) {
    // Apply-side NodeService is tagged `sync-service` so the L1 echo gate
    // suppresses the resulting domain event from being re-pushed.
    let sync_service_local: Arc<NodeService> = Arc::new(node_service.with_client("sync-service"));
    let echo = Arc::new(EchoGuard::new());

    tokio::spawn(run_orchestrator_loop(OrchestratorContext {
        handles,
        node_service,
        sync_service_local,
        echo,
        config,
        status_tx,
        cancel,
    }));
}

struct OrchestratorContext {
    handles: OrchestratorHandles,
    node_service: Arc<NodeService>,
    sync_service_local: Arc<NodeService>,
    echo: Arc<EchoGuard>,
    config: ProConfig,
    status_tx: watch::Sender<SyncStatusEvent>,
    cancel: CancellationToken,
}

async fn run_orchestrator_loop(ctx: OrchestratorContext) {
    let OrchestratorContext {
        handles,
        node_service,
        sync_service_local,
        echo,
        config,
        status_tx,
        cancel,
    } = ctx;

    // Local-only recovered-items log for this user (core#1303 population).
    init_recovery_log(&config.user_id);

    // Sign-out signal (#199 S6): the connected phase selects on this to tear the
    // live connection down when the user signs out.
    let mut signout_rx = handles.signout_rx.clone();

    const BACKOFF_BASE: Duration = Duration::from_secs(2);
    const BACKOFF_CAP: Duration = Duration::from_secs(60);
    const HEALTHY_UPTIME: Duration = Duration::from_secs(30);
    let mut backoff = BACKOFF_BASE;

    loop {
        if cancel.is_cancelled() {
            info!("orchestrator loop: cancelled");
            return;
        }

        // --- Step 1 — token or wait ---
        if handles.token_store.current().await.is_none() {
            let _ = handles.auth_state_tx.send(AuthState::ReauthRequired {
                reason: ReauthReason::NeverAuthenticated,
            });
            let _ = status_tx.send(SyncStatusEvent {
                state: PbState::AuthRequired as i32,
                detail: "no token — awaiting sign-in".into(),
                ..Default::default()
            });
            tokio::select! {
                _ = cancel.cancelled() => continue,
                _ = tokio::time::sleep(backoff) => {},
                _ = handles.token_store.wait_for_change() => {},
            }
            backoff = (backoff * 2).min(BACKOFF_CAP);
            continue;
        }

        // --- Step 1.5 — proactive refresh BEFORE using the token (Worker path only) ---
        if let Some(rc) = build_refresh_config(&handles).await {
            match refresh_if_due(
                &handles.token_store,
                &handles.refresh_lock,
                &handles.auth_state_tx,
                &rc,
            )
            .await
            {
                // The refresh token rotates on success, so re-persist the latest (#154).
                Ok(RefreshOutcome::Refreshed) => persist_session(&config.user_id, &handles).await,
                Ok(RefreshOutcome::Skipped) => {}
                Ok(RefreshOutcome::ReauthRequired) => {
                    // The saved refresh token is dead — drop it so we don't retry it
                    // every boot; fall back to a real sign-in.
                    crate::auth::session::clear(
                        &crate::auth::keychain::KeychainStore::new(&config.schema),
                        &config.user_id,
                    );
                    let _ = status_tx.send(SyncStatusEvent {
                        state: PbState::AuthRequired as i32,
                        detail: "refresh failed — awaiting re-sign-in".into(),
                        ..Default::default()
                    });
                    wait_or_cancel(&cancel, backoff).await;
                    backoff = (backoff * 2).min(BACKOFF_CAP);
                    continue;
                }
                Err(e) => debug!(error = %e, "proactive refresh: debounced / transient"),
            }
        }
        let Some(token) = handles.token_store.current().await else {
            continue;
        };

        // --- Step 2 — start the live service, then run the heavy startup catch-up
        //     (reconnect replay + relationship reconciliation + membership
        //     reconcile) in the BACKGROUND so first paint isn't gated on it. ---
        //
        // The local SQLite store is already fully served by the daemon at this
        // point; the multi-minute catch-up (observed: replayed=24191,
        // reconciliation edges=39179) must not block the UI from reading it. We
        // surface a `Syncing` state on the pill while it runs (see the bridge
        // below), instead of a blocking "Connecting"/"Loading..." (#249).
        let iter_start = std::time::Instant::now();
        let jwt = token.access_token;
        // Surface the signed-in identity for the UI ("signed in as <email>", #199
        // S6). Decoded from the JWT so it's present on the silent-resume path where
        // the frontend never sees an OAuth response.
        let user_email = jwt_email(&jwt).unwrap_or_default();
        let _ = handles.user_email_tx.send(user_email.clone());
        // Cloned for the background startup catch-up task below; `jwt` itself is
        // moved into the live `RealtimeConfig` a few lines down.
        let sweep_jwt = jwt.clone();
        // Flip the pill to SYNCING immediately (carrying the identity) so it reads
        // "Syncing…" the moment we're authenticated, rather than sitting on a stale
        // "Connecting" for the whole background catch-up window (#249).
        let _ = status_tx.send(SyncStatusEvent {
            state: PbState::Syncing as i32,
            detail: "catching up with cloud".into(),
            user_email: user_email.clone(),
        });
        // Auto-admin bootstrap (#126, ADR-037 §6) is handled server-side: the cloud
        // `auto_admin_on_restrict` trigger grants the actor admin atomically when a
        // collection flips restrictedToMembers→true. A client-side INSERT here would
        // also be RLS-rejected for a non-admin (`can_modify_membership`), so there is
        // no daemon-side bootstrap.

        // Live token bus for THIS connection (#186). The in-session refresh task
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
        );
        let domain_events = node_service.subscribe_to_events();
        let fetch = build_fetch(node_service.clone(), config.collection.clone());
        let apply = DaemonApply {
            ns: sync_service_local.clone(),
            sync_state: handles.sync_state.clone(),
            pending_edges: Arc::new(Mutex::new(Vec::new())),
            order_cache: Arc::new(Mutex::new(EdgeCache::default())),
        };

        let svc = SupabaseSyncService::new(SupabaseSyncConfig {
            realtime,
            postgrest,
            echo: echo.clone(),
            domain_events,
            fetch,
            apply,
            // The daemon owns refresh (Worker-brokered token_store + refresh_lock),
            // so we drive the service's token bus externally rather than letting it
            // refresh against GoTrue too (which would race two owners on the rotating
            // refresh token). `run_in_session_token_refresh` below publishes each
            // rotation onto `token_tx`; the service consumes `token_rx` for realtime
            // (leave+re-join) and push, keeping the session alive until logout (#186).
            session: None,
            external_token_rx: Some(token_rx.clone()),
            cancel: cancel.clone(),
            // Live-push bookkeeping (#214): mark_synced on each successful push so
            // the connect-heal sweep skips the already-synced graph next reconnect.
            sync_state: Some(handles.sync_state.clone()),
        });

        // Tracks whether the background startup catch-up (below) has finished. The
        // status bridge reads this so the pill shows "Syncing…" (rather than
        // "Synced") until BOTH the live socket is connected AND the catch-up is
        // done — an honest signal that a background sweep is still filling in
        // history (#249). Seeded `false`; the sweep task sets it `true` on
        // completion.
        let (sweep_done_tx, sweep_done_rx) = watch::channel(false);

        // Bridge svc status → gRPC status, scoped to this iteration. While the
        // background catch-up runs, a live-socket `Connected` is downgraded to
        // `Syncing` so the pill doesn't flip to "Synced" before history has caught
        // up; every other state (Connecting/Error/etc.) passes through unchanged.
        // The bridge also wakes when the catch-up finishes (`sweep_done`), so a
        // socket that is already `Connected` gets re-emitted as the real `Connected`
        // then — otherwise the pill could stay "Syncing…" with no further socket
        // event to trigger a re-evaluation (#249).
        let mut svc_status_rx = svc.subscribe_status();
        let bridge_status_tx = status_tx.clone();
        let bridge_cancel = cancel.clone();
        let mut bridge_sweep_done = sweep_done_rx.clone();
        let bridge_email = user_email.clone();
        let bridge = tokio::spawn(async move {
            // Emit the current svc status, downgrading a premature `Connected` to
            // `Syncing` until the background catch-up is done.
            let emit = |bridge_status_tx: &watch::Sender<SyncStatusEvent>,
                        s: &SyncStatus,
                        sweep_done: bool| {
                let mut ev = sync_status_to_pb(s);
                if ev.state == PbState::Connected as i32 && !sweep_done {
                    ev.state = PbState::Syncing as i32;
                    ev.detail = "catching up with cloud".into();
                }
                if ev.user_email.is_empty() {
                    ev.user_email = bridge_email.clone();
                }
                let _ = bridge_status_tx.send(ev);
            };
            loop {
                tokio::select! {
                    _ = bridge_cancel.cancelled() => return,
                    changed = svc_status_rx.changed() => {
                        if changed.is_err() { return; }
                        let s = svc_status_rx.borrow().clone();
                        emit(&bridge_status_tx, &s, *bridge_sweep_done.borrow());
                    }
                    changed = bridge_sweep_done.changed() => {
                        if changed.is_err() {
                            // Sweep task dropped its sender without signalling done
                            // (e.g. cancelled). Leave the last status as-is; the next
                            // socket event or orchestrator iteration corrects it.
                            continue;
                        }
                        // Catch-up finished — re-emit the current socket status so a
                        // held-back `Connected` is promoted from `Syncing` to `Synced`.
                        let s = svc_status_rx.borrow().clone();
                        emit(&bridge_status_tx, &s, *bridge_sweep_done.borrow());
                    }
                }
            }
        });

        // Identity bind (#125, ADR-037) runs INLINE here — before the daemon
        // advertises `Authenticated` below and before the background catch-up spawns.
        // It is a single idempotent `auth_identities` row (one round-trip, not
        // O(nodes)), so it doesn't meaningfully delay first paint. It MUST land before
        // we report authenticated: the membership RPCs (`accept_invite` /
        // `create_invite` / `GetIdentity`) resolve the caller server-side via
        // `auth.uid()` → `auth_identities`, so an as-yet-unbound identity would 403
        // "no bound identity" for anything a user does in the cold-start window — the
        // very first thing a new user does is redeem an invite from the onboarding
        // inbox. Keeping it inline (rather than first-in-the-sweep) also guarantees it
        // precedes the redeem/reconcile steps below, which resolve this user's
        // identity/email. Replay is independent of the bind (it pulls by JWT/RLS, not
        // by local identity), so backgrounding it while the bind runs inline is safe.
        ensure_identity_bound(&config, &sweep_jwt, &node_service, &handles.sync_state).await;

        // Background startup catch-up (#249): reconnect replay + relationship
        // reconciliation, pending-invite redemption, and membership reconcile. These
        // formerly ran inline BEFORE the live service was built, gating first paint on
        // a multi-minute sweep. They run in the SAME ORDER as before — replay → redeem
        // → reconcile — but now concurrently with the live socket, so the daemon
        // serves local reads immediately. (Identity bind was hoisted out to run inline
        // above; the membership steps here still run strictly after it.)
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
            tokio::spawn(async move {
                tokio::select! {
                    _ = sweep_cancel.cancelled() => {}
                    _ = async {
                        run_reconnect_replay(&config, &jwt, &sync_service_local, &sync_state).await;
                        // Redeem any pending email-bound invites (M4, #146) now that the
                        // identity is bound (inline, above) — the reconcile below then
                        // pulls the collection.
                        redeem_pending_invites(&config, &jwt).await;
                        // Membership reconcile: catch collections gained/lost while offline
                        // (T9, #95). A kicked user's collection drops out of my_collection_ids
                        // here → the lost path wipes its local subtree.
                        reconcile_membership(&config, &jwt, &sync_service_local, &sync_state).await;
                    } => {
                        let _ = sweep_done_tx.send(true);
                    }
                }
            })
        };

        // Post-import push-unsynced sweep (#212). The bulk-import path notifies
        // root-only (`bulk_create_hierarchy_root_notify`), so the live event-driven
        // push never sees the child content nodes and they stay local-only. This
        // independent task closes that gap: a connect-time heal pass plus a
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
                ),
                echo.clone(),
            );
            let ns = node_service.clone();
            let state = handles.sync_state.clone();
            let collection = config.collection.clone();
            let events = node_service.subscribe_to_events();
            let sweep_cancel = cancel.clone();
            let sweep_token_rx = token_rx.clone();
            tokio::spawn(async move {
                run_unsynced_push_sweep(
                    writer,
                    sweep_token_rx,
                    ns,
                    state,
                    collection,
                    events,
                    sweep_cancel,
                )
                .await
            })
        };

        // In-session token refresh (#186): keep THIS connection's JWT fresh for its
        // whole life — not just at orchestrator-iteration boundaries — and publish
        // each rotation on the live bus so realtime/push switch to the
        // new token before the old one is rejected. Single auth owner (token_store +
        // refresh_lock), so no GoTrue race with the boundary refresh (Step 1.5).
        let token_refresh = {
            let handles = handles.clone();
            let user_id = config.user_id.clone();
            let refresh_cancel = cancel.clone();
            tokio::spawn(async move {
                run_in_session_token_refresh(handles, user_id, token_tx, refresh_cancel).await
            })
        };

        let _ = handles.auth_state_tx.send(AuthState::Authenticated);
        // Run until the service exits OR the user signs out (#199 S6). Mark the
        // current sign-out generation seen first, then react only to a NEW bump.
        // On sign-out the token store is already cleared, so returning here falls
        // through the teardown below and the next iteration's Step 1 reports
        // AUTH_REQUIRED.
        //
        // Accepted edge: a SignOut that lands in the connect window — after the
        // token was fetched (Step 2) but before this borrow_and_update, a span that
        // now covers only the inline `ensure_identity_bound` (one round-trip; replay
        // and reconcile were moved to the cancellable background sweep) — is consumed
        // here, so the current svc.run() keeps running under the already-copied JWT
        // until it exits on its own; the cleared token store then forces the NEXT
        // iteration to re-auth. It's the user's own session, so no data exposure —
        // just not an instant socket teardown in that narrow window.
        signout_rx.borrow_and_update();
        let result = tokio::select! {
            r = svc.run() => r,
            _ = signout_rx.changed() => {
                info!("orchestrator loop: sign-out requested — tearing down live connection");
                Ok(())
            }
        };
        bridge.abort();
        unsynced_sweep.abort();
        token_refresh.abort();
        startup_sweep.abort();
        // Await the aborted sweep before the next iteration spawns a replacement
        // (#183-C1). `abort()` only flags cancellation at the next poll, so a sweep
        // parked mid-HTTP could otherwise complete one more cloud write
        // concurrently with its fresh replacement — double-pushing. Awaiting the
        // handle guarantees the old task is gone first (returns promptly: the
        // dropped future cancels the in-flight request). The startup catch-up is
        // awaited for the same reason — its replay/reconcile applies must not run
        // concurrently with the next iteration's replacement.
        let _ = bridge.await;
        let _ = unsynced_sweep.await;
        let _ = token_refresh.await;
        let _ = startup_sweep.await;
        let uptime = iter_start.elapsed();

        if cancel.is_cancelled() {
            info!("orchestrator loop: cancelled mid-run");
            return;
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

/// After the last local node-create event, wait this long with no further events
/// before sweeping (#212). A bulk import emits a burst of root NodeCreated events;
/// debouncing coalesces them into a single sweep once the import settles, instead
/// of one sweep per event.
const UNSYNCED_SWEEP_DEBOUNCE: Duration = Duration::from_secs(3);

/// Whether a domain event is a *local* (not sync-applied) node CREATE — the only
/// event class that can leave cloud-missing nodes behind under root-only-notify
/// bulk import. Sync-applied events carry the sync-service origin tag (L1) and are
/// ignored so the sweep doesn't re-fire on everything we just pulled down.
fn is_local_node_create(env: &EventEnvelope) -> bool {
    matches!(env.event, DomainEvent::NodeCreated { .. })
        && !EchoGuard::is_own_event(env.metadata.source_client_id.as_deref())
}

/// Post-import "push unsynced" sweep (#212). The bulk-import path
/// (`bulk_create_hierarchy_root_notify`) emits a `NodeCreated` event only for each
/// document ROOT, not the child content nodes, while the Pro push is event-driven
/// — so imported children never push and stay local-only (1477 created, ~129
/// reached the tenant in the repro). This independent task closes the gap:
///
/// 1. a **connect-time heal** pass (catches imports done while the socket was down);
/// 2. a **debounced pass after each settled burst** of local node-create events
///    (catches an in-session import — Michael's case).
///
/// Each pass scans local nodes, pushes any the cloud is missing via the idempotent
/// atomic node+`member_of` insert (a `23505` means already present), then the
/// `has_child` edges. `mark_synced`/`find_unsynced_nodes` bookkeeping keeps
/// steady-state passes cheap — only genuinely cloud-missing nodes are pushed, so an
/// idle session does no network work. Best-effort: every error is logged and
/// never stalls node/edge sync. Exits on cancellation.
async fn run_unsynced_push_sweep(
    writer: PostgrestWriter,
    token_rx: watch::Receiver<String>,
    node_service: Arc<NodeService>,
    sync_state: Arc<Mutex<SyncStateManager>>,
    collection: String,
    mut events: broadcast::Receiver<EventEnvelope>,
    cancel: CancellationToken,
) {
    // Connect-time heal: push anything imported while the socket was down.
    {
        let jwt = token_rx.borrow().clone();
        if let Err(e) = push_unsynced_once(
            &writer,
            &jwt,
            &node_service,
            &sync_state,
            &collection,
            &cancel,
        )
        .await
        {
            warn!(error = %e, "unsynced push sweep (connect heal) errored — node/edge sync unaffected");
        }
    }

    loop {
        // Wait for a local node-create that may have left unsynced descendants.
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return,
            ev = events.recv() => match ev {
                Ok(env) if is_local_node_create(&env) => {}
                Ok(_) => continue, // sync-applied / update / edge / delete — not our trigger
                Err(broadcast::error::RecvError::Lagged(_)) => {} // missed events — sweep to be safe
                Err(broadcast::error::RecvError::Closed) => return,
            },
        }
        // Debounce: drain the rest of the burst until the stream is quiet for the
        // window, so a 1000-node import sweeps once, not 1000 times.
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                drained = events.recv() => match drained {
                    Ok(_) => continue,
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                },
                _ = tokio::time::sleep(UNSYNCED_SWEEP_DEBOUNCE) => break,
            }
        }
        let jwt = token_rx.borrow().clone();
        if let Err(e) = push_unsynced_once(
            &writer,
            &jwt,
            &node_service,
            &sync_state,
            &collection,
            &cancel,
        )
        .await
        {
            warn!(error = %e, "unsynced push sweep errored — node/edge sync unaffected");
        }
    }
}

/// One sweep pass: find every local node the cloud is missing (`local_version >
/// last_synced`), push it via the atomic node+`member_of` insert, mark it synced,
/// then push the `has_child` edges for the landed set and their parents.
async fn push_unsynced_once(
    writer: &PostgrestWriter,
    jwt: &str,
    node_service: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    collection: &str,
    cancel: &CancellationToken,
) -> anyhow::Result<()> {
    // Snapshot local nodes. Symbolic/system scaffolding the UUID-keyed cloud can't
    // hold is skipped (same gate the migration push uses).
    let all = node_service
        .query_nodes(NodeFilter::default())
        .await
        .map_err(|e| anyhow!(e.to_string()))?;
    let mut local_versions: HashMap<String, u64> = HashMap::new();
    let mut by_id: HashMap<String, nodespace_core::Node> = HashMap::new();
    for n in all {
        if !is_migratable_id(&n.id) {
            continue;
        }
        local_versions.insert(n.id.clone(), n.version.max(0) as u64);
        by_id.insert(n.id.clone(), n);
    }

    let unsynced = sync_state.lock().await.find_unsynced_nodes(&local_versions);
    if unsynced.is_empty() {
        return Ok(());
    }
    info!(
        count = unsynced.len(),
        "unsynced push sweep: pushing cloud-missing nodes (#212)"
    );

    // Push nodes first so the edges below find their endpoints present.
    let mut pushed = 0;
    let mut already_present = 0;
    let mut rls_rejected = 0;
    let mut landed: Vec<String> = Vec::new();
    for id in &unsynced {
        if cancel.is_cancelled() {
            return Ok(());
        }
        let Some(node) = by_id.get(id) else { continue };
        match push_node(writer, jwt, node, collection).await {
            Ok(NodePushOutcome::Pushed) => {
                pushed += 1;
                landed.push(id.clone());
            }
            // Already in cloud (idempotent 23505) — record it so we stop re-trying.
            Ok(NodePushOutcome::AlreadyPresent) => {
                already_present += 1;
                landed.push(id.clone());
            }
            // RLS rejected the insert — the node did NOT land. Leave it unsynced so a
            // later sweep (once access is granted) retries rather than marking a drop
            // as done.
            Ok(NodePushOutcome::RlsRejected) => rls_rejected += 1,
            Err(e) => {
                warn!(node = %id, error = %e, "unsynced push sweep: node push errored — retry next sweep")
            }
        }
    }

    // Mark the landed nodes synced at their local version so steady-state sweeps
    // skip them (find_unsynced compares local_v > last_synced).
    {
        let mut st = sync_state.lock().await;
        for id in &landed {
            if let Some(&v) = local_versions.get(id) {
                st.mark_synced(id, v);
            }
        }
        if let Err(e) = st.save() {
            warn!(error = %e, "unsynced push sweep: state save failed");
        }
    }

    // Push has_child edges. A landed child's parent→child edge is owned by the
    // PARENT (which may already be synced and thus not in `landed`), so sweep edges
    // for the landed set ∪ their parents. Idempotent via the deterministic edge id
    // (a 23505 / zero-row result is a no-op).
    let mut edge_parents: std::collections::HashSet<String> = landed.iter().cloned().collect();
    for id in &landed {
        if let Ok(Some(parent)) = node_service.get_parent(id).await {
            edge_parents.insert(parent.id);
        }
    }
    let mut edges = 0;
    for parent in edge_parents {
        if cancel.is_cancelled() {
            return Ok(());
        }
        match push_children_edges(node_service, writer, jwt, &parent).await {
            Ok(n) => edges += n,
            Err(e) => {
                warn!(parent = %parent, error = %e, "unsynced push sweep: edge push errored")
            }
        }
    }

    info!(
        pushed,
        already_present, rls_rejected, edges, "unsynced push sweep: complete (#212)"
    );
    Ok(())
}

/// Build the [`RefreshConfig`] for the proactive-refresh call. Returns `None` on
/// the password-grant / auto-signin path (no Worker URL recorded).
async fn build_refresh_config(handles: &OrchestratorHandles) -> Option<RefreshConfig> {
    let worker_url = handles.last_worker_url.lock().await.clone()?;
    Some(RefreshConfig::new(worker_url))
}

/// Keep one live sync connection's access token fresh for its WHOLE lifetime —
/// not just at orchestrator-iteration boundaries — and publish each rotation on
/// the live token bus (`token_tx`) so the realtime channel (leave+re-join via
/// `with_token_source`) and the push path switch to the new
/// JWT *before* the old one is rejected. Without this the seed token expired
/// (~60 min), realtime's `phx_join` was rejected, and the internal reconnect loop
/// spun on the stale token forever (the iteration never returned to refresh) —
/// sync silently died until a manual restart (#186).
///
/// The session therefore lasts **until logout** (or until the refresh token dies),
/// never the access-token lifetime. Single auth owner: it refreshes through the
/// same `token_store` + `refresh_lock` as the boundary refresh (Step 1.5), so the
/// two never race the rotating refresh token. Stops on cancel, a closed bus
/// (sync service gone), a cleared store (logout), or a dead refresh token.
/// Wake inside `refresh_if_due`'s 3-min proactive window so the refresh actually
/// fires and the rotated token reaches the socket before expiry.
const WAKE_BEFORE_EXPIRY: ChronoDuration = ChronoDuration::minutes(2);
/// Never sleep less than this — guards against a busy loop on an already-expired
/// or oddly short token.
const IN_SESSION_MIN_SLEEP: Duration = Duration::from_secs(30);
/// Back-off after a transient/debounced refresh failure before retrying.
const IN_SESSION_ERR_RETRY: Duration = Duration::from_secs(30);

/// How long to sleep before the next refresh, given the token's wall-clock expiry.
/// Pure so the schedule is unit-testable: `expires_at − WAKE_BEFORE_EXPIRY − now`,
/// floored at [`IN_SESSION_MIN_SLEEP`] (also covers already-expired tokens).
fn in_session_refresh_delay(expires_at: DateTime<Utc>, now: DateTime<Utc>) -> Duration {
    (expires_at - WAKE_BEFORE_EXPIRY - now)
        .to_std()
        .unwrap_or(IN_SESSION_MIN_SLEEP)
        .max(IN_SESSION_MIN_SLEEP)
}

async fn run_in_session_token_refresh(
    handles: OrchestratorHandles,
    user_id: String,
    token_tx: watch::Sender<String>,
    cancel: CancellationToken,
) {
    loop {
        // Sleep until shortly before the current token expires.
        let sleep_dur = match handles.token_store.current().await {
            Some(entry) => in_session_refresh_delay(entry.expires_at, Utc::now()),
            // No token: logged out / cleared — the outer loop owns re-auth.
            None => return,
        };
        tokio::select! {
            _ = cancel.cancelled() => return,
            _ = tokio::time::sleep(sleep_dur) => {}
        }

        let Some(rc) = build_refresh_config(&handles).await else {
            // Password-grant / auto-signin path has no Worker URL to refresh against.
            return;
        };
        match refresh_if_due(
            &handles.token_store,
            &handles.refresh_lock,
            &handles.auth_state_tx,
            &rc,
        )
        .await
        {
            Ok(RefreshOutcome::Refreshed) => {
                // Rotating refresh token changed — re-persist the latest (#154).
                persist_session(&user_id, &handles).await;
                match handles.token_store.current().await {
                    Some(entry) => {
                        // Publishing drives the realtime leave+re-join and rotates the
                        // push JWT. A closed bus means the sync
                        // service is gone — stop.
                        if token_tx.send(entry.access_token).is_err() {
                            return;
                        }
                        info!("in-session refresh: rotated token published to live sync");
                    }
                    None => return,
                }
            }
            // Not due yet (clock skew); the next loop recomputes the sleep.
            Ok(RefreshOutcome::Skipped) => {}
            // Dead refresh token — the outer loop escalates to re-auth.
            Ok(RefreshOutcome::ReauthRequired) => return,
            Err(_) => {
                // Transient / debounced — back off briefly and retry.
                tokio::select! {
                    _ = cancel.cancelled() => return,
                    _ = tokio::time::sleep(IN_SESSION_ERR_RETRY) => {}
                }
            }
        }
    }
}

/// Push-side resolver: `node_id` → cloud-row payload. First push (version 1) has
/// no expected cloud version ⇒ atomic node+`member_of` into the collection. The
/// row carries the columns the tenant `nodes` table has, including
/// `lifecycle_status` (trash/archive, S7); `title` stays local-only (derived).
fn build_fetch(
    node_service: Arc<NodeService>,
    collection: String,
) -> impl Fn(String) -> Pin<Box<dyn Future<Output = anyhow::Result<Option<PushNode>>> + Send>>
       + Send
       + Sync
       + 'static {
    move |node_id: String| {
        let ns = node_service.clone();
        let collection = collection.clone();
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
            // (ADR-037 / #119). Both daemons push the same date page under the same
            // TEXT id, so their writes converge and child edges' FK resolves.
            let row = serde_json::json!({
                "id": node.id,
                "node_type": node.node_type,
                "content": node.content,
                "properties": node.properties,
                "version": node.version,
                // Replicate trash/archive across devices (epic #162 / S7). `title`
                // stays local (derived); `lifecycle_status` is real shared state.
                "lifecycle_status": node.lifecycle_status,
                // Replicate the writer's edit time so a content UPDATE advances the
                // cloud row's modified_at (no BEFORE UPDATE trigger does). Without
                // this the cloud timestamp is frozen at insert and true LWW (#114)
                // degrades to local-wins — the OCC conflict path compares this.
                "modified_at": node.modified_at.to_rfc3339(),
            });
            // OCC base = local.version - 1, valid only for the single-writer-per-
            // node pattern (cloud's version tracks local's previous push). This is
            // the load-bearing OCC `expected` value now, not a slice shortcut — a
            // concurrent cross-writer edit makes the UPDATE miss, which is resolved
            // by the ConflictResolver wired in #109 (T8). #108 must not face a real
            // user without #109 stacked on top, or a NotApplied UPDATE is lost.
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
            let collection_id = Some(collection.clone());
            // Local parent (its has_child parent) for structural-conflict detection.
            let local_parent_id = ns.get_parent(&node_id).await.ok().flatten().map(|p| p.id);
            Ok(Some(PushNode {
                row,
                expected_cloud_version: expected,
                collection_id,
                version: node.version,
                local_modified_at: node.modified_at,
                local_parent_id,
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

/// Reconnect replay (T9, uses T10's primitive): pull every `nodes` row with
/// `sync_seq > cursor`, apply it locally, then advance + persist the cursor. Runs
/// at the top of each orchestrator iteration so a freshly-(re)connected session
/// closes the gap the down socket left. Idempotent — re-applying our own writes
/// is a no-op via `apply_node_upsert`'s stale-version gate.
///
/// **Catch-up is upsert-only** (see [`replay_nodes_since`]): a node deleted or
/// access-revoked while offline never appears in a `sync_seq > cursor` SELECT, so
/// the stale local copy is NOT removed here. Owning removals is the reconciliation
/// sweep's job (T9 remainder, #95) — this is not complete catch-up.
async fn run_reconnect_replay(
    config: &ProConfig,
    jwt: &str,
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
) {
    let cursor = sync_state.lock().await.last_sync_cursor();
    // Bound the replay client with the same 30s timeout as the other startup-sweep
    // steps. Replay pages the full history and gates `sweep_done`, so an untimed
    // `.send().await` that stalled would leave the pill frozen on "Syncing…".
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    match replay_nodes_since(
        &http,
        &config.base_url,
        &config.anon_key,
        &config.schema,
        jwt,
        cursor,
    )
    .await
    {
        Ok((applies, _batch_max)) => {
            let n = applies.len();
            // Advance the cursor only to the highest *successfully-applied* seq.
            // On the first failure, stop — that row (and everything after it) is
            // replayed again on the next reconnect, never silently skipped.
            let mut applied_up_to = cursor;
            let mut halted = false;
            // Buffer has_child edges that race ahead of their nodes within this
            // replay batch; each NodeUpsert drains the now-applicable ones so a
            // freshly-started daemon's children aren't left orphaned (see
            // apply_change / drain_pending_edges).
            let pending_edges = Arc::new(Mutex::new(Vec::new()));
            let order_cache: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
            // #188: coalesce the per-node domain events from this replay batch into a
            // single flush. `begin_batch_emit` buffers events per node (last-write-wins)
            // and broadcasts them all when the guard drops, so the desktop app renders
            // the caught-up set in one burst instead of re-rendering once per node as
            // they trickle in across the per-node `apply_change` awaits.
            let node_batch = ns.begin_batch_emit();
            for change in applies {
                let seq = change.sync_seq();
                if apply_change(ns, &pending_edges, &order_cache, change)
                    .await
                    .is_ok()
                {
                    if let Some(s) = seq {
                        applied_up_to = Some(applied_up_to.map_or(s, |p| p.max(s)));
                    }
                } else {
                    halted = true;
                    break;
                }
            }
            // Flush the node-replay burst before the (networked) relationship sweep so
            // the caught-up nodes render promptly as one batch rather than waiting on
            // the edge fetch (#188).
            drop(node_batch);
            // Relationship reconciliation sweep (T10, #96). The node replay above
            // only restores node CONTENT via NodeUpsert — it never recreates the
            // `has_child` EDGE. An edge dropped on the live Realtime channel is
            // otherwise never re-pulled, leaving the child orphaned under its parent.
            //
            // Re-pull `relationships` with `sync_seq > last_rel_cursor` via a
            // DEDICATED cursor — the node and relationship `sync_seq` sequences are
            // independent, so the node cursor can't track edges. The node replay ran
            // first, so the endpoints are already present and edges APPLY rather than
            // buffer; `create_parent_edge` is idempotent. A fresh/wiped daemon has
            // `rel_cursor = None` and re-pulls every edge (consistent because both
            // cursors live in the one state file and are wiped together). This
            // replaces the interim "sweep all edges from 0 every reconnect" (#123).
            let rel_cursor = sync_state.lock().await.last_rel_cursor();
            match replay_relationships_since(
                &http,
                &config.base_url,
                &config.anon_key,
                &config.schema,
                jwt,
                rel_cursor,
            )
            .await
            {
                Ok((rel_applies, rel_max)) => {
                    let rn = rel_applies.len();
                    // Advance the cursor only to the max sync_seq of the contiguous
                    // edges that DURABLY applied. Edges arrive in sync_seq order; the
                    // first that buffers (endpoint not landed) or fails opens a gap —
                    // past it the cursor must not move, or those edges are never
                    // re-pulled (a buffered edge that doesn't survive restart would be
                    // lost). A re-pull of an already-applied edge is idempotent.
                    let mut applied_through: Option<u64> = None;
                    let mut gap = false;
                    // #188: same render-coalescing for the edge sweep — one burst, not
                    // one re-render per edge.
                    let rel_batch = ns.begin_batch_emit();
                    for change in rel_applies {
                        let seq = match &change {
                            RemoteApply::RelUpsert { rel } if rel.sync_seq >= 0 => {
                                Some(rel.sync_seq as u64)
                            }
                            _ => None,
                        };
                        match apply_change(ns, &pending_edges, &order_cache, change).await {
                            Ok(true) if !gap => {
                                if let Some(s) = seq {
                                    applied_through = Some(applied_through.map_or(s, |m| m.max(s)));
                                }
                            }
                            Ok(true) => {} // applied, but after a gap — hold the cursor
                            _ => gap = true, // buffered (Ok(false)) or failed (Err)
                        }
                    }
                    drop(rel_batch); // flush the coalesced edge-apply burst (#188)
                                     // No gap → safe to jump to the batch max (covers no-op RelUpserts
                                     // that carry a seq but apply trivially); otherwise the low-water mark.
                    let advance = if gap { applied_through } else { rel_max };
                    if let Some(rc) = advance {
                        sync_state.lock().await.set_rel_cursor(rc);
                    }
                    if rn > 0 {
                        info!(
                            edges = rn,
                            rel_cursor = ?advance,
                            had_gap = gap,
                            "reconnect replay: relationship reconciliation sweep"
                        );
                    }
                }
                Err(e) => {
                    warn!(error = %e, "reconnect relationship sweep failed — continuing with live sync")
                }
            }
            // Persist unconditionally: `set_sync_cursor` is monotonic, so this also
            // flushes any higher value the live apply advanced in-memory while the
            // replay batch was empty (the case a "save only on non-empty batch"
            // guard would have dropped).
            {
                let mut st = sync_state.lock().await;
                if let Some(s) = applied_up_to {
                    st.set_sync_cursor(s);
                }
                if let Err(e) = st.save() {
                    warn!(error = %e, "reconnect replay: cursor save failed");
                }
            }
            if n > 0 {
                info!(replayed = n, halted_on_failure = halted, cursor = ?applied_up_to, "reconnect replay: applied missed changes");
            }
        }
        Err(e) => warn!(error = %e, "reconnect replay failed — continuing with live sync"),
    }
}

/// Auto-redeem the user's pending email-bound invites at sign-in (M4, #146).
///
/// Best-effort: a failure just means an emailed invite isn't live yet — the next
/// reconnect retries. Runs after `ensure_identity_bound` (so `auth.email()` and the
/// person resolve) and before `reconcile_membership` (which then replays the
/// just-gained collections). Logs the gained collections so the subsequent replay
/// is explainable.
async fn redeem_pending_invites(config: &ProConfig, jwt: &str) {
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    match redeem_my_invites(
        &http,
        &config.base_url,
        &config.anon_key,
        &config.schema,
        jwt,
    )
    .await
    {
        Ok(gained) if !gained.is_empty() => {
            info!(collections = ?gained, "redeemed pending email invites")
        }
        Ok(_) => {}
        Err(e) => debug!(error = %e, "redeem invites: skipped (transient / none)"),
    }
}

/// Persist the current session — the rotating refresh token + worker URL — so the
/// daemon resumes without a new sign-in after a restart (#154). Best-effort:
/// called after sign-in and after each successful refresh (the refresh token
/// rotates, so the latest must be saved). Does nothing without a refresh token.
async fn persist_session(user_id: &str, handles: &OrchestratorHandles) {
    let worker = handles.last_worker_url.lock().await.clone();
    let refresh = handles
        .token_store
        .current()
        .await
        .and_then(|e| e.refresh_token);
    if let (Some(worker), Some(rt)) = (worker, refresh) {
        let store = crate::auth::keychain::KeychainStore::new(&handles.schema);
        if let Err(e) = crate::auth::session::save(&store, user_id, &rt, &worker) {
            debug!(error = %e, "persist session: skipped");
        }
    }
}

/// Reconcile collection membership on reconnect (T9, #95).
///
/// Realtime only streams post-join changes and cursor replay only ever *adds*
/// rows (`sync_seq > cursor`), so a membership change during an outage is invisible
/// to both: a **gained** collection's rows predate the cursor, and a **lost**
/// collection's rows are simply hidden by RLS (never seen as deleted). This closes
/// the gap by diffing the live `my_collection_ids()` set against the last-known set:
///
/// - **gained** → replay from cursor 0 so the now-visible pre-cursor rows land
///   (idempotent: `apply_node_upsert`'s stale-version gate skips rows already
///   current locally). Bounded by RLS to what the user may see.
/// - **lost** → drop that collection's local content via its `has_child` subtree
///   ([`drop_collection_subtree`]). NOTE: `member_of` edges are now replicated
///   locally (#233, so collections are browsable), but the lost-path drop still
///   walks only `has_child` — dropping `member_of`-grouped members on collection
///   loss is many-to-many (a node may belong to a still-accessible collection too)
///   and is deferred to the membership-epic lost path (#143).
///
/// Best-effort: a failed fetch leaves the known set untouched and is retried next
/// reconnect. A collection is folded into / removed from the persisted set ONLY
/// once its catch-up replay / subtree drop actually succeeded — a failure is
/// retried next reconnect, never swallowed (the same silent-gap guard the cursor
/// replay uses).
async fn reconcile_membership(
    config: &ProConfig,
    jwt: &str,
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
) {
    // Timeout-bounded so a hung RPC can't stall the reconnect indefinitely.
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    let current = match fetch_my_collections(
        &http,
        &config.base_url,
        &config.anon_key,
        &config.schema,
        jwt,
    )
    .await
    {
        Ok(c) => c,
        Err(e) => {
            warn!(error = %e, "membership reconcile: fetch failed — keeping known set");
            return;
        }
    };

    let known = sync_state.lock().await.known_collections().to_vec();

    // Wholesale-loss guard: an empty `current` when we previously knew memberships
    // is far more likely a transient bad-but-200 RPC than the user genuinely
    // leaving every collection. Treat it as suspect — skip (no drops, no persist)
    // and re-fetch next reconnect, rather than hard-deleting ALL local data on one
    // successful-looking GET.
    if is_suspicious_wholesale_loss(&known, &current) {
        warn!(
            known = known.len(),
            "membership reconcile: my_collection_ids returned empty but memberships were known — treating as suspect, skipping"
        );
        return;
    }

    // #47: key the delta on ACCESSIBILITY (RLS truth), not raw membership. A
    // sub-collection re-parented under a now-restricted ancestor the user isn't a
    // member of loses access to its whole subtree, yet stays in `my_collection_ids`
    // — so the membership-only diff never drops it and the cursor catch-up
    // (upsert-only) never re-pulls the now-hidden rows. Probe which of the candidate
    // collections (known ∪ current) are still RLS-visible and treat inaccessible-
    // but-still-member collections as lost. The probe is fail-safe: on transport
    // failure OR a suspicious wholesale invisibility (a transient RLS/JWT hiccup
    // hiding everything), fall back to the membership-only diff so it can never
    // mass-drop on a blip.
    let candidate: Vec<String> = known
        .iter()
        .chain(current.iter())
        .cloned()
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    let delta = match fetch_accessible_collections(
        &http,
        &config.base_url,
        &config.anon_key,
        &config.schema,
        jwt,
        &candidate,
    )
    .await
    {
        Ok(accessible) if !is_suspicious_wholesale_loss(&candidate, &accessible) => {
            diff_membership_with_access(&known, &current, &accessible)
        }
        Ok(accessible) => {
            warn!(
                candidate = candidate.len(),
                accessible = accessible.len(),
                "membership reconcile: accessibility probe looks like a wholesale loss — suspect, using membership-only diff"
            );
            diff_membership(&known, &current)
        }
        Err(e) => {
            warn!(error = %e, "membership reconcile: accessibility probe failed — using membership-only diff");
            diff_membership(&known, &current)
        }
    };
    if delta.is_empty() {
        // Steady state: `known` already equals the accessible set.
        return;
    }
    info!(gained = ?delta.gained, lost = ?delta.lost, "membership reconcile: applying delta");

    // Build the next known set incrementally so only *successfully* reconciled
    // collections are folded in / out; a failure leaves the set unchanged for that
    // collection and is retried next reconnect.
    let mut new_known: std::collections::BTreeSet<String> = known.iter().cloned().collect();

    // Gained: one from-0 replay covers ALL gained collections at once. It re-pulls
    // the entire RLS-visible set — the `nodes` table has no collection column, and
    // node access is reachability-based (has_child traversal), so it can't be scoped
    // client-side by a flat membership list — but the stale-version gate makes
    // re-applying already-current rows a cheap no-op. Correct but O(visible rows) on
    // any reconnect with a gain; steady-state it fires once per real gain (the set is
    // folded into `known` on success). The row PROJECTION is now narrowed (NODE_SELECT
    // drops the unused `deleted_at`); scoping the row COUNT to just the gained
    // collections' reachable ids needs a cloud-side reachability RPC — tracked as a
    // follow-up. The gained collections are marked known only if every row applied.
    if !delta.gained.is_empty() {
        match replay_nodes_since(
            &http,
            &config.base_url,
            &config.anon_key,
            &config.schema,
            jwt,
            Some(0),
        )
        .await
        {
            Ok((applies, _)) => {
                let n = applies.len();
                let mut all_applied = true;
                let mut skipped_deletes = 0usize;
                let pending_edges = Arc::new(Mutex::new(Vec::new()));
                let order_cache: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
                // #188: coalesce the gained-collection catch-up into one render burst.
                let gained_batch = ns.begin_batch_emit();
                for change in applies {
                    // #202: the from-0 gained replay must NOT apply deletes. The
                    // tombstone branch of `apply_change` deletes the local node with
                    // no version / membership gate (a delete always wins), so a
                    // tombstone row surfaced by this RLS-wide re-pull can wipe a live
                    // local node that is independently reachable via ANOTHER
                    // collection. Deletes belong on the cursor/live path, which
                    // carries the proper gating and per-collection scoping; the
                    // gained replay is purely additive (we just gained access — pull
                    // what's present), so drop tombstone upserts and hard deletes.
                    if is_node_delete(&change) {
                        skipped_deletes += 1;
                        continue;
                    }
                    if apply_change(ns, &pending_edges, &order_cache, change)
                        .await
                        .is_err()
                    {
                        all_applied = false;
                    }
                }
                drop(gained_batch); // flush the coalesced burst (#188)
                if all_applied {
                    for g in &delta.gained {
                        new_known.insert(g.clone());
                    }
                    info!(
                        replayed = n,
                        skipped_deletes,
                        gained = delta.gained.len(),
                        "membership reconcile: caught up gained collections"
                    );
                } else {
                    warn!("membership reconcile: some gained-collection rows failed to apply — retrying next reconnect");
                }
            }
            Err(e) => {
                warn!(error = %e, "membership reconcile: gained-collection replay failed — retrying next reconnect")
            }
        }
    }

    // Lost: drop each lost collection's local subtree; only forget it once the drop
    // fully succeeded (a partial drop is retried next reconnect).
    for collection in &delta.lost {
        if drop_collection_subtree(ns, collection).await {
            new_known.remove(collection);
        } else {
            warn!(collection = %collection, "membership reconcile: lost-collection drop incomplete — retrying next reconnect");
        }
    }

    {
        let mut st = sync_state.lock().await;
        st.set_known_collections(new_known.into_iter().collect());
        if let Err(e) = st.save() {
            warn!(error = %e, "membership reconcile: known-collections save failed");
        }
    }
}

/// Decode the `sub` (subject = Supabase user uid) claim from a JWT without
/// verifying the signature — the token already passed GoTrue and drives RLS;
/// we only need the uid it asserts. Returns `None` if the token is malformed.
/// Decode a string claim from a JWT payload. Unverified — GoTrue already signed
/// the token; the daemon only reads non-authoritative fields (`sub`, `email`) for
/// identity display / binding, never for an authorization decision (RLS does that
/// server-side against the verified token).
fn jwt_claim(jwt: &str, key: &str) -> Option<String> {
    use base64::Engine as _;
    let payload_b64 = jwt.split('.').nth(1)?;
    // JWT payloads are base64url; GoTrue emits them unpadded, but tolerate both.
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload_b64)
        .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(payload_b64))
        .ok()?;
    let claims: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    claims.get(key).and_then(|v| v.as_str()).map(str::to_string)
}

/// The Supabase user id (`sub`) — the stable identity key for `auth_identities`.
fn jwt_subject(jwt: &str) -> Option<String> {
    jwt_claim(jwt, "sub")
}

/// The signed-in user's email (`email` claim), for the "signed in as <email>"
/// affordance (#199 S6). `None` if absent or empty.
fn jwt_email(jwt: &str) -> Option<String> {
    jwt_claim(jwt, "email").filter(|s| !s.is_empty())
}

/// The signed-in user's display name for a profile-provisioned PersonNode (#248).
/// GoTrue puts the OAuth-provider name under `user_metadata` (Google emits both
/// `full_name` and `name`); a top-level `name` is tolerated as a fallback. `None`
/// when no non-empty name claim is present (the person is then created email-only,
/// and `compute_display_name` falls back to the email).
fn jwt_name(jwt: &str) -> Option<String> {
    for key in ["full_name", "name"] {
        if let Some(v) = jwt_user_metadata_str(jwt, key).filter(|s| !s.is_empty()) {
            return Some(v);
        }
    }
    jwt_claim(jwt, "name").filter(|s| !s.is_empty())
}

/// Read a string field from the JWT's nested `user_metadata` object (where GoTrue
/// stashes OAuth-provider profile fields). Unverified, like [`jwt_claim`] — used
/// only for identity display, never authorization.
fn jwt_user_metadata_str(jwt: &str, key: &str) -> Option<String> {
    use base64::Engine as _;
    let payload_b64 = jwt.split('.').nth(1)?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload_b64)
        .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(payload_b64))
        .ok()?;
    let claims: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    claims
        .get("user_metadata")?
        .get(key)?
        .as_str()
        .map(str::to_string)
}

/// Create a fresh PersonNode from the OAuth/JWT profile for a brand-new user who has
/// **zero** local persons to bind (#248) — e.g. a device that never ran the core
/// install seed. Name/email come from the token claims; the node is seeded
/// `auth_status: "local"` so the very next line of the bind flow treats it exactly
/// like an install seed (push → `auth_identities` INSERT → flip to `"bound"`).
/// Returns the persisted node, or `None` if creation failed (caller retries next
/// reconnect). Only ever called when `local_person_to_bind` returned `None` (no local
/// person at all), so this never produces a duplicate for an existing user.
async fn create_person_from_profile(
    ns: &Arc<NodeService>,
    jwt: &str,
) -> Option<nodespace_core::Node> {
    let mut person_props = serde_json::Map::new();
    person_props.insert("auth_status".into(), serde_json::json!("local"));
    apply_profile_fields(&mut person_props, jwt);
    let node = nodespace_core::Node::new(
        "person".to_string(),
        String::new(),
        serde_json::json!({ "person": person_props }),
    );
    let id = match ns.create_node(node).await {
        Ok(id) => id,
        Err(e) => {
            warn!(error = %e, "identity bind: creating PersonNode from profile failed — will retry");
            return None;
        }
    };
    ns.get_node(&id).await.ok().flatten()
}

/// Stamp the OAuth/JWT profile (name + email) and `auth_status: "local"` onto an
/// EXISTING local person (#248) — the sole unbound person we adopt for a fresh OAuth
/// user, most commonly the empty-`{}` PersonNode core plants on install (which carries
/// no `auth_status`). Marking it `"local"` puts it in the exact shape the bind step
/// expects, so the very next line pushes it and flips it to `"bound"`. Adopting the
/// existing seed instead of minting a new node is what keeps "exactly one identity"
/// true. Returns the re-read node (fresh version), or the input unchanged if the
/// update failed (caller retries next reconnect).
async fn stamp_profile_onto_person(
    ns: &Arc<NodeService>,
    person: &nodespace_core::Node,
    jwt: &str,
) -> nodespace_core::Node {
    let mut props = person.properties.clone();
    let Some(person_ns) = props
        .as_object_mut()
        .map(|o| o.entry("person").or_insert_with(|| serde_json::json!({})))
        .and_then(|v| v.as_object_mut())
    else {
        warn!(person = %person.id, "identity bind: person properties not an object — cannot stamp profile, adopting as-is");
        return person.clone();
    };
    person_ns.insert("auth_status".into(), serde_json::json!("local"));
    apply_profile_fields(person_ns, jwt);
    let update = NodeUpdate {
        properties: Some(props),
        ..Default::default()
    };
    if let Err(e) = ns.update_node(&person.id, person.version, update).await {
        warn!(person = %person.id, error = %e, "identity bind: stamping profile onto local person failed — adopting as-is, will retry");
        return person.clone();
    }
    ns.get_node(&person.id)
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| person.clone())
}

/// Insert `name`/`email` from the JWT profile claims into a person property map,
/// omitting either field when the claim is absent.
fn apply_profile_fields(person_props: &mut serde_json::Map<String, serde_json::Value>, jwt: &str) {
    if let Some(name) = jwt_name(jwt) {
        person_props.insert("name".into(), serde_json::json!(name));
    }
    if let Some(email) = jwt_email(jwt) {
        person_props.insert("email".into(), serde_json::json!(email));
    }
}

/// The sole local PersonNode still awaiting bind — the one to adopt as this identity.
/// A person is "awaiting bind" unless it already carries `auth_status: "bound"`; that
/// deliberately includes both the empty-`{}` PersonNode core plants on install (no
/// `auth_status` at all — core keeps `auth_status` off the seed by contract) and a
/// prior `auth_status: "local"` seed. `None` only when there is NO local person at all
/// (every person is already bound, or the DB has none) — the genuinely-new-user case
/// that falls through to `create_person_from_profile`.
async fn local_person_to_bind(ns: &Arc<NodeService>) -> Option<nodespace_core::Node> {
    let people = ns.query_nodes_by_type("person", None).await.ok()?;
    people.into_iter().find(|n| {
        n.properties
            .get("person")
            .and_then(|p| p.get("auth_status"))
            .and_then(|v| v.as_str())
            != Some("bound")
    })
}

/// Identity bind (#125, ADR-037). On the first authenticated sync, bind the local
/// PersonNode to this Supabase identity: insert one `auth_identities` row
/// `(person_node_id, supabase_uid)`, then flip the node to `auth_status: "bound"`
/// and record the bound id in local sync state. The **local record** is the guard,
/// so once bound we never re-attempt. Best-effort: any failure leaves the node
/// `"local"` so the next reconnect retries.
async fn ensure_identity_bound(
    config: &ProConfig,
    jwt: &str,
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
) {
    let Some(uid) = jwt_subject(jwt) else {
        warn!("identity bind: JWT has no decodable `sub` claim — skipping");
        return;
    };

    // Re-evaluate identity when the signed-in uid changed (#248). A device that
    // resumed a *prior* user's persisted session carries that user's cached
    // `bound_person_id`; without this, the `is_some()` guard below would
    // short-circuit and a brand-new OAuth user would never get a PersonNode →
    // `accept_invite` fails "no bound identity". If the cached binding was for a
    // different uid, drop it so this user is (re-)bound / created below. An unknown
    // prior uid (older state that predates `bound_uid`) is treated as stale too, so
    // the current uid is authoritatively (re-)established.
    {
        let mut st = sync_state.lock().await;
        if st.bound_person_id().is_some() {
            let same_user = st.bound_uid() == Some(uid.as_str());
            if same_user {
                return; // already bound for THIS user on this device
            }
            info!(
                new_uid = %uid,
                "identity bind: signed-in uid differs from the cached binding — \
                 re-evaluating identity for the new user (#248)"
            );
            st.clear_bound_person_id();
            if let Err(e) = st.save() {
                warn!(error = %e, "identity bind: clearing stale binding failed — will retry");
                return;
            }
        }
    }

    let Ok(http) = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
    else {
        warn!("identity bind: HTTP client build failed — skipping this attempt");
        return;
    };
    let base = config.base_url.trim_end_matches('/');

    // Resolve the single PersonNode to bind to this uid — adopt an existing local
    // person whenever one exists, create only when there is none:
    //   * ADOPT the sole unbound local person and stamp the OAuth profile onto it.
    //     This is the common path for EVERY existing user: the empty-`{}` PersonNode
    //     core plants on install (no `auth_status` — core keeps it off the seed by
    //     contract), or a prior `auth_status: "local"` seed. Stamping name/email +
    //     `auth_status: "local"` puts it in bind shape; the next lines push it and
    //     flip it to `"bound"`.
    //   * CREATE from the OAuth/JWT profile ONLY when there is genuinely no local
    //     person at all (e.g. a device that never ran the core install seed), so
    //     `accept_invite` still has a bound identity (#248).
    // Adopting rather than creating when a seed exists is what guarantees exactly ONE
    // person per user after bind — never a duplicate "who-am-I" split (#199 1a).
    let person = match local_person_to_bind(ns).await {
        Some(seed) => stamp_profile_onto_person(ns, &seed, jwt).await,
        None => match create_person_from_profile(ns, jwt).await {
            Some(created) => {
                info!(person_node_id = %created.id, "identity bind: created PersonNode from OAuth profile for a new user (#248)");
                created
            }
            None => {
                warn!("identity bind: no local person and could not create one from profile — will retry");
                return;
            }
        },
    };

    // The `auth_identities.person_node_id` FK requires the PersonNode row to exist
    // in cloud.nodes first. The seed runs at NodeService construction — before the
    // live push consumer subscribes — so its create event is missed and the node is
    // never pushed; the bind would then 23503 on the FK. Push it here, idempotently,
    // before binding. A standalone person node (no restricted ancestor) passes
    // nodes_insert under open-default.
    let node_row = serde_json::json!({
        "id": person.id,
        "node_type": person.node_type,
        "content": person.content,
        "properties": person.properties,
        "version": person.version,
    });
    match http
        .post(format!("{base}/rest/v1/nodes"))
        .header("apikey", &config.anon_key)
        .header("Authorization", format!("Bearer {jwt}"))
        .header("Content-Profile", &config.schema)
        .header("Content-Type", "application/json")
        .header("Prefer", "return=minimal")
        .json(&node_row)
        .send()
        .await
    {
        Ok(r) if (200..300).contains(&r.status().as_u16()) => {}
        Ok(r) => {
            let s = r.status().as_u16();
            let b = r.text().await.unwrap_or_default();
            if !b.contains("23505") {
                // 23505 = already in cloud (fine). Anything else (RLS, etc.) → retry.
                warn!(
                    status = s,
                    body = b,
                    "identity bind: PersonNode push (pre-bind) rejected — will retry"
                );
                return;
            }
        }
        Err(e) => {
            warn!(error = %e, "identity bind: PersonNode push failed — will retry");
            return;
        }
    }

    let url = format!("{base}/rest/v1/auth_identities");
    let resp = http
        .post(&url)
        .header("apikey", &config.anon_key)
        .header("Authorization", format!("Bearer {jwt}"))
        .header("Content-Profile", &config.schema)
        .header("Content-Type", "application/json")
        .header("Prefer", "return=minimal")
        .json(&serde_json::json!({
            "person_node_id": person.id,
            "supabase_uid": uid,
        }))
        .send()
        .await;
    let (status, body) = match resp {
        Ok(r) => (r.status().as_u16(), r.text().await.unwrap_or_default()),
        Err(e) => {
            warn!(error = %e, "identity bind: auth_identities INSERT failed — will retry");
            return;
        }
    };
    let dup = body.contains("23505");
    if (200..300).contains(&status) || (dup && body.contains("person_node_id")) {
        // Success, or a person_node_id unique-violation = this person already bound
        // (idempotent — e.g. a prior reconnect inserted it before persisting state).
        mark_person_bound(ns, &person, sync_state, &uid).await;
        info!(person_node_id = %person.id, "identity bound to Supabase uid (#125)");
    } else if dup && body.contains("supabase_uid") {
        // This Supabase account is already bound to a DIFFERENT person_node_id — a
        // cross-device seed conflict (each install seeds its own random local
        // PersonNode, and tenants pre-seed `person-<name>`). Reconcile (#199 1a):
        // adopt the cloud-bound person as THIS device's identity and retire the
        // local random seed, so exactly one person claims the uid and "who-am-I"
        // is correct — rather than leaving two persons and erroring out.
        // Best-effort: any failure leaves the seed `"local"` so the next reconnect
        // retries.
        let Some(bound_id) = fetch_bound_person_id(&http, config, jwt).await else {
            warn!(
                "identity bind: account bound to another PersonNode, but its id was \
                 not readable — will retry"
            );
            return;
        };
        if bound_id == person.id {
            // The bound person already IS our seed (a prior reconnect inserted the
            // row, then we failed to read it back above) — mark bound idempotently.
            mark_person_bound(ns, &person, sync_state, &uid).await;
            info!(person_node_id = %person.id, "identity bind: already bound to this person (idempotent)");
            return;
        }
        let Some(cloud_person) = fetch_cloud_node(&http, config, jwt, &bound_id).await else {
            warn!(bound_id = %bound_id, "identity bind: cloud-bound PersonNode not yet readable — will retry");
            return;
        };
        match adopt_cloud_person(ns, sync_state, &cloud_person, &person, &uid).await {
            Ok(()) => info!(
                adopted = %bound_id,
                retired_seed = %person.id,
                "identity bind: adopted the cloud-bound PersonNode as this device's identity (#199 1a)"
            ),
            Err(e) => warn!(error = %e, "identity bind: adopting cloud person failed — will retry"),
        }
    } else {
        warn!(
            status,
            body, "identity bind: auth_identities INSERT rejected — will retry"
        );
    }
}

/// Mark the seeded PersonNode bound: flip `auth_status` → `"bound"` (a non-sensitive
/// marker) and record the bound id in **local** sync state. The private
/// `supabase_uid` is deliberately NOT written to the node's replicated properties —
/// a person node in an open collection is readable by any tenant user (cloud#23), so
/// the authoritative mapping stays server-side in `auth_identities`.
async fn mark_person_bound(
    ns: &Arc<NodeService>,
    person: &nodespace_core::Node,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    uid: &str,
) {
    let mut props = person.properties.clone();
    if let Some(person_ns) = props
        .as_object_mut()
        .map(|o| o.entry("person").or_insert_with(|| serde_json::json!({})))
        .and_then(|v| v.as_object_mut())
    {
        person_ns.insert("auth_status".into(), serde_json::json!("bound"));
    }
    let update = NodeUpdate {
        properties: Some(props),
        ..Default::default()
    };
    if let Err(e) = ns.update_node(&person.id, person.version, update).await {
        warn!(error = %e, "identity bind: marking person bound failed — will retry");
        return;
    }
    let mut st = sync_state.lock().await;
    st.set_bound_person_id(&person.id, uid);
    if let Err(e) = st.save() {
        warn!(error = %e, "identity bind: persisting bound_person_id failed");
    }
}

/// Read the PersonNode id this Supabase account is already bound to —
/// `auth_identities[uid].person_node_id`. RLS (`auth_identities_self`) returns
/// only the caller's own row, so a bare select yields the one bound id. `None`
/// on any transport/decode failure or an empty result, so the caller retries on
/// the next reconnect rather than acting on a half-read.
async fn fetch_bound_person_id(
    http: &reqwest::Client,
    config: &ProConfig,
    jwt: &str,
) -> Option<String> {
    let base = config.base_url.trim_end_matches('/');
    let url = format!("{base}/rest/v1/auth_identities?select=person_node_id&limit=1");
    let resp = http
        .get(&url)
        .header("apikey", &config.anon_key)
        .header("Authorization", format!("Bearer {jwt}"))
        .header("Accept-Profile", &config.schema)
        .send()
        .await
        .ok()?;
    if !resp.status().is_success() {
        let s = resp.status().as_u16();
        let b = resp.text().await.unwrap_or_default();
        warn!(
            status = s,
            body = b,
            "identity bind: reading auth_identities failed"
        );
        return None;
    }
    let body = resp.text().await.ok()?;
    #[derive(serde::Deserialize)]
    struct Row {
        person_node_id: String,
    }
    let rows: Vec<Row> = serde_json::from_str(&body).ok()?;
    rows.into_iter().next().map(|r| r.person_node_id)
}

/// Fetch a single cloud `nodes` row by id, shaped for the local apply path. Used
/// to pull the cloud-bound PersonNode during identity adoption; `can_see_person`'s
/// self-branch grants the read once `auth_identities[uid]` points at it. `None` if
/// the row is absent / not visible / the fetch failed (→ caller retries).
async fn fetch_cloud_node(
    http: &reqwest::Client,
    config: &ProConfig,
    jwt: &str,
    id: &str,
) -> Option<nodespace_core::Node> {
    let base = config.base_url.trim_end_matches('/');
    let url = format!("{base}/rest/v1/nodes?id=eq.{id}&limit=1");
    let resp = http
        .get(&url)
        .header("apikey", &config.anon_key)
        .header("Authorization", format!("Bearer {jwt}"))
        .header("Accept-Profile", &config.schema)
        .send()
        .await
        .ok()?;
    if !resp.status().is_success() {
        let s = resp.status().as_u16();
        let b = resp.text().await.unwrap_or_default();
        warn!(
            status = s,
            body = b,
            "identity bind: fetching cloud person failed"
        );
        return None;
    }
    let body = resp.text().await.ok()?;
    let rows: Vec<nodespace_sync::pull::supabase::SupabaseNode> =
        serde_json::from_str(&body).ok()?;
    rows.into_iter().next().map(|n| n.to_core_node())
}

/// Adopt the cloud-bound PersonNode as this device's local identity (#199 1a).
/// Cross-device, each install seeds its OWN random PersonNode, so a user whose
/// Supabase account is already bound to a cloud person would otherwise leave two
/// persons claiming one uid. Resolve it by making the cloud-bound person THE local
/// identity and retiring the random local seed:
///   1. upsert the cloud person into the local DB (it may already be present via
///      open-collection sync — apply handles create-or-update);
///   2. flip it to `auth_status: "bound"` and record it as `bound_person_id`;
///   3. delete the local random seed (warn, don't fail, if it carried content — a
///      fresh install's seed is empty).
///
/// Idempotent: a second reconnect no-ops at the `bound_person_id` guard.
async fn adopt_cloud_person(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    cloud_person: &nodespace_core::Node,
    local_seed: &nodespace_core::Node,
    uid: &str,
) -> Result<(), NodeServiceError> {
    // 1. Land the adopted person locally (create, or update if already pulled).
    apply_node_upsert(ns, &cloud_person.id, cloud_person, cloud_person.version).await?;
    // 2. Mark it bound + persist it as this device's identity. Re-read to use the
    //    just-written version (apply_node_upsert may have created/updated it).
    let adopted = ns
        .get_node(&cloud_person.id)
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| cloud_person.clone());
    mark_person_bound(ns, &adopted, sync_state, uid).await;
    // 3. Retire the local random seed — exactly one identity must remain.
    if !local_seed.content.is_empty() {
        warn!(
            seed = %local_seed.id,
            "identity adopt: discarding non-empty local seed person while adopting cloud identity"
        );
    }
    if let Err(e) = ns.delete_node(&local_seed.id, local_seed.version).await {
        warn!(seed = %local_seed.id, error = %e, "identity adopt: deleting local seed person failed (left as orphan)");
    }
    Ok(())
}

/// Delete a collection's local content: its `has_child` descendants (leaves first)
/// then the collection node itself. A no-op for any id not present locally, so a
/// collection that was never synced is harmless to "drop".
///
/// Uses the local `has_child` tree as the collection's footprint. `member_of`
/// members (now replicated locally for browsing, #233) are intentionally NOT
/// dropped here: membership is many-to-many, so a member may also belong to a
/// still-accessible collection — that drop is deferred to the membership-epic lost
/// path (#143). Caveat (has_child): a node reachable from two collections' trees
/// would be removed with the first lost one; `has_child` is effectively a
/// single-parent hierarchy, so that overlap is not expected in practice.
///
/// Returns `true` when the drop fully succeeded (including the vacuous "nothing
/// local to drop" case), `false` if any delete errored — the caller keeps a
/// partially-dropped collection in the known set so it is retried next reconnect.
async fn drop_collection_subtree(ns: &Arc<NodeService>, collection_id: &str) -> bool {
    // Gather the subtree (parents before children) via iterative DFS, guarding
    // against cycles, then delete in reverse so children go before their parents.
    let mut stack = vec![collection_id.to_string()];
    let mut order: Vec<String> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    while let Some(id) = stack.pop() {
        if !seen.insert(id.clone()) {
            continue;
        }
        if let Ok(children) = ns.get_children(&id).await {
            for c in children {
                stack.push(c.id.clone());
            }
        }
        order.push(id);
    }

    let mut dropped = 0usize;
    let mut all_ok = true;
    for id in order.iter().rev() {
        if let Some(existing) = ns.get_node(id).await.ok().flatten() {
            match ns.delete_node(id, existing.version).await {
                Ok(_) => dropped += 1,
                Err(e) => {
                    all_ok = false;
                    warn!(node_id = %id, error = %e, "membership reconcile: drop failed");
                }
            }
        }
    }
    if dropped > 0 {
        info!(collection = %collection_id, dropped, "membership reconcile: dropped lost-collection subtree");
    }
    all_ok
}

/// Pull-apply: write a decoded [`RemoteApply`] to the local DB via a
/// `sync-service`-tagged NodeService so the resulting domain event is L1-skipped
/// on push. Also advances the in-memory `sync_seq` cursor on each applied node
/// upsert (persisted on the next reconnect — see [`run_reconnect_replay`]).
struct DaemonApply {
    ns: Arc<NodeService>,
    sync_state: Arc<Mutex<SyncStateManager>>,
    /// has_child edges whose endpoint node hadn't landed yet when the edge
    /// arrived. The `nodes` and `relationships` realtime streams are independent,
    /// so an edge can beat its node — `create_parent_edge` then fails and (before
    /// this) the edge was dropped on the floor, leaving the child ORPHANED and
    /// invisible under its parent (e.g. a date-page line typed in the other window
    /// that never appears here). Buffered as `(child, parent)` and retried when
    /// the missing node lands. Replaces the never-implemented T10 sweep.
    pending_edges: Arc<Mutex<Vec<(String, String)>>>,
    /// Authoritative cloud sibling order for has_child edges (epic #162 / S2).
    order_cache: OrderCache,
}

impl ApplySupabase for DaemonApply {
    fn apply(
        &self,
        change: RemoteApply,
    ) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send + '_>> {
        let ns = self.ns.clone();
        let sync_state = self.sync_state.clone();
        let pending_edges = self.pending_edges.clone();
        let order_cache = self.order_cache.clone();
        Box::pin(async move {
            // Steady-state apply: log-and-continue on failure rather than tearing
            // down the long-running subscription.
            let seq = change.sync_seq();
            let applied = apply_change(&ns, &pending_edges, &order_cache, change)
                .await
                .is_ok();
            // Advance the cursor only on a SUCCESSFUL apply, so a failed live
            // change isn't skipped — the next reconnect replays from a cursor that
            // never passed it. In-memory only (monotonic via set_sync_cursor);
            // persisting per change would thrash the state file under bursts — the
            // reconnect path flushes it.
            if applied {
                if let Some(s) = seq {
                    sync_state.lock().await.set_sync_cursor(s);
                }
            }
            Ok(())
        })
    }
}

/// Does this change carry a node deletion (a soft-delete tombstone upsert or a
/// hard `nodes` DELETE)? Used by the from-0 *gained* replay (#202) to skip
/// deletes: that path is additive and RLS-wide, and `apply_change`'s delete
/// branch is ungated (delete always wins), so applying a delete there can wipe a
/// live local node still reachable via another collection. Deletes belong on the
/// cursor/live path, which gates and scopes them.
fn is_node_delete(change: &RemoteApply) -> bool {
    matches!(change, RemoteApply::NodeUpsert { node } if node.is_deleted)
        || matches!(change, RemoteApply::NodeDelete { .. })
}

/// Apply one decoded change. Returns `Err(())` only when a **node** upsert/delete
/// fails — so the reconnect replay can stop advancing the cursor past an
/// unapplied row (a failed row is retried next reconnect, not skipped forever).
/// Relationship-apply failures are logged but return `Ok` (they carry no
/// `sync_seq`, and an edge can legitimately race ahead of its node rows).
/// Apply one remote change. `Ok(true)` = durably applied; `Ok(false)` = deferred
/// (a `has_child` edge whose endpoint hasn't landed, buffered for retry — NOT yet
/// in the DB, so a cursor must not advance past it); `Err(())` = hard failure.
async fn apply_change(
    ns: &Arc<NodeService>,
    pending_edges: &Arc<Mutex<Vec<(String, String)>>>,
    order_cache: &OrderCache,
    change: RemoteApply,
) -> Result<bool, ()> {
    match change {
        RemoteApply::NodeUpsert { node } => {
            // Tombstone (ADR-042 / #193): a soft-deleted cloud row arrives here as
            // an upsert (Realtime UPDATE, or a `sync_seq > cursor` catch-up row).
            // A delete WINS over any concurrent local edit, so remove the local
            // node unconditionally — no version / modified_at gate. This is the
            // only path that delivers a delete to a peer that was offline or had a
            // concurrent edit (the upsert-only catch-up never carried a hard
            // DELETE). The superseded local edit is preserved to the local-only
            // Recovered-Items log first, so the text is recoverable (the node is
            // not).
            if node.is_deleted {
                if let Some(existing) = ns.get_node(&node.id).await.ok().flatten() {
                    if !existing.content.is_empty() {
                        record_recovered_item(
                            &node.id,
                            &existing.content,
                            existing.modified_at,
                            "(node deleted)",
                            node.modified_at,
                        );
                    }
                    if let Err(e) = ns.delete_node(&node.id, existing.version).await {
                        error!(node_id = %node.id, error = %e, "apply: tombstone delete failed");
                        return Err(());
                    }
                }
                return Ok(true);
            }
            let core = node.to_core_node();
            if let Err(e) = apply_node_upsert(ns, &core.id, &core, core.version).await {
                error!(node_id = %core.id, error = %e, "apply: node upsert failed");
                return Err(());
            }
            // Re-derive this node's outgoing mentions from its content (epic #162 /
            // S5). Mentions are a pure function of content (`nodespace://<id>`) and
            // are never replicated as edges — the receiver reproduces them locally,
            // the same derivation the editor does, so backlinks stay consistent.
            reconcile_mentions(ns, &core.id, &core.content).await;
            // The node just landed — retry any has_child edges that arrived ahead
            // of it (referencing it as child OR parent) and were buffered, so an
            // orphaned child finally attaches under its parent in this window.
            drain_pending_edges(ns, pending_edges, order_cache, &core.id).await;
        }
        RemoteApply::NodeDelete { id } => {
            if let Some(existing) = ns.get_node(&id).await.ok().flatten() {
                if let Err(e) = ns.delete_node(&id, existing.version).await {
                    error!(node_id = %id, error = %e, "apply: node delete failed");
                    return Err(());
                }
            }
        }
        RemoteApply::RelUpsert { rel } if rel.relationship_type == "has_child" => {
            // TEXT id columns: in_node/out_node ARE the local ids (date-page parent
            // `2026-06-08` etc.) — no symbolic restore needed (ADR-037 / #119).
            let parent = rel.in_node.clone();
            let child = rel.out_node.clone();
            // Remember the deterministic edge id → endpoints so a later PK-only
            // realtime DELETE for this edge can be resolved (S4 / #105).
            order_cache
                .lock()
                .await
                .endpoints
                .insert(rel.id.clone(), (parent.clone(), child.clone()));
            // The sender's authoritative sibling order (epic #162 / S2). Absent on
            // legacy edges → apply_has_child falls back to append-at-end.
            let order = rel.properties.get("order").and_then(|v| v.as_f64());
            if let Err(e) = apply_has_child(ns, order_cache, &parent, &child, order).await {
                // Node and relationship realtime streams are independent — the edge
                // can beat its node rows. Buffer it and retry when the missing node
                // lands (drain_pending_edges), instead of dropping it and leaving
                // the child orphaned / invisible under its parent forever.
                debug!(parent = %parent, child = %child, error = %e, "apply: create_parent_edge failed (node not landed yet) — buffering edge for retry");
                let mut buf = pending_edges.lock().await;
                if buf.len() >= MAX_PENDING_EDGES {
                    // Drop the oldest rather than grow without bound — its node has
                    // almost certainly never coming (inaccessible/deleted).
                    let dropped = buf.remove(0);
                    warn!(cap = MAX_PENDING_EDGES, dropped_child = %dropped.0, "apply: pending-edge buffer full — dropped oldest orphan");
                }
                buf.push((child, parent));
                return Ok(false); // deferred — buffered, not durably applied
            }
        }
        // A remote has_child edge DELETE (a node moved/unparented on another
        // device) → remove the local edge so the child detaches here too (#105).
        // Best-effort: a missing local edge (already gone, or never landed) is a
        // no-op. Endpoints are raw TEXT ids (#119), matching the local ids.
        RemoteApply::RelDelete { rel } if rel.relationship_type == "has_child" => {
            detach_has_child(ns, &rel.in_node, &rel.out_node).await;
        }
        // PK-only realtime DELETE (the common case — see EdgeCache::endpoints):
        // resolve the deterministic edge id to its endpoints and detach. An id not
        // in the cache (never applied this session, or not a has_child edge) is a
        // no-op; the relationship sweep reconciles it on the next reconnect.
        RemoteApply::RelDeleteById { id } => {
            let endpoints = order_cache.lock().await.endpoints.get(&id).cloned();
            match endpoints {
                Some((parent, child)) => detach_has_child(ns, &parent, &child).await,
                None => {
                    debug!(edge_id = %id, "apply: has_child edge delete (by id) — endpoints not cached, skipping")
                }
            }
        }
        // member_of (collection membership). The desktop app resolves a
        // collection's contents from its members' `member_of` edges, so a
        // recipient that only got node CONTENT (NodeUpsert never carries the edge)
        // renders every collection empty — clicking a synced collection shows
        // nothing (#233). Reproduce the edge locally so membership is browsable.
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
            if let Err(e) = ns
                .create_relationship(&member, "member_of", &collection, serde_json::json!({}))
                .await
            {
                // The node replay runs to completion before this sweep, so on a
                // full catch-up both endpoints are already present. A failure here
                // means a live member_of edge beat its node (or its collection):
                // hold the cursor (Ok(false)) so the next reconnect re-pulls it
                // once the node has landed, exactly as has_child buffering does.
                debug!(member = %member, collection = %collection, error = %e, "apply: member_of edge create failed (endpoint not landed yet) — deferring");
                return Ok(false);
            }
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
        }
        // mentions/custom edges aren't routed through the sync apply path.
        RemoteApply::RelUpsert { .. } | RemoteApply::RelDelete { .. } => {}
    }
    Ok(true)
}

/// Re-derive `src`'s outgoing mentions from its (just-applied) content so backlinks
/// propagate across devices WITHOUT replicating mention edges (epic #162 / S5).
/// Mentions are a pure function of content; this mirrors the editor's local
/// `sync_mentions`. Best-effort: `create_mention` validates both endpoints exist,
/// so a mention to a not-yet-synced target is skipped and reconciled on `src`'s
/// next content sync. Mentions are never pushed (pushable_edge_row skips them) and
/// the pull applies via a sync-tagged NodeService, so this creates no echo.
async fn reconcile_mentions(ns: &Arc<NodeService>, src: &str, content: &str) {
    let desired: std::collections::HashSet<String> =
        extract_mentions(content).into_iter().collect();
    let existing: std::collections::HashSet<String> = match ns.get_mentions(src).await {
        Ok(m) => m.into_iter().collect(),
        Err(_) => return,
    };
    if desired == existing {
        return; // fast path — the overwhelmingly common no-change case
    }
    for target in desired.difference(&existing) {
        if target == src {
            continue; // create_mention rejects self-references
        }
        // Err = target absent (FK) or a self/root guard — best-effort skip.
        let _ = ns.create_mention(src, target).await;
    }
    for target in existing.difference(&desired) {
        let _ = ns.delete_mention(src, target).await;
    }
}

/// Remove the local has_child edge `parent → child` (a remote unparent / move-to-
/// root). Best-effort: an absent local edge (already gone, or never landed) is a
/// no-op. Endpoints are raw TEXT ids (#119), matching the local ids.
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
    /// unknown cloud order). For a NEW edge → append at the end (the #77-safe
    /// fallback — never guess Beginning); for an EXISTING edge → leave it put.
    Uncertain,
}

/// Attach `child` under `parent` via a has_child edge, positioned by the sender's
/// authoritative cloud `order` so the receiver reproduces the sibling order (epic
/// #162 / S2) — create, insert-in-middle, and reorder all arrive as a has_child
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
) -> Result<(), NodeServiceError> {
    let key = (parent.to_string(), child.to_string());
    // Effective order = the incoming one (remembered for later reorders / buffered
    // retries) or a previously-remembered one (a buffered edge re-applied by
    // drain_pending_edges passes order=None but its order is already cached).
    let effective_order = {
        let mut cache = order_cache.lock().await;
        if let Some(o) = order {
            cache.order.insert(key.clone(), o);
        }
        cache.order.get(&key).copied()
    };

    let children = ns.get_children(parent).await.unwrap_or_default();
    let already_child = children.iter().any(|c| c.id == child);

    // Decide the target placement from the cloud order + the cloud orders we know
    // for the *other* local children.
    let placement = match effective_order {
        Some(o) => {
            let cache = order_cache.lock().await;
            let siblings: Vec<_> = children.iter().filter(|c| c.id != child).collect();
            let cached: Vec<(String, f64)> = siblings
                .iter()
                .filter_map(|c| {
                    cache
                        .order
                        .get(&(parent.to_string(), c.id.clone()))
                        .map(|co| (c.id.clone(), *co))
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
    }

    // Resolve to an InsertPosition. Uncertain → append after the last sibling (the
    // #77-safe "never Beginning with no hint" fallback) for a new edge; an existing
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

/// A node just landed — retry any buffered has_child edges that reference it (as
/// child OR parent). An edge still not applicable (its *other* endpoint also
/// hasn't landed) is re-buffered until that node arrives too.
async fn drain_pending_edges(
    ns: &Arc<NodeService>,
    pending_edges: &Arc<Mutex<Vec<(String, String)>>>,
    order_cache: &OrderCache,
    node_id: &str,
) {
    let ready: Vec<(String, String)> = {
        let mut buf = pending_edges.lock().await;
        if buf.is_empty() {
            return;
        }
        let mut ready = Vec::new();
        let mut rest = Vec::new();
        for (child, parent) in buf.drain(..) {
            if child == node_id || parent == node_id {
                ready.push((child, parent));
            } else {
                rest.push((child, parent));
            }
        }
        *buf = rest;
        ready
    };
    for (child, parent) in ready {
        // order=None → apply_has_child reuses the order it cached when the edge was
        // first attempted (before it buffered), so a re-applied edge keeps its slot.
        if let Err(e) = apply_has_child(ns, order_cache, &parent, &child, None).await {
            debug!(parent = %parent, child = %child, error = %e, "apply: buffered edge still not applicable — re-buffering");
            pending_edges.lock().await.push((child, parent));
        } else {
            debug!(parent = %parent, child = %child, "apply: attached buffered has_child edge after node landed");
        }
    }
}

/// Decide whether an incoming cloud upsert should be SKIPPED rather than written
/// locally. Pure so the LWW tie-break is unit-testable (#189):
///
/// - local **strictly ahead** in version ⇒ skip (stale re-delivery).
/// - version **tie** ⇒ Last-Writer-Wins by `modified_at`: skip when local is at
///   least as recent (our own echo when the times are equal, or a concurrent local
///   edit that should win on the push side when local is newer); apply only when
///   the cloud row is **strictly newer**. The old `local.version >= cloud` gate
///   skipped *every* tie, stranding the offline-reconnect loser (B's unpushed edit
///   and A's cloud edit are the same version) on its losing content forever.
/// - local **behind** ⇒ apply (normal catch-up).
fn skip_cloud_upsert(
    local_version: i64,
    local_modified_at: DateTime<Utc>,
    cloud_version: i64,
    cloud_modified_at: DateTime<Utc>,
) -> bool {
    if local_version > cloud_version {
        return true;
    }
    if local_version == cloud_version {
        return local_modified_at >= cloud_modified_at;
    }
    false
}

/// Apply a node Upsert with a single retry on the narrow race between `get_node`
/// and the subsequent write, plus a stale-echo / virtual-date guard. Operates
/// purely on the local NodeService (backend-agnostic), so it is reused verbatim
/// from the SurrealDB path.
async fn apply_node_upsert(
    ns: &Arc<NodeService>,
    id: &str,
    core: &nodespace_core::Node,
    cloud_version: i64,
) -> Result<(), NodeServiceError> {
    // Apply ALL cloud-replicated fields, not just content — a remote edit that
    // changed only `properties` (or `node_type`) would otherwise be dropped while
    // the version still bumped, silently losing the change. `lifecycle_status` is
    // replicated so trash/archive crosses devices (epic #162 / S7). `title` stays
    // local-only (derived) — the tenant schema doesn't carry it.
    let update = || NodeUpdate {
        content: Some(core.content.clone()),
        properties: Some(core.properties.clone()),
        node_type: Some(core.node_type.clone()),
        lifecycle_status: Some(core.lifecycle_status.clone()),
        ..Default::default()
    };
    match ns.get_node(id).await.ok().flatten() {
        Some(existing) => {
            // NodeService synthesises a *virtual* date node for YYYY-MM-DD ids
            // not yet persisted (content == id, version 1). Treat that as "row
            // absent" for the stale-echo gate or the date page would never get
            // written and any has_child onto it would fail.
            let is_virtual_date = existing.node_type == "date" && existing.content == existing.id;

            // Stale / echo / LWW gate (#189): skip a re-delivery (local strictly
            // ahead) or our own echo (version tie + same `modified_at`). On a
            // version TIE with a strictly-newer cloud `modified_at`, APPLY — this is
            // the offline-reconnect convergence fix: when B's unpushed edit and A's
            // cloud edit land at the same version, the old `>=` gate skipped forever
            // and B stayed stranded on its losing content. A locally-NEWER edit on a
            // tie is still skipped here so the push-side LWW can defend/rebase it.
            if !is_virtual_date
                && skip_cloud_upsert(
                    existing.version,
                    existing.modified_at,
                    cloud_version,
                    core.modified_at,
                )
            {
                debug!(node_id = %id, local_v = existing.version, cloud_v = cloud_version, "apply: skip (stale / echo / local-newer on version tie)");
                return Ok(());
            }
            // We're applying. On a version TIE with differing content, a genuine
            // local edit is being superseded by the LWW winner — snapshot it to the
            // local-only recovery log before it's overwritten (core#1303), so the
            // loser's content is preserved rather than silently dropped.
            if existing.version == cloud_version && existing.content != core.content {
                record_recovered_item(
                    id,
                    &existing.content,
                    existing.modified_at,
                    &core.content,
                    core.modified_at,
                );
            }
            match ns.update_node(id, existing.version, update()).await {
                Ok(_) => Ok(()),
                Err(e) if is_node_not_found_error(&e) => {
                    ns.create_node(core.clone()).await.map(|_| ())
                }
                Err(e) => Err(e),
            }
        }
        None => match ns.create_node(core.clone()).await {
            Ok(_) => Ok(()),
            Err(e) if is_already_exists_error(&e) => {
                let Some(existing) = ns.get_node(id).await.ok().flatten() else {
                    return Err(e);
                };
                ns.update_node(id, existing.version, update())
                    .await
                    .map(|_| ())
            }
            Err(e) => Err(e),
        },
    }
}

/// True when `e` is SurrealDB's duplicate-id "already exists" failure (wrapped
/// textually as `QueryFailed`). Requires both distinctive fragments so unrelated
/// `QueryFailed`s don't trigger the retry.
fn is_already_exists_error(e: &NodeServiceError) -> bool {
    let NodeServiceError::QueryFailed(msg) = e else {
        return false;
    };
    msg.contains("Database record") && msg.contains("already exists")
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

fn sync_status_to_pb(s: &SyncStatus) -> SyncStatusEvent {
    let (state, detail) = match s {
        SyncStatus::Disconnected => (PbState::Disconnected, String::new()),
        SyncStatus::Connecting => (PbState::Connecting, String::new()),
        SyncStatus::Connected => (PbState::Connected, String::new()),
        SyncStatus::Degraded { reason } => (PbState::Error, reason.clone()),
        SyncStatus::AuthRequired => (
            PbState::AuthRequired,
            "orchestrator reports AuthRequired".into(),
        ),
    };
    SyncStatusEvent {
        state: state as i32,
        detail,
        ..Default::default()
    }
}

/// Boot-time auto-signin path (dev/test). Signs in via the Supabase Auth password
/// grant and starts the orchestrator without a browser. Used by the two-daemon
/// smoke that can't open a browser.
pub struct AutoSignin {
    pub config: ProConfig,
    pub node_service: Arc<NodeService>,
    pub status_tx: watch::Sender<SyncStatusEvent>,
    pub cancel: CancellationToken,
    pub handles: OrchestratorHandles,
}

impl AutoSignin {
    pub async fn run(self) -> anyhow::Result<()> {
        let _ = self.status_tx.send(SyncStatusEvent {
            state: PbState::Authenticating as i32,
            detail: "auto-signin: supabase password grant".into(),
            ..Default::default()
        });

        // Two ways to obtain the JWT: a pre-injected access token (headless
        // harness / demo — no password needed) or the password grant.
        let (access_token, refresh_token, expires_in) = if !self.config.access_token.is_empty() {
            (self.config.access_token.clone(), None, 3600)
        } else {
            let session = sign_in_password(
                &self.config.base_url,
                &self.config.anon_key,
                &self.config.email,
                &self.config.password,
            )
            .await
            .context("auto-signin: supabase password grant")?;
            let exp = session.expires_in.unwrap_or(3600);
            (session.access_token, session.refresh_token, exp)
        };

        // No Worker refresh path here; pin a generous expiry so proactive refresh
        // no-ops. If the session actually expires, the next svc.run() fails and the
        // loop falls into its backoff path.
        let expires_in = expires_in.max(60);
        self.handles
            .token_store
            .set(TokenEntry {
                access_token,
                refresh_token,
                expires_at: Utc::now() + ChronoDuration::seconds(expires_in),
            })
            .await;
        let _ = self.handles.auth_state_tx.send(AuthState::Authenticated);

        spawn_orchestrator(
            self.handles,
            self.node_service,
            self.config,
            self.status_tx,
            self.cancel,
        );
        Ok(())
    }
}

#[tonic::async_trait]
impl CloudSyncServiceGrpc for CloudSyncSvc {
    async fn initiate_o_auth(
        &self,
        req: Request<InitiateOAuthRequest>,
    ) -> Result<Response<InitiateOAuthResponse>, Status> {
        let req = req.into_inner();
        let worker_url = req.worker_url.clone();
        let user_hint = req.user_hint.clone();
        let provider = req.provider.clone();
        let attempt_id = uuid::Uuid::new_v4().to_string();
        info!(attempt = %attempt_id, worker = %worker_url, provider = %provider, "InitiateOAuth: starting");

        let status_tx = self.status_tx.clone();
        let node_service = self.node_service.clone();
        let config = self.config.clone();
        let cancel = self.cancel.clone();
        let handles = self.handles();

        tokio::spawn(async move {
            let detail = if provider.is_empty() {
                format!("opening browser to {worker_url}")
            } else {
                format!("opening browser to sign in with {provider}")
            };
            let _ = status_tx.send(SyncStatusEvent {
                state: PbState::Authenticating as i32,
                detail,
                ..Default::default()
            });

            let pkce = Pkce {
                worker_url: worker_url.clone(),
                user_hint,
                timeout: Duration::from_secs(300),
                provider,
                supabase_url: config.base_url.clone(),
                anon_key: config.anon_key.clone(),
            };
            let outcome = match pkce.run().await {
                Ok(o) => o,
                Err(e) => {
                    error!(error = %e, "PKCE failed");
                    let _ = status_tx.send(SyncStatusEvent {
                        state: PbState::Error as i32,
                        detail: format!("PKCE failed: {e}"),
                        ..Default::default()
                    });
                    return;
                }
            };

            let expires_in_secs = outcome.expires_in.unwrap_or(3600).max(60);
            handles
                .token_store
                .set(TokenEntry {
                    access_token: outcome.jwt,
                    refresh_token: outcome.refresh_token,
                    expires_at: Utc::now() + ChronoDuration::seconds(expires_in_secs),
                })
                .await;
            *handles.last_worker_url.lock().await = Some(worker_url.clone());
            // #154: persist so a daemon restart resumes without re-signing-in.
            persist_session(&config.user_id, &handles).await;
            let _ = handles.auth_state_tx.send(AuthState::Authenticated);

            let _ = status_tx.send(SyncStatusEvent {
                state: PbState::Connecting as i32,
                detail: "orchestrator: connecting to Supabase".into(),
                ..Default::default()
            });
            spawn_orchestrator(handles, node_service, config, status_tx, cancel);
        });

        Ok(Response::new(InitiateOAuthResponse { attempt_id }))
    }

    type InitiateMigrationStream = std::pin::Pin<
        Box<
            dyn tokio_stream::Stream<Item = Result<MigrationProgressEvent, Status>>
                + Send
                + 'static,
        >,
    >;

    async fn initiate_migration(
        &self,
        req: Request<MigrationRequest>,
    ) -> Result<Response<Self::InitiateMigrationStream>, Status> {
        let collection = req.into_inner().collection;
        if collection.is_empty() {
            return Err(Status::invalid_argument(
                "MigrationRequest.collection must be non-empty",
            ));
        }
        info!(collection = %collection, "InitiateMigration: starting bulk push");

        // The migration pushes as the signed-in user (RLS gates every write).
        let Some(token) = self.token_store.current().await else {
            return Err(Status::failed_precondition(
                "not signed in — cannot migrate",
            ));
        };
        let jwt = token.access_token;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(
                self.config.base_url.clone(),
                self.config.anon_key.clone(),
                self.config.schema.clone(),
            ),
            Arc::new(EchoGuard::new()),
        );
        let node_service = self.node_service.clone();
        let cancel = self.cancel.clone();

        let (tx, rx) = mpsc::channel::<MigrationEvent>(32);
        let plan = MigrationPlan::new(MigrationConfig { collection }, tx);

        let plan_handle = tokio::spawn(async move {
            match plan.run(&node_service, &writer, &jwt, &cancel).await {
                Ok(r) if r.ok() => Ok(()),
                Ok(r) => Err(anyhow!(
                    "migration incomplete: {} of {} migrated nodes present in cloud \
                     ({} RLS-rejected, {} non-UUID skipped)",
                    r.verify.cloud_present,
                    r.verify.local_total,
                    r.rls_rejected,
                    r.non_migratable_skipped
                )),
                Err(e) => Err(e),
            }
        });

        let (out_tx, out_rx) = mpsc::channel::<Result<MigrationProgressEvent, Status>>(32);
        tokio::spawn(async move {
            let mut rx = rx;
            while let Some(ev) = rx.recv().await {
                if out_tx.send(Ok(migration_event_to_pb(&ev))).await.is_err() {
                    return;
                }
            }
            if let Ok(Err(e)) = plan_handle.await {
                warn!(error = %e, "migration: plan returned error after stream drained");
                let _ = out_tx
                    .send(Ok(MigrationProgressEvent {
                        phase: PbMigrationPhase::Error as i32,
                        nodes_processed: 0,
                        nodes_total: 0,
                        detail: format!("migration failed: {e}"),
                    }))
                    .await;
            }
        });

        let stream = tokio_stream::wrappers::ReceiverStream::new(out_rx);
        Ok(Response::new(Box::pin(stream)))
    }

    type WatchSyncStatusStream = std::pin::Pin<
        Box<dyn tokio_stream::Stream<Item = Result<SyncStatusEvent, Status>> + Send + 'static>,
    >;

    async fn watch_sync_status(
        &self,
        _req: Request<WatchSyncStatusRequest>,
    ) -> Result<Response<Self::WatchSyncStatusStream>, Status> {
        // Stamp the current signed-in email onto every event so the UI can show
        // "signed in as <email>" (#199 S6) — the internal emitters leave it empty
        // (they don't know the identity); this read path injects the latest value,
        // which is set on connect and cleared on sign-out.
        let email_rx = self.user_email_tx.subscribe();
        let stream = WatchStream::new(self.status_rx.clone())
            .map(move |mut ev| {
                ev.user_email = email_rx.borrow().clone();
                ev
            })
            .map(Ok);
        Ok(Response::new(Box::pin(stream)))
    }

    /// Session-liveness check: refresh the token if due (Worker path), else a
    /// no-op success. The reconciliation force-sync surface is T10.
    async fn trigger_sync(
        &self,
        _req: Request<TriggerSyncRequest>,
    ) -> Result<Response<TriggerSyncResponse>, Status> {
        let Some(worker_url) = self.last_worker_url.lock().await.clone() else {
            // Password-grant / no-Worker path: nothing to refresh.
            return Ok(Response::new(TriggerSyncResponse {}));
        };
        let config = RefreshConfig::new(worker_url);
        match refresh_if_due(
            &self.token_store,
            &self.refresh_lock,
            &self.auth_state_tx,
            &config,
        )
        .await
        {
            Ok(RefreshOutcome::Refreshed) => {
                info!("TriggerSync: refresh round-trip completed");
                Ok(Response::new(TriggerSyncResponse {}))
            }
            Ok(RefreshOutcome::Skipped) => Ok(Response::new(TriggerSyncResponse {})),
            Ok(RefreshOutcome::ReauthRequired) => Err(Status::unauthenticated(
                "TriggerSync: refresh failed — InitiateOAuth required",
            )),
            Err(e) => Err(Status::unavailable(format!(
                "TriggerSync: refresh transient failure: {e}"
            ))),
        }
    }

    // --- Team membership (M5, #147) — thin adapters over the cloud RPCs. The
    // daemon forwards the signed-in JWT and adds no authorization of its own; the
    // server-side gate (admin / last-admin / open-vs-restricted) decides, surfacing
    // a 42501/403 as an RPC error mapped to a gRPC status. ---

    async fn set_member(
        &self,
        req: Request<SetMemberRequest>,
    ) -> Result<Response<MembershipAck>, Status> {
        let r = req.into_inner();
        self.membership_call(
            "set_member",
            serde_json::json!({"p_collection": r.collection_id, "p_person": r.person_id, "p_permission": r.permission}),
        )
        .await?;
        Ok(Response::new(MembershipAck {
            detail: "ok".into(),
        }))
    }

    async fn remove_member(
        &self,
        req: Request<RemoveMemberRequest>,
    ) -> Result<Response<MembershipAck>, Status> {
        let r = req.into_inner();
        self.membership_call(
            "remove_member",
            serde_json::json!({"p_collection": r.collection_id, "p_person": r.person_id}),
        )
        .await?;
        Ok(Response::new(MembershipAck {
            detail: "ok".into(),
        }))
    }

    async fn leave_collection(
        &self,
        req: Request<LeaveCollectionRequest>,
    ) -> Result<Response<MembershipAck>, Status> {
        let r = req.into_inner();
        self.membership_call(
            "leave_collection",
            serde_json::json!({"p_collection": r.collection_id}),
        )
        .await?;
        Ok(Response::new(MembershipAck {
            detail: "ok".into(),
        }))
    }

    async fn list_members(
        &self,
        req: Request<ListMembersRequest>,
    ) -> Result<Response<ListMembersResponse>, Status> {
        let r = req.into_inner();
        let body = self
            .membership_call(
                "list_members",
                serde_json::json!({"p_collection": r.collection_id}),
            )
            .await?;
        let rows: Vec<serde_json::Value> = serde_json::from_str(&body)
            .map_err(|e| Status::internal(format!("decode list_members: {e}")))?;
        let members = rows
            .iter()
            .map(|m| Member {
                person_id: m
                    .get("person_node_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default()
                    .to_string(),
                permission: m
                    .get("permission")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default()
                    .to_string(),
            })
            .collect();
        Ok(Response::new(ListMembersResponse { members }))
    }

    async fn create_invite(
        &self,
        req: Request<CreateInviteRequest>,
    ) -> Result<Response<CreateInviteResponse>, Status> {
        let r = req.into_inner();
        let mut args =
            serde_json::json!({"p_collection": r.collection_id, "p_permission": r.permission});
        if !r.email.is_empty() {
            args["p_email"] = serde_json::Value::String(r.email);
        }
        if r.ttl_secs > 0 {
            args["p_ttl_secs"] = serde_json::Value::from(r.ttl_secs);
        }
        let body = self.membership_call("create_invite", args).await?;
        let code: String = serde_json::from_str(&body)
            .map_err(|e| Status::internal(format!("decode create_invite: {e}")))?;
        Ok(Response::new(CreateInviteResponse { code }))
    }

    async fn accept_invite(
        &self,
        req: Request<AcceptInviteRequest>,
    ) -> Result<Response<MembershipAck>, Status> {
        let r = req.into_inner();
        let body = self
            .membership_call("accept_invite", serde_json::json!({"p_code": r.code}))
            .await?;
        let collection: String = serde_json::from_str(&body).unwrap_or_default();
        Ok(Response::new(MembershipAck { detail: collection }))
    }

    async fn request_join(
        &self,
        req: Request<RequestJoinRequest>,
    ) -> Result<Response<RequestJoinResponse>, Status> {
        let r = req.into_inner();
        let body = self
            .membership_call(
                "request_join",
                serde_json::json!({"p_collection": r.collection_id}),
            )
            .await?;
        let request_id: String = serde_json::from_str(&body).unwrap_or_default();
        Ok(Response::new(RequestJoinResponse { request_id }))
    }

    async fn approve_request(
        &self,
        req: Request<ApproveRequestRequest>,
    ) -> Result<Response<MembershipAck>, Status> {
        let r = req.into_inner();
        let mut args = serde_json::json!({"p_request_id": r.request_id});
        if !r.permission.is_empty() {
            args["p_permission"] = serde_json::Value::String(r.permission);
        }
        self.membership_call("approve_request", args).await?;
        Ok(Response::new(MembershipAck {
            detail: "ok".into(),
        }))
    }

    async fn list_invites(
        &self,
        req: Request<ListInvitesRequest>,
    ) -> Result<Response<ListInvitesResponse>, Status> {
        let r = req.into_inner();
        let body = self
            .membership_call(
                "list_invites",
                serde_json::json!({"p_collection": r.collection_id}),
            )
            .await?;
        let rows: Vec<serde_json::Value> = serde_json::from_str(&body)
            .map_err(|e| Status::internal(format!("decode list_invites: {e}")))?;
        let invites = rows
            .iter()
            .map(|v| Invite {
                id: str_field(v, "id"),
                code: str_field(v, "code"),
                email: str_field(v, "email"),
                permission: str_field(v, "permission"),
                expires_at: str_field(v, "expires_at"),
            })
            .collect();
        Ok(Response::new(ListInvitesResponse { invites }))
    }

    async fn list_requests(
        &self,
        req: Request<ListRequestsRequest>,
    ) -> Result<Response<ListRequestsResponse>, Status> {
        let r = req.into_inner();
        let body = self
            .membership_call(
                "list_requests",
                serde_json::json!({"p_collection": r.collection_id}),
            )
            .await?;
        let rows: Vec<serde_json::Value> = serde_json::from_str(&body)
            .map_err(|e| Status::internal(format!("decode list_requests: {e}")))?;
        let requests = rows
            .iter()
            .map(|v| JoinRequest {
                id: str_field(v, "id"),
                requested_by: str_field(v, "requested_by"),
                created_at: str_field(v, "created_at"),
            })
            .collect();
        Ok(Response::new(ListRequestsResponse { requests }))
    }

    async fn revoke_invite(
        &self,
        req: Request<RevokeInviteRequest>,
    ) -> Result<Response<MembershipAck>, Status> {
        let r = req.into_inner();
        self.membership_call(
            "revoke_invite",
            serde_json::json!({"p_invite_id": r.invite_id}),
        )
        .await?;
        Ok(Response::new(MembershipAck {
            detail: "ok".into(),
        }))
    }

    async fn get_identity(
        &self,
        _req: Request<GetIdentityRequest>,
    ) -> Result<Response<GetIdentityResponse>, Status> {
        // #238/#239 caller identity — both fields are best-effort and may be empty
        // (bind not yet landed / signed out). The UI treats an empty
        // person_node_id as "role unknown" and hides admin controls, so this never
        // errors on an un-bound device. person id is the LOCAL bound pointer;
        // email mirrors what the status stream surfaces (`user_email_tx`).
        let person_node_id = self
            .sync_state
            .lock()
            .await
            .bound_person_id()
            .unwrap_or_default()
            .to_string();
        let email = self.user_email_tx.borrow().clone();
        Ok(Response::new(GetIdentityResponse {
            person_node_id,
            email,
        }))
    }

    async fn sign_out(
        &self,
        _req: Request<SignOutRequest>,
    ) -> Result<Response<SignOutResponse>, Status> {
        // Wipe the persisted refresh token from the tenant-scoped OS keychain so a
        // daemon restart cannot silently resume this session (#199 S6).
        self.do_sign_out(&crate::auth::keychain::KeychainStore::new(
            &self.config.schema,
        ))
        .await;
        Ok(Response::new(SignOutResponse {}))
    }
}

impl CloudSyncSvc {
    /// Sign-out core (#199 S6), with the secret store injected so tests exercise it
    /// against an in-memory store instead of the real OS keychain. Clears the
    /// persisted refresh token, drops the in-memory token (→ the loop's Step 1
    /// requires a fresh sign-in), clears the surfaced identity, signals the live
    /// connection to tear down, and reflects AUTH_REQUIRED immediately.
    async fn do_sign_out(&self, store: &dyn crate::auth::keychain::SecretStore) {
        crate::auth::session::clear(store, &self.config.user_id);
        self.token_store.clear().await;
        // Clear the local identity binding too (#199 S1 invariant 3): a complete
        // sign-out returns the device to the un-provisioned state, so a *different*
        // user's next sign-in re-runs the bind/adopt path instead of being
        // short-circuited by `ensure_identity_bound`'s `bound_person_id` guard (which
        // would otherwise leave the device identified as the previous user — the
        // who-am-i split #199 1a fixed).
        {
            let mut st = self.sync_state.lock().await;
            st.clear_bound_person_id();
            if let Err(e) = st.save() {
                warn!(error = %e, "SignOut: persisting cleared bound_person_id failed");
            }
        }
        let _ = self.user_email_tx.send(String::new());
        self.signout_tx.send_modify(|g| *g = g.wrapping_add(1));
        let _ = self.auth_state_tx.send(AuthState::ReauthRequired {
            reason: ReauthReason::NeverAuthenticated,
        });
        let _ = self.status_tx.send(SyncStatusEvent {
            state: PbState::AuthRequired as i32,
            detail: "signed out".into(),
            ..Default::default()
        });
        info!("SignOut: cleared in-memory + persisted session; awaiting re-sign-in");
    }

    /// Forward a membership operation to its cloud `/rpc/<rpc>` as the signed-in
    /// user (M5, #147), mapping the outcome to a precise gRPC status:
    /// UNAUTHENTICATED if not signed in; a transport failure → UNAVAILABLE
    /// (retryable); and a PostgREST error code →
    /// `42501`→PERMISSION_DENIED (gate rejection — NOT a retryable fault),
    /// `23514`→FAILED_PRECONDITION (last-admin protection),
    /// `22023`→INVALID_ARGUMENT (bad permission / invalid-or-expired code / no such
    /// request); anything else → INTERNAL. On success returns the raw body.
    async fn membership_call(&self, rpc: &str, args: serde_json::Value) -> Result<String, Status> {
        let jwt = self
            .token_store
            .current()
            .await
            .map(|t| t.access_token)
            .ok_or_else(|| Status::unauthenticated("not signed in"))?;
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| Status::internal(format!("http client: {e}")))?;
        let (status, body) = call_membership_rpc(
            &http,
            &self.config.base_url,
            &self.config.anon_key,
            &self.config.schema,
            &jwt,
            rpc,
            &args,
        )
        .await
        .map_err(|e| Status::unavailable(format!("{rpc}: {e}")))?;
        if (200..300).contains(&status) {
            return Ok(body);
        }
        // PostgREST error: { "code": "<SQLSTATE>", "message": "...", ... }.
        let err: serde_json::Value = serde_json::from_str(&body).unwrap_or_default();
        let code = err.get("code").and_then(|c| c.as_str()).unwrap_or_default();
        let msg = err
            .get("message")
            .and_then(|m| m.as_str())
            .map(str::to_string)
            .unwrap_or_else(|| format!("{rpc}: HTTP {status}"));
        Err(match code {
            "42501" => Status::permission_denied(msg),
            "23514" => Status::failed_precondition(msg),
            "22023" => Status::invalid_argument(msg),
            _ => Status::internal(format!("{rpc} (HTTP {status}, code {code}): {msg}")),
        })
    }
}

/// Pull a string field from a PostgREST JSON row, defaulting to "" when the key
/// is absent or null (mirrors the inline pattern in `list_members`; shared by the
/// `list_invites` / `list_requests` row mappers, S2 #239).
fn str_field(v: &serde_json::Value, key: &str) -> String {
    v.get(key)
        .and_then(|x| x.as_str())
        .unwrap_or_default()
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    fn ts(s: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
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

    // S2 #239: the list_invites / list_requests handlers map PostgREST rows into
    // proto messages via `str_field`. Assert that mapping tolerates absent/null
    // fields (a bearer invite has no email; an invite may never expire) so a
    // sparse row never panics or drops the whole listing.
    #[test]
    fn str_field_reads_present_and_defaults_missing() {
        let row = serde_json::json!({
            "id": "11111111-1111-1111-1111-111111111111",
            "code": "abc",
            "email": null,          // bearer code — no bound email
            "permission": "modify",
        });
        let inv = Invite {
            id: str_field(&row, "id"),
            code: str_field(&row, "code"),
            email: str_field(&row, "email"),
            permission: str_field(&row, "permission"),
            expires_at: str_field(&row, "expires_at"), // key absent — never expires
        };
        assert_eq!(inv.id, "11111111-1111-1111-1111-111111111111");
        assert_eq!(inv.code, "abc");
        assert_eq!(inv.email, ""); // null → ""
        assert_eq!(inv.permission, "modify");
        assert_eq!(inv.expires_at, ""); // absent → ""
    }

    #[test]
    fn join_request_row_maps_fields() {
        let row = serde_json::json!({
            "id": "22222222-2222-2222-2222-222222222222",
            "requested_by": "person-alice",
            "created_at": "2026-07-02T00:00:00Z",
        });
        let jr = JoinRequest {
            id: str_field(&row, "id"),
            requested_by: str_field(&row, "requested_by"),
            created_at: str_field(&row, "created_at"),
        };
        assert_eq!(jr.requested_by, "person-alice");
        assert_eq!(jr.created_at, "2026-07-02T00:00:00Z");
    }

    /// #212 sweep trigger: fire only on LOCAL node-CREATE events. Sync-applied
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

    #[test]
    fn skip_cloud_upsert_lww_tiebreak() {
        let older = ts("2026-06-16T10:00:00+00:00");
        let newer = ts("2026-06-16T10:05:00+00:00");
        // Local strictly ahead in version ⇒ skip (stale re-delivery).
        assert!(skip_cloud_upsert(3, newer, 2, older));
        // Local behind ⇒ apply (normal catch-up).
        assert!(!skip_cloud_upsert(1, newer, 2, older));
        // Version TIE, cloud strictly newer ⇒ APPLY — the offline-reconnect fix
        // (old `>=` gate skipped this and stranded the loser forever).
        assert!(!skip_cloud_upsert(2, older, 2, newer));
        // Version TIE, local strictly newer ⇒ skip (push-side LWW defends/rebases
        // the local edit; never let an older cloud row clobber a newer local one).
        assert!(skip_cloud_upsert(2, newer, 2, older));
        // Version TIE, equal modified_at (our own echo) ⇒ skip.
        assert!(skip_cloud_upsert(2, older, 2, older));
    }

    #[test]
    fn gained_replay_treats_only_deletes_as_deletes() {
        use nodespace_sync::pull::supabase::{SupabaseNode, SupabaseRelationship};
        // #202: the from-0 gained replay must skip deletes (tombstone upserts +
        // hard node deletes) so it can't wipe a live local node reachable via
        // another collection. Live node upserts and edges must NOT be skipped.
        let node_json = |is_deleted: bool| -> Box<SupabaseNode> {
            Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": "n1",
                    "node_type": "text",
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
        assert!(is_node_delete(&RemoteApply::NodeDelete { id: "n1".into() }));

        // Live content → applied (not a delete).
        assert!(!is_node_delete(&RemoteApply::NodeUpsert {
            node: node_json(false)
        }));
        let rel: Box<SupabaseRelationship> = Box::new(
            serde_json::from_value(serde_json::json!({
                "id": "e1",
                "in_node": "p",
                "out_node": "n1",
                "relationship_type": "has_child",
            }))
            .unwrap(),
        );
        assert!(!is_node_delete(&RemoteApply::RelUpsert { rel }));
    }

    /// A minimal `OrchestratorHandles` for the in-session-refresh tests (#186).
    /// The returned `TempDir` must outlive it (backs the sync-state file).
    fn test_handles() -> (OrchestratorHandles, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let (auth_state_tx, _rx) = watch::channel(AuthState::ReauthRequired {
            reason: ReauthReason::NeverAuthenticated,
        });
        let sync_state = SyncStateManager::load(dir.path().join("state.json")).unwrap();
        let handles = OrchestratorHandles {
            token_store: TokenStore::new(),
            auth_state_tx,
            last_worker_url: Arc::new(Mutex::new(None)),
            refresh_lock: Arc::new(Mutex::new(RefreshGate::default())),
            sync_state: Arc::new(Mutex::new(sync_state)),
            schema: "tenant_test".to_string(),
            signout_rx: watch::channel(0u64).1,
            user_email_tx: watch::channel(String::new()).0,
        };
        (handles, dir)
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
        // Token expiring inside the 2-min wake margin ⇒ floored too.
        assert_eq!(
            in_session_refresh_delay(ts("2026-06-16T10:01:00+00:00"), now),
            IN_SESSION_MIN_SLEEP
        );
    }

    #[tokio::test]
    async fn in_session_refresh_returns_when_logged_out() {
        // Empty token store = logged out ⇒ the loop returns immediately (the outer
        // orchestrator owns re-auth); it must not spin.
        let (handles, _dir) = test_handles();
        let (token_tx, _rx) = watch::channel(String::new());
        let res = tokio::time::timeout(
            Duration::from_secs(2),
            run_in_session_token_refresh(handles, "u".into(), token_tx, CancellationToken::new()),
        )
        .await;
        assert!(res.is_ok(), "should return promptly when logged out");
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
        let handle = tokio::spawn(run_in_session_token_refresh(
            handles,
            "u".into(),
            token_tx,
            cancel.clone(),
        ));
        cancel.cancel();
        let res = tokio::time::timeout(Duration::from_secs(2), handle).await;
        assert!(res.is_ok(), "should stop on cancel");
    }

    /// Regression guard (ADR-045: do not sync embeddings). The cloud `embeddings`
    /// table caused a cursorless full-table pull every 15s (~140 GB egress). We
    /// deleted the pull/push sweeps outright; embeddings are regenerated locally
    /// from synced node content. This pins the sync/subscription surface to
    /// nodes+relationships only so an embedding sweep can't silently return.
    #[test]
    fn sync_tables_exclude_embeddings() {
        assert_eq!(SYNC_TABLES, &["nodes", "relationships"]);
        assert!(
            !SYNC_TABLES.contains(&"embeddings"),
            "embeddings must never be a synced/subscribed table (ADR-045)"
        );
    }

    #[test]
    fn jwt_subject_decodes_sub_claim() {
        use base64::Engine as _;
        // header.payload.signature; payload = base64url({"sub":"...","role":"authenticated"}).
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(br#"{"sub":"11111111-2222-3333-4444-555555555555","role":"authenticated"}"#);
        let jwt = format!("hdr.{payload}.sig");
        assert_eq!(
            jwt_subject(&jwt).as_deref(),
            Some("11111111-2222-3333-4444-555555555555")
        );
    }

    #[test]
    fn jwt_subject_rejects_malformed() {
        assert_eq!(jwt_subject("not-a-jwt"), None); // no second segment
        assert_eq!(jwt_subject("a.@@@.c"), None); // payload not base64
        assert_eq!(jwt_subject("hdr.e30.sig"), None); // payload {} has no `sub`
    }

    #[test]
    fn jwt_email_decodes_email_claim() {
        use base64::Engine as _;
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(br#"{"sub":"u1","email":"mayank@nodespace.dev","role":"authenticated"}"#);
        assert_eq!(
            jwt_email(&format!("hdr.{payload}.sig")).as_deref(),
            Some("mayank@nodespace.dev")
        );
        // No `email` claim → None (UI shows nothing rather than an empty affordance).
        let no_email = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(br#"{"sub":"u1"}"#);
        assert_eq!(jwt_email(&format!("hdr.{no_email}.sig")), None);
        assert_eq!(jwt_email("not-a-jwt"), None);
    }

    /// #199 S6: SignOut drops the in-memory token, wipes the persisted refresh
    /// token from the keychain (so a restart won't auto-resume), clears the
    /// surfaced identity, signals the live connection to tear down, and reflects
    /// AUTH_REQUIRED immediately.
    #[tokio::test]
    async fn sign_out_clears_session_and_signals_teardown() {
        use crate::auth::keychain::{InMemoryStore, SecretStore};
        use nodespace_core::SqliteStore;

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
        let sync_state = SyncStateManager::load(dir.path().join("state.json")).unwrap();
        let svc = CloudSyncSvc::new(
            make_test_config(),
            ns,
            Arc::new(Mutex::new(sync_state)),
            CancellationToken::new(),
        );

        // Simulate a live session: in-memory token + surfaced identity + a persisted
        // refresh token in the (in-memory) keychain.
        svc.token_store
            .set(TokenEntry {
                access_token: "jwt".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;
        let _ = svc.user_email_tx.send("mayank@nodespace.dev".into());
        svc.sync_state
            .lock()
            .await
            .set_bound_person_id("person-mayank", "uid-mayank");
        let secret = InMemoryStore::default();
        crate::auth::session::save(&secret, &svc.config.user_id, "rt", "http://w").unwrap();
        assert!(
            secret.get(&svc.config.user_id).unwrap().is_some(),
            "precondition: session persisted"
        );

        // A teardown subscriber mirrors the orchestrator loop's select.
        let mut signout_rx = svc.signout_tx.subscribe();
        signout_rx.borrow_and_update();

        svc.do_sign_out(&secret).await;

        assert!(
            svc.token_store.current().await.is_none(),
            "in-memory token cleared → next Step 1 requires re-auth"
        );
        assert!(
            secret.get(&svc.config.user_id).unwrap().is_none(),
            "persisted refresh token wiped → a restart won't auto-resume"
        );
        assert!(
            svc.sync_state.lock().await.bound_person_id().is_none(),
            "bound_person_id cleared → a different user's next sign-in re-binds (S1 invariant 3)"
        );
        assert!(
            svc.user_email_tx.subscribe().borrow().is_empty(),
            "surfaced email cleared → UI drops 'signed in as …'"
        );
        assert!(
            signout_rx.has_changed().unwrap(),
            "live connection signalled to tear down"
        );
        assert_eq!(svc.status_rx.borrow().state, PbState::AuthRequired as i32);
        assert_eq!(svc.status_rx.borrow().detail, "signed out");
    }

    fn make_test_config() -> ProConfig {
        ProConfig {
            base_url: "https://127.0.0.1:1".into(),
            anon_key: "anon".into(),
            schema: "tenant_demo".into(),
            collection: "c0000000-0000-0000-0000-000000000001".into(),
            user_id: "alice".into(),
            email: "alice@example.com".into(),
            password: "pw".into(),
            access_token: String::new(),
        }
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

    #[test]
    fn config_carries_supabase_fields() {
        let c = make_test_config();
        assert_eq!(c.schema, "tenant_demo");
        assert!(c.base_url.starts_with("https://"));
    }

    /// The lost-collection drop removes the collection's whole `has_child` subtree
    /// (collection + descendants) and reports success; a collection with nothing
    /// local is a vacuous success (no-op), never an error.
    #[tokio::test]
    async fn drop_collection_subtree_removes_tree_and_reports_success() {
        use nodespace_core::{Node, SqliteStore};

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
                .unwrap()
                .with_client("sync-service"),
        );

        // collection → child → grandchild, linked by has_child edges.
        let mk = |id: &str, content: &str| {
            Node::new_with_id(
                id.to_string(),
                "text".to_string(),
                content.to_string(),
                serde_json::json!({}),
            )
        };
        ns.create_node(mk("col", "collection")).await.unwrap();
        ns.create_node(mk("child", "child")).await.unwrap();
        ns.create_parent_edge("child", "col", InsertPosition::End)
            .await
            .unwrap();
        ns.create_node(mk("grandchild", "grandchild"))
            .await
            .unwrap();
        ns.create_parent_edge("grandchild", "child", InsertPosition::End)
            .await
            .unwrap();

        assert!(
            drop_collection_subtree(&ns, "col").await,
            "drop of a fully-present subtree reports success"
        );
        for id in ["col", "child", "grandchild"] {
            assert!(
                ns.get_node(id).await.ok().flatten().is_none(),
                "{id} should be removed"
            );
        }

        // Dropping a collection with nothing local is a vacuous success.
        assert!(drop_collection_subtree(&ns, "not-present").await);
    }

    /// #233: a pulled `member_of` edge must be reproduced locally so the desktop
    /// app's collection view (which lists `get_collection_members`) shows the
    /// member — and a `member_of` DELETE must remove it. Direction: the cloud
    /// stores in_node=collection / out_node=member; the local edge is the reverse,
    /// so `get_collection_members(collection)` (WHERE out_node = collection) finds it.
    #[tokio::test]
    async fn apply_member_of_populates_then_clears_collection() {
        use nodespace_core::{Node, SqliteStore};
        use nodespace_sync::pull::supabase::SupabaseRelationship;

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
                .unwrap()
                .with_client("sync-service"),
        );
        let pending_edges = Arc::new(Mutex::new(Vec::new()));
        let order_cache: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));

        // Both endpoints already landed (the node replay runs before the edge
        // sweep): a "collection" node and a member text node.
        ns.create_node(Node::new_with_id(
            "coll".into(),
            "collection".into(),
            "Docs".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_node(Node::new_with_id(
            "doc".into(),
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
                    "in_node": "coll",   // cloud: in = collection
                    "out_node": "doc",   // cloud: out = member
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
        .unwrap();
        assert!(
            applied,
            "member_of upsert with both endpoints present applies"
        );
        // `get_related_nodes(coll, member_of, "in")` runs the identical SQL to the
        // app's `get_collection_members` (JOIN ON in_node WHERE out_node = coll).
        let members = ns
            .get_related_nodes("coll", "member_of", "in")
            .await
            .unwrap();
        assert_eq!(members.len(), 1, "the collection now lists its member");
        assert_eq!(members[0].id, "doc");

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
            ns.get_related_nodes("coll", "member_of", "in")
                .await
                .unwrap()
                .is_empty(),
            "member_of delete clears the collection membership"
        );
    }

    /// A `member_of` edge whose member node hasn't landed yet must defer
    /// (`Ok(false)`) so the reconnect sweep holds its cursor and re-pulls it —
    /// never silently drop the membership.
    #[tokio::test]
    async fn apply_member_of_defers_when_endpoint_missing() {
        use nodespace_core::{Node, SqliteStore};
        use nodespace_sync::pull::supabase::SupabaseRelationship;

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
                .unwrap()
                .with_client("sync-service"),
        );
        let pending_edges = Arc::new(Mutex::new(Vec::new()));
        let order_cache: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));

        // Collection present, member node NOT yet applied.
        ns.create_node(Node::new_with_id(
            "coll".into(),
            "collection".into(),
            "Docs".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();

        let rel: Box<SupabaseRelationship> = Box::new(
            serde_json::from_value(serde_json::json!({
                "id": "e1",
                "in_node": "coll",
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
        .unwrap();
        assert!(
            !applied,
            "a member_of edge whose member is absent defers (holds the cursor)"
        );
    }

    /// #199 1a: when the Supabase account is already bound to a cloud PersonNode,
    /// adoption makes THAT person the local identity and retires the random seed —
    /// exactly one person remains, marked bound, recorded in sync-state.
    #[tokio::test]
    async fn adopt_cloud_person_replaces_local_seed() {
        use nodespace_core::{Node, SqliteStore};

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
                .unwrap()
                .with_client("sync-service"),
        );
        let state_dir = tempfile::tempdir().unwrap();
        let sync_state = Arc::new(Mutex::new(
            SyncStateManager::load(state_dir.path().join("state.json")).unwrap(),
        ));

        // Clear the empty-`{}` person core auto-seeds at NodeService construction, so
        // this test models the cross-device case precisely: a single local random seed
        // this device planted, plus the cloud-bound person the account actually maps
        // to. (The empty auto-seed adoption path is covered separately.)
        for p in ns.query_nodes_by_type("person", None).await.unwrap() {
            ns.delete_node(&p.id, p.version).await.unwrap();
        }
        // Local random seed (auth_status: "local") — what the app stamps once bind
        // starts — plus the cloud-bound person the account actually maps to.
        let seed = Node::new_with_id(
            "local-random-uuid".into(),
            "person".into(),
            String::new(),
            serde_json::json!({ "person": { "auth_status": "local" } }),
        );
        ns.create_node(seed).await.unwrap();
        let cloud = Node::new_with_id(
            "person-michael".into(),
            "person".into(),
            "Michael".into(),
            serde_json::json!({ "person": { "auth_status": "bound" } }),
        );
        let seed_local = ns.get_node("local-random-uuid").await.unwrap().unwrap();

        adopt_cloud_person(&ns, &sync_state, &cloud, &seed_local, "uid-michael")
            .await
            .unwrap();

        // Adopted person present; random seed gone; sync-state points at the adopted id.
        let adopted = ns.get_node("person-michael").await.unwrap();
        assert!(adopted.is_some(), "adopted cloud person should be local");
        assert!(
            ns.get_node("local-random-uuid").await.unwrap().is_none(),
            "the random local seed should be retired"
        );
        assert_eq!(
            sync_state.lock().await.bound_person_id(),
            Some("person-michael")
        );
        assert_eq!(
            sync_state.lock().await.bound_uid(),
            Some("uid-michael"),
            "adoption records the uid the person was bound for (#248 re-eval key)"
        );
        // Adopted node carries auth_status: "bound", and no "local" person lingers.
        assert_eq!(
            adopted
                .unwrap()
                .properties
                .get("person")
                .and_then(|p| p.get("auth_status"))
                .and_then(|v| v.as_str()),
            Some("bound")
        );
        assert!(
            local_person_to_bind(&ns).await.is_none(),
            "no unbound person should remain after adoption — the adopted person is \
             `bound` and the random seed was retired"
        );
    }

    /// #199 S3: resuming a persisted session loads the saved refresh token into the
    /// bus as an already-expired entry (so the proactive refresh fires at once and
    /// mints a fresh JWT) and records the worker URL — the contract the no-UI
    /// auto-auth launch depends on.
    #[tokio::test]
    async fn seed_resumed_session_loads_refresh_token_into_bus() {
        let (handles, _dir) = test_handles();
        let before = Utc::now();
        seed_resumed_session(
            &handles,
            crate::auth::session::PersistedSession {
                refresh_token: "rt-resume".into(),
                worker_url: "https://pro.nodespace.ai".into(),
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
        assert_eq!(
            handles.last_worker_url.lock().await.as_deref(),
            Some("https://pro.nodespace.ai"),
            "worker URL recorded for the refresh grant"
        );
    }

    /// #248: the display name for a profile-provisioned PersonNode is read from the
    /// GoTrue `user_metadata` object (where OAuth-provider profile fields land),
    /// preferring `full_name`, and is `None` when no name claim is present.
    #[test]
    fn jwt_name_reads_user_metadata() {
        use base64::Engine as _;
        let enc = |raw: &[u8]| {
            let p = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(raw);
            format!("hdr.{p}.sig")
        };
        // Google shape: name under user_metadata.full_name.
        let jwt = enc(br#"{"sub":"u1","email":"a@b.com","user_metadata":{"full_name":"Ada Lovelace","name":"ada"}}"#);
        assert_eq!(jwt_name(&jwt).as_deref(), Some("Ada Lovelace"));
        // Falls back to user_metadata.name, then top-level name.
        let jwt2 = enc(br#"{"sub":"u1","user_metadata":{"name":"only-name"}}"#);
        assert_eq!(jwt_name(&jwt2).as_deref(), Some("only-name"));
        let jwt3 = enc(br#"{"sub":"u1","name":"top-level"}"#);
        assert_eq!(jwt_name(&jwt3).as_deref(), Some("top-level"));
        // No name claim anywhere → None (person created email-only).
        let jwt4 = enc(br#"{"sub":"u1","email":"a@b.com"}"#);
        assert_eq!(jwt_name(&jwt4), None);
    }

    /// #248 (regression for the duplicate-PersonNode bug): a normal user's only local
    /// person is the empty-`{}` PersonNode core plants on install — it carries NO
    /// `auth_status` (core keeps `auth_status` off the seed by contract). The bind
    /// resolver must ADOPT that seed (stamp the OAuth profile onto it), NOT create a
    /// second person. This leaves EXACTLY ONE person after resolve — the same node id,
    /// now name/email-stamped and `auth_status: "local"` (which the next bind step
    /// flips to `"bound"`). Guards against re-introducing the two-person "who-am-I"
    /// split (#199 1a) for the common existing-user case.
    #[tokio::test]
    async fn empty_core_seed_is_adopted_not_duplicated() {
        use base64::Engine as _;
        use nodespace_core::SqliteStore;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        // Fresh NodeService seeds exactly one empty-`{}` local person — the real core
        // install seed (properties `{}`, no `person` namespace, no `auth_status`). Left
        // in place, exactly as production has it.
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap()
                .with_client("sync-service"),
        );
        let seed_ids: Vec<String> = ns
            .query_nodes_by_type("person", None)
            .await
            .unwrap()
            .into_iter()
            .map(|p| p.id)
            .collect();
        assert_eq!(
            seed_ids.len(),
            1,
            "core seeds exactly one person on install"
        );
        let seed_id = seed_ids[0].clone();

        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
            br#"{"sub":"new-uid","email":"new@user.dev","user_metadata":{"full_name":"New User"}}"#,
        );
        let jwt = format!("hdr.{payload}.sig");

        // Resolve: an unbound local person exists (the empty seed) → adopt + stamp it.
        // This is exactly what `ensure_identity_bound` does before pushing/binding.
        let seed = local_person_to_bind(&ns)
            .await
            .expect("the empty-`{}` core seed is unbound and must be adopted");
        assert_eq!(
            seed.id, seed_id,
            "the empty seed itself is the adoption target"
        );
        let resolved = stamp_profile_onto_person(&ns, &seed, &jwt).await;

        // Single-person invariant: still exactly ONE person — the seed, now stamped.
        let people = ns.query_nodes_by_type("person", None).await.unwrap();
        assert_eq!(
            people.len(),
            1,
            "adopting the empty seed must NOT create a second person"
        );
        assert_eq!(
            resolved.id, seed_id,
            "the adopted node IS the original seed"
        );

        let person = resolved.properties.get("person").unwrap();
        assert_eq!(
            person.get("name").and_then(|v| v.as_str()),
            Some("New User")
        );
        assert_eq!(
            person.get("email").and_then(|v| v.as_str()),
            Some("new@user.dev")
        );
        assert_eq!(
            person.get("auth_status").and_then(|v| v.as_str()),
            Some("local"),
            "stamped local so the immediately-following bind step pushes + binds it"
        );
    }

    /// #248: for a genuinely brand-NEW OAuth user with ZERO local persons (a device
    /// that never ran the core install seed), the bind flow creates a PersonNode from
    /// the JWT profile — name + email populated, seeded `auth_status: "local"` so the
    /// very next bind step treats it like an install seed. This is the create branch;
    /// it fires ONLY when `local_person_to_bind` returns `None`, so no duplicate.
    #[tokio::test]
    async fn create_person_from_profile_populates_name_and_email() {
        use base64::Engine as _;
        use nodespace_core::SqliteStore;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        // Fresh NodeService seeds one empty local person. Delete it so this test
        // exercises the genuinely-zero-person create path in isolation, and assert the
        // resolver agrees there is nothing to adopt.
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap()
                .with_client("sync-service"),
        );
        for p in ns.query_nodes_by_type("person", None).await.unwrap() {
            ns.delete_node(&p.id, p.version).await.unwrap();
        }
        assert!(
            local_person_to_bind(&ns).await.is_none(),
            "no local person → the create branch (not adopt) is taken"
        );

        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
            br#"{"sub":"new-uid","email":"new@user.dev","user_metadata":{"full_name":"New User"}}"#,
        );
        let jwt = format!("hdr.{payload}.sig");

        let created = create_person_from_profile(&ns, &jwt)
            .await
            .expect("a person is created from the profile");
        let person = created.properties.get("person").unwrap();
        assert_eq!(
            person.get("name").and_then(|v| v.as_str()),
            Some("New User")
        );
        assert_eq!(
            person.get("email").and_then(|v| v.as_str()),
            Some("new@user.dev")
        );
        assert_eq!(
            person.get("auth_status").and_then(|v| v.as_str()),
            Some("local"),
            "seeded local so the immediately-following bind step pushes + binds it"
        );
        // Exactly one person, and it IS the one the bind step will pick up next.
        assert_eq!(
            ns.query_nodes_by_type("person", None).await.unwrap().len(),
            1
        );
        assert_eq!(
            local_person_to_bind(&ns).await.map(|n| n.id),
            Some(created.id)
        );
    }

    /// #248: identity re-evaluation key. A device that resumed a PRIOR user's session
    /// carries that user's `bound_person_id` + `bound_uid`. The bind guard must
    /// short-circuit only when the signed-in uid MATCHES the cached uid; a different
    /// (or unknown) uid means the cached binding is stale and must be cleared so the
    /// new user is bound/created. This asserts the pure-state decision the guard makes
    /// (no network).
    #[test]
    fn stale_binding_detected_on_uid_change() {
        let dir = tempfile::tempdir().unwrap();
        let mut st = SyncStateManager::load(dir.path().join("state.json")).unwrap();
        st.set_bound_person_id("person-prev", "uid-prev");

        // Same uid → binding is current, guard would short-circuit (no re-eval).
        assert_eq!(st.bound_uid(), Some("uid-prev"));
        assert!(st.bound_person_id().is_some());
        // A different signed-in uid → stale; clearing returns to un-provisioned so
        // the new user gets bound/created.
        assert_ne!(st.bound_uid(), Some("uid-new"));
        st.clear_bound_person_id();
        assert!(st.bound_person_id().is_none());
        assert!(st.bound_uid().is_none());
    }
}
