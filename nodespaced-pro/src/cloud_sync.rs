//! `CloudSyncService` gRPC adapter + orchestrator launch.
//!
//! Owns the `watch::Sender<SyncStatusEvent>` driving the
//! `WatchSyncStatus` stream. `InitiateOAuth` runs the PKCE flow,
//! authenticates the cloud handle, and hands off to
//! [`spawn_orchestrator`] which builds the
//! [`nodespace_sync::CloudSyncService`] config, spawns the run loop,
//! and bridges the orchestrator's status `watch::Receiver` into our
//! gRPC-facing watch channel.
//!
//! The boot path (`main::main` with `--auto-signin`) calls
//! [`spawn_orchestrator`] directly via [`AutoSignin::run`] so the
//! daemon can come up with sync already running — useful for the
//! two-daemon smoke that doesn't have a browser in the loop.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context};
use nodespace_core::{NodeService, NodeServiceError, NodeUpdate};
use nodespace_sync::auth::dev::{signup_or_signin, DevAuthConfig};
use nodespace_sync::echo::EchoGuard;
use nodespace_sync::migration::{MigrationConfig, MigrationEvent, MigrationPhase, MigrationPlan};
use nodespace_sync::pull::RemoteChange;
use nodespace_sync::push::event_consumer::FetchedStamped;
use nodespace_sync::push::{AccessTagStamper, CloudWriter, StampedNode, SyncStampConfig};
use nodespace_sync::{CloudSyncConfig, CloudSyncService, SyncStatus};
use surrealdb::engine::any::{self, Any};
use surrealdb::Surreal;
use tokio::sync::{mpsc, watch, Mutex};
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
    InitiateOAuthRequest, InitiateOAuthResponse, MigrationProgressEvent, MigrationRequest,
    SyncStatusEvent, TriggerSyncRequest, TriggerSyncResponse, WatchSyncStatusRequest,
};
use chrono::{Duration as ChronoDuration, Utc};
use nodespace_sync::reconnect::{MembershipDelta, ReconnectFlow, ResumeSignal, SweepReport};
use nodespace_sync::state::SyncStateManager;

/// Map sync-crate phases onto the proto enum at the gRPC boundary.
/// The sync crate is gRPC-free; this is the only translation.
fn migration_event_to_pb(ev: &MigrationEvent) -> MigrationProgressEvent {
    let phase = match ev.phase {
        MigrationPhase::Scanning => PbMigrationPhase::Scanning,
        MigrationPhase::Stamping => PbMigrationPhase::Stamping,
        // The proto enum has no separate VERIFYING phase — surface as
        // UPLOADING (the post-stamp readiness step) so the UI shows
        // a final phase before DONE without us inventing a new variant.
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
    pub cloud_endpoint: String,
    pub namespace: String,
    pub database: String,
    /// Tag used for both the `user:<id>` stamping side and the
    /// dev-auth account email (`<id>@local`).
    pub user_id: String,
    /// Default access-tag collection. Both daemons must share at
    /// least one collection to see each other's nodes.
    pub collection: String,
}

/// gRPC service state.
pub struct CloudSyncSvc {
    pub config: ProConfig,
    /// Local NodeService — drives both the push side (subscribe to
    /// domain events, fetch+stamp on each event) and the apply
    /// closure on the pull side.
    pub node_service: Arc<NodeService>,
    /// Local SurrealDB handle, used by `initiate_migration` to
    /// bulk-stamp `access_tags` directly. Same Arc as
    /// `node_service`'s store underneath — sharing the handle is
    /// safe because SurrealDB's `Surreal<Any>` is internally
    /// reference-counted and thread-safe.
    pub local_db: Arc<Surreal<Any>>,
    /// Cancellation hands shutdown down to spawned orchestrator
    /// loops when the daemon receives SIGTERM/SIGINT.
    pub cancel: CancellationToken,
    /// In-memory holder for the current JWT / refresh token /
    /// expiry. Written by `initiate_oauth` on PKCE success and by
    /// the `--auto-signin` boot path; read by `trigger_sync`'s
    /// refresh path and by the (future) reconnect loop.
    token_store: TokenStore,
    /// Auth state machine. The gRPC layer doesn't expose this
    /// channel directly today — refresh transitions are observed
    /// internally by `trigger_sync`. A future PR can bridge into
    /// `WatchSyncStatus` so the desktop sees Refreshing /
    /// ReauthRequired transitions in real time.
    auth_state_tx: watch::Sender<AuthState>,
    /// Worker URL captured on the most recent successful PKCE.
    /// Used by `trigger_sync`'s refresh primitive to know where to
    /// POST the `grant_type=refresh_token` exchange. `None` until
    /// the first sign-in completes.
    last_worker_url: Arc<Mutex<Option<String>>>,
    /// Serialized refresh — concurrent `trigger_sync` calls collapse
    /// to one network round-trip. The mutex payload (`RefreshGate`)
    /// also debounces transient-failure retries so a flapping Worker
    /// can't burn one POST per call.
    refresh_lock: Arc<Mutex<RefreshGate>>,
    /// File-backed per-user sync state. Constructed by `main.rs` at
    /// startup so the orchestrator loop and (future) reconnect-flow
    /// closures can share one source of truth on cursor + pending
    /// confirmation + per-node sync state.
    sync_state: Arc<Mutex<SyncStateManager>>,
    status_tx: watch::Sender<SyncStatusEvent>,
    status_rx: watch::Receiver<SyncStatusEvent>,
}

impl CloudSyncSvc {
    pub fn new(
        config: ProConfig,
        node_service: Arc<NodeService>,
        local_db: Arc<Surreal<Any>>,
        sync_state: Arc<Mutex<SyncStateManager>>,
        cancel: CancellationToken,
    ) -> Self {
        let init = SyncStatusEvent {
            state: PbState::Disconnected as i32,
            detail: "daemon boot — no sign-in attempt yet".into(),
        };
        let (status_tx, status_rx) = watch::channel(init);
        // Initial auth state = ReauthRequired { NeverAuthenticated }
        // so the desktop sees "please sign in" on first launch rather
        // than the misleading "your session expired."
        let (auth_state_tx, _auth_state_rx) = watch::channel(AuthState::ReauthRequired {
            reason: ReauthReason::NeverAuthenticated,
        });
        Self {
            config,
            node_service,
            local_db,
            cancel,
            token_store: TokenStore::new(),
            auth_state_tx,
            last_worker_url: Arc::new(Mutex::new(None)),
            refresh_lock: Arc::new(Mutex::new(RefreshGate::default())),
            sync_state,
            status_tx,
            status_rx,
        }
    }

    /// Clone the status sender so the `--auto-signin` boot path can
    /// drive the same watch channel that `WatchSyncStatus`
    /// subscribers see.
    pub fn status_tx_handle(&self) -> watch::Sender<SyncStatusEvent> {
        self.status_tx.clone()
    }

    /// Group the orchestrator-loop plumbing for [`spawn_orchestrator`].
    /// Hands callers (PKCE flow, AutoSignin) a single value carrying
    /// every shared piece of auth/state plumbing.
    pub fn handles(&self) -> OrchestratorHandles {
        OrchestratorHandles {
            token_store: self.token_store.clone(),
            auth_state_tx: self.auth_state_tx.clone(),
            last_worker_url: self.last_worker_url.clone(),
            refresh_lock: self.refresh_lock.clone(),
            sync_state: self.sync_state.clone(),
        }
    }
}

/// Auth + reconnect plumbing that the orchestrator loop carries
/// across iterations. Constructed once when [`CloudSyncSvc`] is
/// built (via [`CloudSyncSvc::handles`]) and passed by clone into
/// each caller of [`spawn_orchestrator`].
#[derive(Clone)]
pub struct OrchestratorHandles {
    pub token_store: TokenStore,
    pub auth_state_tx: watch::Sender<AuthState>,
    pub last_worker_url: Arc<Mutex<Option<String>>>,
    pub refresh_lock: Arc<Mutex<RefreshGate>>,
    pub sync_state: Arc<Mutex<SyncStateManager>>,
}

/// Per-user sync-state file path. Mirrors the per-user socket
/// convention so two daemons on the same machine don't share state.
pub fn sync_state_path(user_id: &str) -> anyhow::Result<std::path::PathBuf> {
    let home = std::env::var("HOME").context("HOME unset; cannot resolve sync-state path")?;
    Ok(std::path::PathBuf::from(home)
        .join(".nodespace")
        .join(format!("sync-state-{user_id}.json")))
}

/// Spawn the reconnect-aware orchestrator loop.
///
/// Each iteration:
///   1. Read the current [`TokenEntry`] from [`TokenStore`]. If absent
///      → `AuthState::ReauthRequired` + back off.
///   2. Build a fresh authenticated `Surreal<Any>` handle (connect →
///      use_ns/use_db → authenticate). `Surreal::clone()` produces a
///      *new* session id that does NOT carry auth, so each iteration
///      builds a fresh handle rather than cloning.
///   3. Build per-iteration closures + [`CloudSyncService`].
///   4. Run the service. On exit (Degraded or stream error), drive
///      the 5-phase [`ReconnectFlow`]: `reauth` calls
///      [`refresh_if_due`] against the [`TokenStore`]; sweep + pull
///      replay stay stubbed for now (filed as separate follow-ups
///      against the sweep / pull-cursor stories).
///   5. On [`ResumeSignal::Resume`] → loop and rebuild svc.
///      On [`ResumeSignal::Hold`] → exponential backoff, then loop.
pub fn spawn_orchestrator(
    handles: OrchestratorHandles,
    node_service: Arc<NodeService>,
    config: ProConfig,
    status_tx: watch::Sender<SyncStatusEvent>,
    cancel: CancellationToken,
) {
    let stamper = Arc::new(AccessTagStamper::new(SyncStampConfig {
        user_tag: format!("user:{}", config.user_id),
        default_collection_tags: vec![config.collection.clone()],
    }));

    // Apply-side NodeService is tagged `sync-service` so the L1
    // echo gate suppresses the resulting domain event from being
    // re-pushed.
    let sync_service_local: Arc<NodeService> = Arc::new(node_service.with_client("sync-service"));
    let echo = Arc::new(EchoGuard::new());

    // The expected-cloud-version cache is hoisted to the orchestrator
    // scope rather than re-created per iteration. `apply_remote`
    // populates it on pull events; `fetch_stamped` reads it on push
    // events. Resetting per iteration would lose this map across a
    // Degraded → Resume cycle. Not a correctness risk today (the
    // post-#50 cloud writer is non-OCC UPSERT) but preserving the
    // cache keeps the echo classification accurate at the boundary.
    let fetch_state: Arc<Mutex<HashMap<String, i64>>> = Arc::new(Mutex::new(HashMap::new()));

    tokio::spawn(run_orchestrator_loop(OrchestratorContext {
        handles,
        node_service,
        sync_service_local,
        stamper,
        echo,
        fetch_state,
        config,
        status_tx,
        cancel,
    }));
}

/// Loop-internal context bundle. Avoids a `#[allow(clippy::too_many_arguments)]`
/// on [`run_orchestrator_loop`] — every field is consumed by the loop
/// or by closures it constructs.
struct OrchestratorContext {
    handles: OrchestratorHandles,
    node_service: Arc<NodeService>,
    sync_service_local: Arc<NodeService>,
    stamper: Arc<AccessTagStamper>,
    echo: Arc<EchoGuard>,
    fetch_state: Arc<Mutex<HashMap<String, i64>>>,
    config: ProConfig,
    status_tx: watch::Sender<SyncStatusEvent>,
    cancel: CancellationToken,
}

async fn run_orchestrator_loop(ctx: OrchestratorContext) {
    let OrchestratorContext {
        handles,
        node_service,
        sync_service_local,
        stamper,
        echo,
        fetch_state,
        config,
        status_tx,
        cancel,
    } = ctx;

    // Exponential backoff after Hold / failure. Reset on a *healthy*
    // cycle (svc ran for at least HEALTHY_UPTIME) — resetting on
    // every Resume regardless of how long svc actually stayed up
    // produced a 0.5 Hz hammer loop on flapping cloud connections.
    const BACKOFF_BASE: Duration = Duration::from_secs(2);
    const BACKOFF_CAP: Duration = Duration::from_secs(60);
    const HEALTHY_UPTIME: Duration = Duration::from_secs(30);
    // Cap the expected-cloud-version cache so a long-running daemon
    // pulling many distinct nodes doesn't leak unboundedly. The
    // cache is informational (echo-classification accuracy), so
    // clear-with-warn when over cap is acceptable — the next pull
    // events re-populate the hot keys.
    const FETCH_STATE_MAX: usize = 10_000;

    let mut backoff = BACKOFF_BASE;

    loop {
        if cancel.is_cancelled() {
            info!("orchestrator loop: cancelled");
            return;
        }

        // --- Step 1 — token or wait ---
        // No token → wait for sign-in (PKCE callback or autosignin)
        // OR cancellation OR a back-off-timer expiry, whichever
        // comes first. The TokenStore notification lets us start
        // immediately when sign-in lands rather than sit out a sleep.
        if handles.token_store.current().await.is_none() {
            let _ = handles.auth_state_tx.send(AuthState::ReauthRequired {
                reason: ReauthReason::NeverAuthenticated,
            });
            let _ = status_tx.send(SyncStatusEvent {
                state: PbState::AuthRequired as i32,
                detail: "no token — awaiting sign-in".into(),
            });
            tokio::select! {
                _ = cancel.cancelled() => continue,
                _ = tokio::time::sleep(backoff) => {},
                _ = handles.token_store.wait_for_change() => {},
            }
            backoff = (backoff * 2).min(BACKOFF_CAP);
            continue;
        }

        // --- Step 1.5 — proactive refresh BEFORE authenticate ---
        // If the token is within the proactive threshold, refresh
        // now so `authenticate_fresh` below uses the new JWT. Skips
        // entirely when no Worker is configured (dev-auth path).
        let refresh_config = build_refresh_config(&handles).await;
        if let Some(rc) = refresh_config.as_ref() {
            match refresh_if_due(
                &handles.token_store,
                &handles.refresh_lock,
                &handles.auth_state_tx,
                rc,
            )
            .await
            {
                Ok(RefreshOutcome::Refreshed) | Ok(RefreshOutcome::Skipped) => {}
                Ok(RefreshOutcome::ReauthRequired) => {
                    // Token store has been cleared; surface and loop.
                    let _ = status_tx.send(SyncStatusEvent {
                        state: PbState::AuthRequired as i32,
                        detail: "refresh failed — awaiting re-sign-in".into(),
                    });
                    wait_or_cancel(&cancel, backoff).await;
                    backoff = (backoff * 2).min(BACKOFF_CAP);
                    continue;
                }
                Err(e) => {
                    debug!(error = %e, "proactive refresh: debounced / transient — using current token");
                }
            }
        }
        let Some(token) = handles.token_store.current().await else {
            // Refresh cleared the store while we were inside the
            // primitive. Loop and pick up the no-token path.
            continue;
        };

        // --- Step 2 — authenticate ---
        let iter_start = std::time::Instant::now();
        let db = match authenticate_fresh(&config, &token.access_token).await {
            Ok(db) => db,
            Err(e) => {
                warn!(error = %e, "orchestrator: failed to authenticate — backing off");
                // Surface the failure on the status channel so the UI
                // (and the #69 integration test) can see the loop
                // entered the backoff path. Previously this branch
                // was silent — the only signal was the `warn!` log,
                // which clients can't observe.
                let _ = status_tx.send(SyncStatusEvent {
                    state: PbState::Error as i32,
                    detail: format!("authenticate failed: {e}"),
                });
                wait_or_cancel(&cancel, backoff).await;
                backoff = (backoff * 2).min(BACKOFF_CAP);
                continue;
            }
        };

        // Step 3 — per-iteration plumbing. Fresh `domain_events`
        // subscriber per iteration so events fired during the
        // reconnect window flow into the new svc rather than into a
        // closed receiver. `fetch_state` is shared across iterations
        // (see hoist note in `spawn_orchestrator`).
        let domain_events = node_service.subscribe_to_events();
        let fetch_state_for_fetch = fetch_state.clone();
        let fetch_state_for_apply = fetch_state.clone();

        let fetch_node_service = node_service.clone();
        let fetch_stamper = stamper.clone();
        let fetch_stamped = move |node_id: String| {
            let ns = fetch_node_service.clone();
            let st = fetch_stamper.clone();
            let state = fetch_state_for_fetch.clone();
            async move {
                let Some(node) = ns
                    .get_node(&node_id)
                    .await
                    .map_err(|e| anyhow!(e.to_string()))?
                else {
                    return Ok::<_, anyhow::Error>(None);
                };
                let tags = st.tags_for(&node).map_err(|e| anyhow!(e.to_string()))?;
                // Derive OCC `expected_cloud_version` from local rather than the
                // pull-populated fetch_state cache. Under rapid typing the push
                // consumer fires several events before the cloud LIVE echo
                // round-trips back to refresh fetch_state, so the cached value
                // is stale (e.g. =1) while cloud has already advanced (e.g. =3)
                // from earlier successful pushes — every subsequent push fails
                // with 0 rows and the user's input is silently dropped.
                //
                // For our single-writer-per-node pattern local and cloud track
                // each other (cloud's `version` is set verbatim from `stamped`
                // on each push), so `local.version - 1` is the correct OCC
                // expected value: it's what cloud was set to by the previous
                // push for this node. The fetch_state cache is kept around for
                // observability and as a sanity floor (`max` with the cached
                // value) for the rare case where apply_remote raced ahead.
                //
                // version == 1 means "first push for this node" — fall back to
                // None so the consumer uses `upsert_node` (no OCC) to create
                // the cloud row.
                let local_v = node.version;
                let cached = state.lock().await.get(&node_id).copied();
                let expected = if local_v <= 1 {
                    None
                } else {
                    let derived = local_v - 1;
                    Some(cached.map_or(derived, |c| c.max(derived)))
                };
                Ok(Some(FetchedStamped {
                    stamped: StampedNode::new(node, tags),
                    expected_cloud_version: expected,
                }))
            }
        };

        let apply_node_service = sync_service_local.clone();
        let apply_echo = echo.clone();
        let apply = move |change: RemoteChange| {
            let ns = apply_node_service.clone();
            let state = fetch_state_for_apply.clone();
            let echo = apply_echo.clone();
            async move {
                // Steady-state LIVE-SELECT path: log-and-continue on
                // apply failure. The Phase-3 replay path is the one
                // that uses the Result for cursor gating; here we
                // don't want a single failed change to tear down the
                // long-running subscription.
                let _ = apply_remote(&ns, &state, &echo, change).await;
                Ok(())
            }
        };

        let svc = CloudSyncService::new(CloudSyncConfig {
            db,
            echo: echo.clone(),
            domain_events,
            fetch_stamped,
            apply,
            cancel: cancel.clone(),
        });

        // Bridge svc status → gRPC status. Scoped to this iteration —
        // a Degraded transition cleanly tears down the bridge before
        // the next iteration's status channel starts emitting.
        let mut svc_status_rx = svc.subscribe_status();
        let bridge_status_tx = status_tx.clone();
        let bridge_cancel = cancel.clone();
        let bridge = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = bridge_cancel.cancelled() => return,
                    changed = svc_status_rx.changed() => {
                        if changed.is_err() { return; }
                        let s = svc_status_rx.borrow().clone();
                        let evt = sync_status_to_pb(&s);
                        let _ = bridge_status_tx.send(evt);
                    }
                }
            }
        });

        let _ = handles.auth_state_tx.send(AuthState::Authenticated);
        let svc_result = svc.run().await;
        bridge.abort();
        let uptime = iter_start.elapsed();

        if cancel.is_cancelled() {
            info!("orchestrator loop: cancelled mid-run");
            return;
        }

        // Bound the expected-version cache. Lossy but safe — the
        // map is informational; the next pull events re-populate the
        // hot keys. Clearing rather than evicting LRU keeps this
        // dependency-free.
        let cache_size = fetch_state.lock().await.len();
        if cache_size > FETCH_STATE_MAX {
            warn!(
                cache_size,
                cap = FETCH_STATE_MAX,
                "fetch_state cache exceeded cap — clearing (echo classification cold-starts; not a correctness regression)"
            );
            fetch_state.lock().await.clear();
        }

        match svc_result {
            Ok(()) => {
                // Clean Degraded transition. Skip the full
                // ReconnectFlow (refresh already happened at the top
                // of the next iteration) — just re-spawn svc with
                // backoff only if the iteration was short-lived.
                warn!(
                    uptime_secs = uptime.as_secs(),
                    "orchestrator loop: svc exited Degraded — reconnecting"
                );
                if uptime >= HEALTHY_UPTIME {
                    backoff = BACKOFF_BASE;
                } else {
                    wait_or_cancel(&cancel, backoff).await;
                    backoff = (backoff * 2).min(BACKOFF_CAP);
                }
            }
            Err(e) => {
                // Error path runs the full ReconnectFlow (refresh +
                // sweep + pull-replay stubs) so the audit log shows
                // where things stand.
                error!(error = %e, uptime_secs = uptime.as_secs(), "orchestrator loop: svc errored — running reconnect flow");
                let resume = run_reconnect_flow_and_decide(
                    &handles,
                    &config,
                    &node_service,
                    &sync_service_local,
                    &stamper,
                    &echo,
                    &fetch_state,
                    &status_tx,
                )
                .await;
                match resume {
                    ResumeSignal::Resume => {
                        info!("reconnect: Resume — re-spawning sync service");
                        if uptime >= HEALTHY_UPTIME {
                            backoff = BACKOFF_BASE;
                        } else {
                            wait_or_cancel(&cancel, backoff).await;
                            backoff = (backoff * 2).min(BACKOFF_CAP);
                        }
                    }
                    ResumeSignal::Hold { reason } => {
                        warn!(
                            reason = %reason,
                            backoff_secs = backoff.as_secs(),
                            "reconnect: Hold — backing off"
                        );
                        wait_or_cancel(&cancel, backoff).await;
                        backoff = (backoff * 2).min(BACKOFF_CAP);
                    }
                }
            }
        }
    }
}

/// Build the [`RefreshConfig`] for the proactive-refresh call at the
/// top of each iteration. Returns `None` on the dev-auth path
/// (no Worker URL recorded) — the orchestrator skips the refresh
/// step entirely rather than POST to an empty URL.
async fn build_refresh_config(handles: &OrchestratorHandles) -> Option<RefreshConfig> {
    let worker_url = handles.last_worker_url.lock().await.clone()?;
    Some(RefreshConfig::new(worker_url))
}

/// Build a fresh authenticated handle. `Surreal::clone` doesn't
/// carry session auth across clones, so each reconnect iteration
/// builds a new connection rather than reusing the previous one.
async fn authenticate_fresh(
    config: &ProConfig,
    access_token: &str,
) -> anyhow::Result<Surreal<Any>> {
    let db = any::connect(&config.cloud_endpoint)
        .await
        .with_context(|| format!("connect {}", config.cloud_endpoint))?;
    db.use_ns(&config.namespace)
        .use_db(&config.database)
        .await
        .context("use_ns/use_db")?;
    db.authenticate(access_token.to_string())
        .await
        .context("authenticate")?;
    Ok(db)
}

/// Run the post-error reconnect flow.
///
/// - **Phase 1 (reauth)** — proactive `refresh_if_due` already ran
///   at the top of the orchestrator loop; this closure reports
///   "no-op" so the flow proceeds.
/// - **Phase 2 (membership)** — empty delta until #58.
/// - **Phase 3 (pull replay)** — wired against
///   [`nodespace_sync::pull::replay_since_cursor`]. Reads the
///   persisted `last_sync_cursor` from `SyncStateManager`, queries
///   cloud for missed events, dispatches each through `apply_remote`
///   on the sync-tagged NodeService, advances the cursor.
/// - **Phase 4 (sweep)** — wired against the local `NodeService` +
///   `AccessTagStamper` and a freshly-authenticated `CloudWriter`.
///   Builds the three closures from [`crate::sweep`].
/// - **Phase 5 (resume / hold)** — taken from `flow.run().await`.
#[allow(clippy::too_many_arguments)]
async fn run_reconnect_flow_and_decide(
    handles: &OrchestratorHandles,
    config: &ProConfig,
    node_service: &Arc<NodeService>,
    sync_service_local: &Arc<NodeService>,
    stamper: &Arc<AccessTagStamper>,
    echo: &Arc<EchoGuard>,
    fetch_state: &Arc<Mutex<HashMap<String, i64>>>,
    status_tx: &watch::Sender<SyncStatusEvent>,
) -> ResumeSignal {
    // Build a fresh authenticated cloud handle for the sweep's
    // push_one closure AND the pull-replay query. Extra round-trip
    // per Degraded transition, but Degraded is rare and the
    // alternative (sharing the svc handle) would require
    // restructuring the loop.
    //
    // Share via `Arc<CloudWriter>` — the writer owns the
    // authenticated `Surreal<Any>` handle and pull-replay reads via
    // `writer.db()`. `Surreal::clone()` produces a fresh
    // *unauthenticated* session (see `authenticate_fresh` doc), so we
    // must never `.clone()` the inner handle — always share by Arc.
    let writer_handle: Option<Arc<CloudWriter>> = match handles.token_store.current().await {
        Some(token) => match authenticate_fresh(config, &token.access_token).await {
            Ok(db) => Some(Arc::new(CloudWriter::new(db, echo.clone()))),
            Err(e) => {
                warn!(error = %e, "reconnect: failed to build reconnect cloud handle — phases 3/4 will no-op");
                None
            }
        },
        None => {
            debug!("reconnect: no token — phases 3/4 skipped");
            None
        }
    };

    // Closures captured per-flow-run. Each takes its borrows from
    // the surrounding scope; the sweep machinery (`ReconciliationSweep`)
    // calls them in sequence.
    let sweep_node_service = node_service.clone();
    let sweep_stamper = stamper.clone();
    let sweep_fetch_state = fetch_state.clone();
    let sweep_writer = writer_handle.clone();
    let sweep_node_service_for_topo = node_service.clone();
    let sweep_node_service_for_list = node_service.clone();

    // Pull-replay captures. Shares the authenticated handle with the
    // sweep via `Arc<CloudWriter>` — replay calls `writer.db()` to
    // get a `&Surreal<Any>` that still carries the original session
    // auth (per `authenticate_fresh` doc, the handle must not be
    // cloned, only shared).
    let replay_writer = writer_handle.clone();
    let replay_state = handles.sync_state.clone();
    let replay_apply_ns = sync_service_local.clone();
    let replay_fetch_state = fetch_state.clone();
    let replay_echo = echo.clone();

    let flow = ReconnectFlow {
        state: handles.sync_state.clone(),
        reauth: || async { Ok::<bool, anyhow::Error>(false) },
        pull_replay: move || async move {
            // Without a writer (no token or auth failed above) the
            // replay is a no-op.
            let Some(writer) = replay_writer else {
                return Ok(0_usize);
            };
            run_pull_replay(
                replay_state,
                writer,
                replay_apply_ns,
                replay_fetch_state,
                replay_echo,
            )
            .await
        },
        sweep: move || async move {
            // Without a CloudWriter (no token or auth failed above)
            // the sweep is a no-op. Surface via the empty report so
            // the orchestrator's Hold/Resume decision stays
            // unaffected and the next iteration's retry path runs.
            let Some(writer) = sweep_writer else {
                return Ok(SweepReport::default());
            };
            run_sweep_with_real_closures(
                handles_for_sweep_state(handles),
                sweep_node_service_for_list,
                sweep_node_service_for_topo,
                sweep_node_service,
                sweep_stamper,
                writer,
                sweep_fetch_state,
            )
            .await
        },
        membership: MembershipDelta::default(),
    };

    match flow.run().await {
        Ok(report) => report.resume,
        Err(e) => {
            let reason = format!("reconnect flow errored: {e}");
            error!(error = %e, "reconnect flow errored");
            let _ = status_tx.send(SyncStatusEvent {
                state: PbState::Error as i32,
                detail: reason.clone(),
            });
            ResumeSignal::Hold { reason }
        }
    }
}

/// Clone the sync-state out of `OrchestratorHandles` for the sweep
/// closure to consume. Extracted so the closure body stays small.
fn handles_for_sweep_state(handles: &OrchestratorHandles) -> Arc<Mutex<SyncStateManager>> {
    handles.sync_state.clone()
}

/// Build and run a [`ReconciliationSweep`] with the three real
/// closures bound to NodeService + CloudWriter.
#[allow(clippy::too_many_arguments)]
/// Drive the pull replay: query cloud for events with
/// `sync_seq > last_sync_cursor`, dispatch each through
/// `apply_remote` on the sync-tagged NodeService, advance the
/// stored cursor to the highest seen `sync_seq`.
///
/// Returns the count of dispatched changes so the
/// [`ReconnectFlow::pull_replay`] closure can surface it in the
/// reconnect report.
///
/// ## Pending-confirmations
///
/// `SyncStateManager::pending_confirmations` is logged but not acted
/// on here. Those entries are PUSH-side artifacts (writes we
/// couldn't confirm at cloud's RTT) and the Phase 4 sweep
/// re-enumerates them naturally via `find_unsynced_nodes`. A future
/// "probe + decide retry vs. accept" implementation lives outside
/// this MVP — tracked as a follow-up.
async fn run_pull_replay(
    state: Arc<Mutex<SyncStateManager>>,
    writer: Arc<CloudWriter>,
    apply_ns: Arc<NodeService>,
    apply_state: Arc<Mutex<HashMap<String, i64>>>,
    echo: Arc<EchoGuard>,
) -> anyhow::Result<usize> {
    let cursor = state.lock().await.last_sync_cursor();
    let pending_count = state.lock().await.pending_confirmations().len();
    if pending_count > 0 {
        // Bumped from debug! to info! so the gap stays observable
        // until the probe-and-decide follow-up lands (see #66 PR
        // description).
        info!(
            pending_count,
            "pull replay: pending_confirmations seen — sweep will re-enumerate via find_unsynced_nodes"
        );
    }

    let (changes, report) = nodespace_sync::pull::replay_since_cursor(writer.db(), cursor).await?;

    // Apply changes in order, tracking the highest sync_seq we've
    // *successfully* applied. On the first failure we stop, log, and
    // refuse to advance the cursor past the failing seq — otherwise
    // the next replay won't pick the failed row up and we'd have a
    // silent state gap. Subsequent reconnects re-run replay from the
    // same cursor, so the failed row gets another chance.
    let mut applied_up_to: Option<u64> = cursor;
    let mut applied = 0usize;
    for change in changes {
        let change_seq = change.sync_seq();
        if let Err(e) = apply_remote(&apply_ns, &apply_state, &echo, change).await {
            warn!(
                error = %e,
                change_seq = ?change_seq,
                applied,
                "pull replay: apply failed — halting cursor advance until next replay"
            );
            break;
        }
        applied += 1;
        if let Some(seq) = change_seq {
            applied_up_to = Some(match applied_up_to {
                Some(prev) => prev.max(seq),
                None => seq,
            });
        }
    }

    // Advance to whichever is higher: the successful application
    // ceiling, or the report's max (covers the no-rows case, where
    // `applied_up_to` stayed at `cursor`).
    let new_cursor_candidate = match (applied_up_to, report.max_cursor) {
        (Some(applied), Some(reported)) if applied >= reported => Some(applied),
        (Some(applied), None) => Some(applied),
        (None, reported) => reported,
        (Some(applied), Some(_)) => Some(applied),
    };
    if let Some(new_cursor) = new_cursor_candidate {
        if cursor.map(|c| new_cursor > c).unwrap_or(true) {
            state.lock().await.set_sync_cursor(new_cursor);
            debug!(new_cursor, applied, "pull replay: advanced sync cursor");
        }
    }

    Ok(applied)
}

async fn run_sweep_with_real_closures(
    state: Arc<Mutex<SyncStateManager>>,
    ns_for_list: Arc<NodeService>,
    ns_for_topo: Arc<NodeService>,
    ns_for_push: Arc<NodeService>,
    stamper: Arc<AccessTagStamper>,
    writer: Arc<CloudWriter>,
    fetch_state: Arc<Mutex<HashMap<String, i64>>>,
) -> anyhow::Result<SweepReport> {
    use nodespace_sync::reconnect::sweep::ReconciliationSweep;
    let sweep = ReconciliationSweep {
        state,
        list_local_versions: || crate::sweep::list_local_versions(&ns_for_list),
        topological_sort: |ids| crate::sweep::topological_sort(&ns_for_topo, ids),
        push_one: |id: String| {
            let writer = writer.clone();
            let ns = ns_for_push.clone();
            let stamper = stamper.clone();
            let fetch_state = fetch_state.clone();
            async move { crate::sweep::push_one(&ns, &stamper, &writer, &fetch_state, &id).await }
        },
    };
    sweep.run().await
}

async fn wait_or_cancel(cancel: &CancellationToken, dur: Duration) {
    tokio::select! {
        _ = cancel.cancelled() => {},
        _ = tokio::time::sleep(dur) => {},
    }
}

/// Apply a pulled `RemoteChange` to the local DB via the
/// sync-tagged `NodeService`. Mirrors the helper from the archived
/// `pro-app::apply_remote`.
///
/// Returns `Err` for fatal node Upsert/Delete failures so the
/// pull-replay caller can refuse to advance its cursor past a
/// missing-state gap. Relationship apply failures are logged-only
/// (their dedupe relies on the writer's probe-before-RELATE
/// idempotency, and replay currently selects from `node` only).
async fn apply_remote(
    ns: &Arc<NodeService>,
    state: &Arc<Mutex<HashMap<String, i64>>>,
    echo: &Arc<EchoGuard>,
    change: RemoteChange,
) -> anyhow::Result<()> {
    match change {
        RemoteChange::Upsert {
            node,
            cloud_version,
        } => {
            let core = node.to_core_node();
            let id = core.id.clone();
            // Upsert with try-get-then-branch + one fallback on the
            // narrow race window between `get_node` and the
            // subsequent write. `get_node` can return None while
            // another path (e.g. the date-page auto-create on
            // window mount) creates the row before our create_node
            // runs, causing a duplicate-id failure. Conversely, an
            // intermittent get_node-returns-Some on a row that
            // wasn't actually there makes update_node fail with
            // NodeNotFound. One retry covers either race.
            if let Err(e) = apply_node_upsert(ns, &id, &core, cloud_version).await {
                error!(node_id = %id, error = %e, "apply_remote: write failed");
                return Err(anyhow::anyhow!("apply_remote upsert {id}: {e}"));
            }
            state.lock().await.insert(id.clone(), cloud_version);
            let v = cloud_version.max(0) as u64;
            echo.record_local_write(&id, v);
        }
        RemoteChange::Delete { id, cloud_version } => {
            let existing = ns.get_node(&id).await.ok().flatten();
            if let Some(node) = existing {
                if let Err(e) = ns.delete_node(&id, node.version).await {
                    error!(node_id = %id, error = %e, "apply_remote: delete failed");
                    return Err(anyhow::anyhow!("apply_remote delete {id}: {e}"));
                }
            }
            state.lock().await.remove(&id);
            let v = cloud_version.max(0) as u64;
            echo.record_local_write(&id, v);
        }
        RemoteChange::RelationshipUpsert { rel } => {
            // Cloud->local relationship apply (issue #46). Dispatch
            // on `rel_type` to the appropriate NodeService method.
            //
            // **Echo suppression on the local re-broadcast.** This
            // `ns` is `sync_service_local` (built in `spawn_orchestrator`
            // via `node_service.with_client("sync-service")`), so the
            // `RelationshipCreated` / `RelationshipUpdated` event the
            // `create_parent_edge` / `create_mention` call below
            // emits on the local broadcast channel carries
            // `source_client_id = Some("sync-service")`. The push
            // consumer's L1 origin gate
            // (`SYNC_SERVICE_CLIENT_ID == "sync-service"`) skips
            // events that came from us — so the cloud-pulled
            // relationship doesn't loop back through the push side.
            // This is the load-bearing mechanism; the writer's
            // probe-before-RELATE idempotency is a defense-in-depth
            // second line but should never need to fire for an own
            // echo.
            let from = rel.from_key();
            let to = rel.to_key();
            match rel.rel_type.as_str() {
                "has_child" => {
                    // Compute an explicit `insert_after` hint pointing at
                    // the parent's current last child. Without this, the
                    // pull-side passes `None` and `move_node` interprets
                    // that as "insert at beginning" — receive-side bug
                    // for nodespace-sync#77: bob's view of a child alice
                    // just created landed at the *top* of the parent's
                    // children list instead of where alice placed it.
                    //
                    // The cloud `relationship` row carries no `order`
                    // field today (sync's `CloudWriter.relate_nodes`
                    // writes only `rel_type`), so the receiving side has
                    // no canonical ordering to mirror. Append-at-end is
                    // the right pragmatic default: it preserves causal
                    // order (the row arrived later than its siblings)
                    // and keeps every legitimate `None = insert at
                    // beginning` use case in `nodespace-core`
                    // unaffected. Core's `create_parent_edge` keeps its
                    // `None` semantic intact for the outliner's
                    // Enter-at-position-0 UX.
                    //
                    // Errors from `get_children` are logged-and-swallowed
                    // — without a hint we fall back to None, which is
                    // strictly worse but still better than aborting the
                    // entire pull replay. The reconciliation sweep
                    // catches any positional drift.
                    let insert_after = match ns.get_children(&from).await {
                        Ok(children) => {
                            // Exclude the child being inserted from the
                            // "last sibling" computation. When `to` is
                            // already the last child (common for the
                            // writer's own relationship echo round-tripping
                            // through cloud), `children.last()` would
                            // otherwise return `to` itself and
                            // `create_parent_edge` would try to insert the
                            // child after itself — a self-reference that
                            // spins in `insert_after_sibling_id` position
                            // verification (20-attempt retry loop) before
                            // bailing out.
                            children
                                .iter()
                                .filter(|c| c.id != to)
                                .last()
                                .map(|c| c.id.clone())
                        }
                        Err(e) => {
                            warn!(
                                parent = %from,
                                error = %e,
                                "apply_remote: get_children failed; passing None hint (sibling may land at beginning of parent's list)"
                            );
                            None
                        }
                    };
                    let mut last_err = None;
                    for attempt in 0..6 {
                        match ns
                            .create_parent_edge(&to, &from, insert_after.as_deref())
                            .await
                        {
                            Ok(()) => {
                                last_err = None;
                                break;
                            }
                            Err(e) => {
                                // Node and relationship LIVE streams are
                                // independent — a has_child notification can
                                // beat the parent / child node Upsert. Retry
                                // briefly so the node row has time to land,
                                // then give up (a reconciliation sweep will
                                // repair persistent gaps).
                                let msg = e.to_string();
                                let retriable = msg.contains("Node not found")
                                    || msg.contains("Parent node not found")
                                    || msg.contains("Child node not found");
                                if !retriable || attempt == 5 {
                                    last_err = Some(e);
                                    break;
                                }
                                tokio::time::sleep(std::time::Duration::from_millis(
                                    50 * (attempt as u64 + 1),
                                ))
                                .await;
                            }
                        }
                    }
                    if let Some(e) = last_err {
                        error!(
                            from = %from,
                            to = %to,
                            error = %e,
                            "apply_remote: create_parent_edge failed after retries"
                        );
                    }
                }
                "mentions" => {
                    if let Err(e) = ns.create_mention(&from, &to).await {
                        error!(
                            from = %from,
                            to = %to,
                            error = %e,
                            "apply_remote: create_mention failed"
                        );
                    }
                }
                other => {
                    // member_of and custom relationship types aren't
                    // wired to a single NodeService method —
                    // collection membership flows through
                    // CollectionService, custom types depend on the
                    // schema plugin. Leave a breadcrumb for the
                    // follow-up that fans these out.
                    debug!(
                        rel_type = %other,
                        from = %from,
                        to = %to,
                        "apply_remote: relationship type not yet routed"
                    );
                }
            }
        }
        RemoteChange::RelationshipDelete { rel } => {
            let from = rel.from_key();
            let to = rel.to_key();
            match rel.rel_type.as_str() {
                "mentions" => {
                    if let Err(e) = ns.delete_mention(&from, &to).await {
                        error!(
                            from = %from,
                            to = %to,
                            error = %e,
                            "apply_remote: delete_mention failed"
                        );
                    }
                }
                "has_child" => {
                    // No direct delete_parent_edge — undeleting a
                    // parent edge means re-parenting via move_node.
                    // The demo path doesn't exercise edge deletion;
                    // wire this when needed.
                    debug!(
                        from = %from,
                        to = %to,
                        "apply_remote: has_child delete not yet wired (follow-up)"
                    );
                }
                other => {
                    debug!(
                        rel_type = %other,
                        from = %from,
                        to = %to,
                        "apply_remote: relationship delete type not yet routed"
                    );
                }
            }
        }
    }
    Ok(())
}

/// Apply a node Upsert with a single retry on the narrow race window
/// between `get_node` and the subsequent write. Uses typed
/// `NodeServiceError` variant matching for the retry decision so the
/// path doesn't depend on upstream error-message wording.
///
/// Semantics:
/// * `get_node` returns `Some(existing)`: try `update_node`. If it
///   fails with `NodeNotFound` (row was deleted or `get_node`
///   returned a stale cached value), fall back to `create_node`.
/// * `get_node` returns `None`: try `create_node`. If it fails with
///   anything that we can recognise as "the row exists now" — see the
///   `is_already_exists_error` helper — re-fetch and `update_node`.
///
/// "Already exists" still requires inspecting the error text because
/// `NodeServiceError` has no typed variant for it today; the error
/// surfaces as `QueryFailed` wrapping the SurrealDB message. The
/// helper isolates that string match so future upstream cleanup
/// (typed `AlreadyExists` variant) is a one-line swap.
async fn apply_node_upsert(
    ns: &Arc<NodeService>,
    id: &str,
    core: &nodespace_core::Node,
    cloud_version: i64,
) -> Result<(), NodeServiceError> {
    let update = || NodeUpdate {
        content: Some(core.content.clone()),
        ..Default::default()
    };
    match ns.get_node(id).await.ok().flatten() {
        Some(existing) => {
            // NodeService::get_node synthesises a *virtual* date node for
            // YYYY-MM-DD ids that haven't been persisted yet — content
            // mirrors the id, version=1. If we let that match the stale-echo
            // gate below the date page would never get written to local DB
            // and any has_child relationship landing on it would fail with
            // "Parent node not found". Detect the virtual marker and treat
            // it as "row absent" for the gate.
            let is_virtual_date =
                existing.node_type == "date" && existing.content == existing.id;

            // Stale-echo gate: if local has already reached or passed the
            // incoming cloud version, this notification is a round-trip of
            // our own push (Layer 2 echo cache missed it under burst or
            // out-of-order delivery) or a re-delivery from cloud. Applying
            // it would re-bump local's version while leaving the content
            // unchanged, desynchronising the frontend's OCC expected-version
            // and causing the next user keystroke to fail. Short-circuit.
            if !is_virtual_date && existing.version >= cloud_version {
                tracing::debug!(
                    node_id = %id,
                    local_version = existing.version,
                    cloud_version,
                    "apply_remote: skip stale/echo upsert (local already at/beyond cloud version)"
                );
                return Ok(());
            }
            match ns.update_node(id, existing.version, update()).await {
                Ok(_) => Ok(()),
                Err(e) if is_node_not_found_error(&e) => {
                    // Two cases collapse here:
                    //   (a) Row vanished between get + update — typed `NodeNotFound`.
                    //   (b) `NodeService::get_node` returned a virtual date-page row
                    //       (date ids `YYYY-MM-DD` are synthesized when not yet
                    //       persisted), so `update_node` then hits the store layer
                    //       and surfaces the raw `anyhow!("Node not found: …")` as
                    //       a `QueryFailed`. Both resolve by creating the row.
                    ns.create_node(core.clone()).await.map(|_| ())
                }
                Err(e) => Err(e),
            }
        }
        None => match ns.create_node(core.clone()).await {
            Ok(_) => Ok(()),
            Err(e) if is_already_exists_error(&e) => {
                // Another path created the row between our get + create.
                // Re-fetch and apply as an update.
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

/// `NodeServiceError::QueryFailed` is the only path the upstream
/// surfaces an "already exists" duplicate-id failure through (the
/// inner SurrealDB error is wrapped textually). To keep the
/// retry from firing on *other* `QueryFailed` shapes that happen to
/// mention "already exists" somewhere in the message (future
/// SurrealDB errors, certain RELATE failures, index-uniqueness
/// violations), require **both** the distinctive `"Database record"`
/// prefix and the `"already exists"` suffix the SurrealDB
/// duplicate-id error uses. Log when a match fires so unexpected
/// hits surface in production.
///
/// TODO: swap for a typed `NodeServiceError::AlreadyExists { id }`
/// if upstream adds one.
fn is_already_exists_error(e: &NodeServiceError) -> bool {
    let NodeServiceError::QueryFailed(msg) = e else {
        return false;
    };
    let matched = msg.contains("Database record") && msg.contains("already exists");
    if matched {
        debug!(error = %msg, "apply_remote: matched duplicate-id retry path");
    }
    matched
}

/// True when the error means "the row this `update_node` targeted does
/// not exist in the store." Two shapes collapse to the same retry:
///
/// 1. Typed `NodeServiceError::NodeNotFound { .. }` — raised when the
///    NodeService layer detected the missing row directly.
/// 2. `QueryFailed(msg)` where `msg` starts with `"Node not found:"` —
///    raised by `SurrealStore::update_node`, which fetches the row at
///    the store level (no virtual-date fallback) and bubbles up the
///    `anyhow!("Node not found: {id}")` through `query_failed(...)`.
///    Shape 2 fires every time `NodeService::get_node` returned a
///    *virtual* date-page node (`YYYY-MM-DD` ids are synthesized when
///    not persisted) and we then attempted an update.
///
/// TODO: collapse shape 2 into shape 1 if upstream maps the store-level
/// `anyhow!("Node not found")` to typed `NodeNotFound` at the
/// NodeService boundary.
fn is_node_not_found_error(e: &NodeServiceError) -> bool {
    if matches!(e, NodeServiceError::NodeNotFound { .. }) {
        return true;
    }
    let NodeServiceError::QueryFailed(msg) = e else {
        return false;
    };
    let matched = msg.starts_with("Node not found:");
    if matched {
        debug!(error = %msg, "apply_remote: matched node-missing retry path");
    }
    matched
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
    }
}

/// Boot-time auto-signin path. Skips PKCE and uses dev-auth directly
/// against the cloud SurrealDB. Used by the two-daemon smoke that
/// can't open a browser. Gated behind the `dev-auth` feature on
/// `nodespace-sync` so a production Pro build cannot ship this.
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
            detail: "auto-signin: dev-auth".into(),
        });

        // Run dev-auth signup/signin to obtain the access token. The
        // orchestrator loop builds its own authenticated handle per
        // iteration — we just capture the token here and hand it off
        // via TokenStore.
        let setup_db = any::connect(&self.config.cloud_endpoint)
            .await
            .with_context(|| format!("connect {}", self.config.cloud_endpoint))?;
        setup_db
            .use_ns(&self.config.namespace)
            .use_db(&self.config.database)
            .await?;
        let owner_tag = format!("{}:owner", self.config.collection);
        let email = format!("{}@local", self.config.user_id);
        let token = signup_or_signin(
            &setup_db,
            &DevAuthConfig {
                email,
                password: "p1".into(),
                held_tags: vec![owner_tag],
                access: "user_access".into(),
                namespace: self.config.namespace.clone(),
                database: self.config.database.clone(),
            },
        )
        .await
        .context("dev-auth signin")?;
        drop(setup_db);

        // Dev-auth issues a SurrealDB-signed JWT with no Worker
        // refresh path. Pin a generous expires_at so the
        // orchestrator's `refresh_if_due` no-ops for the demo's
        // lifetime; if the underlying SurrealDB session actually
        // expires, the next svc.run() fails and the loop falls into
        // its Hold + backoff path rather than spinning.
        self.handles
            .token_store
            .set(TokenEntry {
                access_token: token.access.as_insecure_token().to_string(),
                refresh_token: token
                    .refresh
                    .as_ref()
                    .map(|r| r.as_insecure_token().to_string()),
                expires_at: Utc::now() + ChronoDuration::hours(24),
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
        let attempt_id = uuid::Uuid::new_v4().to_string();
        info!(attempt = %attempt_id, worker = %worker_url, "InitiateOAuth: starting");

        let status_tx = self.status_tx.clone();
        let node_service = self.node_service.clone();
        let config = self.config.clone();
        let cancel = self.cancel.clone();
        let handles = self.handles();

        tokio::spawn(async move {
            let _ = status_tx.send(SyncStatusEvent {
                state: PbState::Authenticating as i32,
                detail: format!("opening browser to {worker_url}"),
            });

            let pkce = Pkce {
                worker_url: worker_url.clone(),
                user_hint,
                timeout: Duration::from_secs(300),
            };
            let outcome = match pkce.run().await {
                Ok(o) => o,
                Err(e) => {
                    error!(error = %e, "PKCE failed");
                    let _ = status_tx.send(SyncStatusEvent {
                        state: PbState::Error as i32,
                        detail: format!("PKCE failed: {e}"),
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
            let _ = handles.auth_state_tx.send(AuthState::Authenticated);

            // Authentication itself now lives inside the orchestrator
            // loop — each iteration calls `authenticate_fresh` with
            // the current TokenStore entry. That makes reconnect
            // automatically pick up refreshed JWTs without a separate
            // re-auth surface here.
            let _ = status_tx.send(SyncStatusEvent {
                state: PbState::Connecting as i32,
                detail: format!("orchestrator: connecting to {}", config.cloud_endpoint),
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

        // The personal owner tag the migration stamps onto every row.
        // Matches the format `AccessTagStamper` uses on the push side
        // (`user:<user-id>`), so post-migration writes don't need to
        // re-stamp.
        let user_tag = format!("user:{}", self.config.user_id);
        info!(
            user_tag = %user_tag,
            collection = %collection,
            "InitiateMigration: starting"
        );

        let (tx, rx) = mpsc::channel::<MigrationEvent>(32);
        let plan = MigrationPlan::new(
            MigrationConfig {
                user_tag: user_tag.clone(),
            },
            tx,
        );
        let db = self.local_db.clone();

        // Run the plan in the background; events flow over the mpsc
        // channel into the gRPC stream below. If the plan itself
        // errors (network, query failure), we surface a final
        // ERROR-phase event so the client sees the failure rather
        // than the stream just closing.
        let plan_handle = tokio::spawn(async move {
            match plan.run(&db).await {
                Ok(v) if v.is_clean() => Ok(()),
                Ok(v) => Err(anyhow!(
                    "verification failed: {} nodes + {} embeddings missing tag",
                    v.nodes_missing_tag,
                    v.embeddings_missing_tag
                )),
                Err(e) => Err(e),
            }
        });

        // Bridge MigrationEvent → MigrationProgressEvent. Done in a
        // spawned task so we can return the stream synchronously.
        let (out_tx, out_rx) = mpsc::channel::<Result<MigrationProgressEvent, Status>>(32);
        tokio::spawn(async move {
            let mut rx = rx;
            while let Some(ev) = rx.recv().await {
                let pb = migration_event_to_pb(&ev);
                if out_tx.send(Ok(pb)).await.is_err() {
                    // Client dropped the stream.
                    return;
                }
            }
            // Plan task finished; surface a terminal error if it
            // produced one and we haven't already sent an ERROR-phase
            // event from the plan itself (verify branch).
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
        let stream = WatchStream::new(self.status_rx.clone()).map(Ok);
        Ok(Response::new(Box::pin(stream)))
    }

    /// **Current scope (this PR): session-liveness check only.**
    ///
    /// Invokes [`refresh_if_due`] against the [`TokenStore`] and
    /// returns success if the token is fresh (or was just refreshed),
    /// `Status::unauthenticated` if re-sign-in is needed,
    /// `Status::unavailable` on transient failures (debounced
    /// internally by [`RefreshGate`]).
    ///
    /// **Planned scope** (lands with the reconnect-loop integration
    /// in #57's stack): the same call will also trigger a
    /// reconciliation sweep + pull replay, giving the desktop a
    /// full force-sync surface. Until then the name is a slight
    /// misnomer — the RPC checks auth health, doesn't actually drive
    /// a sync round-trip.
    async fn trigger_sync(
        &self,
        _req: Request<TriggerSyncRequest>,
    ) -> Result<Response<TriggerSyncResponse>, Status> {
        let worker_url = self.last_worker_url.lock().await.clone().ok_or_else(|| {
            Status::failed_precondition("TriggerSync: no sign-in has happened yet")
        })?;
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
            Ok(RefreshOutcome::Skipped) => {
                debug!("TriggerSync: token still fresh, no-op");
                Ok(Response::new(TriggerSyncResponse {}))
            }
            Ok(RefreshOutcome::ReauthRequired) => Err(Status::unauthenticated(
                "TriggerSync: refresh failed — InitiateOAuth required",
            )),
            Err(e) => Err(Status::unavailable(format!(
                "TriggerSync: refresh transient failure: {e}"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    //! Tests for the auth-failure → backoff path in the orchestrator
    //! loop (#69). Three focused tests rather than one heavyweight
    //! integration test:
    //!
    //! 1. `authenticate_fresh` returns `Err` on an unreachable cloud
    //!    endpoint (the source of the failure the loop has to
    //!    handle).
    //! 2. `wait_or_cancel` honors a pre-cancelled token immediately
    //!    (no spin even if the timer is long).
    //! 3. Full orchestrator loop with bad endpoint enters the
    //!    backoff path (verified via status_rx → Error) and exits
    //!    cleanly on cancellation — covers the "no tight spin /
    //!    honors cancellation" invariant from the issue's
    //!    acceptance criteria.
    //!
    //! The third test brings up a real `SurrealStore` + `NodeService`
    //! against a tempdir. Slow-ish (~0.5s on first run) but the only
    //! way to exercise the loop's wiring end-to-end. The two helper
    //! unit tests stay lightweight so a regression in either
    //! component fails in isolation rather than via the slower
    //! integration test.
    use super::*;
    use nodespace_core::SurrealStore;
    use std::time::Instant;
    use tempfile::TempDir;

    fn make_test_config() -> ProConfig {
        ProConfig {
            // Port 1 is well-known unassigned; the OS refuses the
            // connect. Used by every test below that needs a
            // guaranteed-to-fail endpoint.
            cloud_endpoint: "ws://127.0.0.1:1".into(),
            namespace: "test".into(),
            database: "test".into(),
            user_id: "alice".into(),
            collection: "col:demo".into(),
        }
    }

    #[tokio::test]
    async fn authenticate_fresh_returns_err_on_unreachable_endpoint() {
        let config = make_test_config();
        // Outer 30s timeout covers the SurrealDB SDK's own connect
        // timeout (currently ~5s but the SDK doesn't expose it as
        // configurable) plus a generous margin for slow CI runners.
        // We're not asserting *how fast* it fails — only that it
        // does fail, not hang indefinitely.
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            authenticate_fresh(&config, "fake-jwt"),
        )
        .await
        .expect("authenticate_fresh should complete on a connection refusal within 30s");
        assert!(
            result.is_err(),
            "authenticate_fresh on unreachable endpoint must return Err"
        );
    }

    #[tokio::test]
    async fn wait_or_cancel_returns_immediately_on_cancellation() {
        let cancel = CancellationToken::new();
        cancel.cancel();
        let start = Instant::now();
        // 60s timer — would tank the test if cancel didn't short-circuit.
        wait_or_cancel(&cancel, std::time::Duration::from_secs(60)).await;
        let elapsed = start.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(100),
            "wait_or_cancel should short-circuit on pre-cancelled token, elapsed = {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn wait_or_cancel_sleeps_when_not_cancelled() {
        let cancel = CancellationToken::new();
        let start = Instant::now();
        wait_or_cancel(&cancel, std::time::Duration::from_millis(50)).await;
        let elapsed = start.elapsed();
        // Lower bound: did sleep at least as long as requested.
        // Upper bound catches a regression that sleeps far longer
        // than requested.
        assert!(
            elapsed >= std::time::Duration::from_millis(40),
            "wait_or_cancel should sleep the requested duration, elapsed = {elapsed:?}"
        );
        assert!(
            elapsed < std::time::Duration::from_millis(500),
            "wait_or_cancel should not sleep much past the requested duration, elapsed = {elapsed:?}"
        );
    }

    /// Full-loop integration test for the auth-failure path. Brings up
    /// `SurrealStore` + `NodeService` in a tempdir, points the
    /// orchestrator at an unreachable cloud endpoint, waits for the
    /// loop to publish the Error status that the auth-failure branch
    /// emits, then cancels and asserts clean shutdown.
    ///
    /// Asserting via status_rx (rather than a fixed sleep) means the
    /// test fails fast and unambiguously if the loop takes a
    /// different path — e.g. silently short-circuits to "no token"
    /// because the TokenStore was misconfigured.
    #[tokio::test]
    async fn orchestrator_loop_exits_cleanly_on_cancel_with_bad_endpoint() {
        let tempdir = TempDir::new().expect("tempdir");
        let db_path = tempdir.path().join("local-db");
        let state_path = tempdir.path().join("sync-state.json");

        // `NodeService::new` upstream takes `&mut Arc<SurrealStore>`
        // (verified against nodespace-core 6c6225a3). The local
        // binding must be `mut` for the borrow, even though we
        // never actually mutate the Arc ourselves.
        let mut store = Arc::new(SurrealStore::new(db_path).await.expect("SurrealStore::new"));
        let node_service = Arc::new(
            NodeService::new(&mut store)
                .await
                .expect("NodeService::new"),
        );
        let sync_state = Arc::new(Mutex::new(
            SyncStateManager::load(state_path).expect("SyncStateManager::load"),
        ));

        // Populate TokenStore so the no-token wait-loop doesn't fire
        // (we want the auth-failure path, not the no-token one).
        let token_store = TokenStore::new();
        token_store
            .set(TokenEntry {
                access_token: "fake-jwt".into(),
                refresh_token: None,
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;

        let (auth_state_tx, _auth_state_rx) = watch::channel(AuthState::Authenticated);
        let (status_tx, mut status_rx) = watch::channel(SyncStatusEvent {
            state: PbState::Disconnected as i32,
            detail: "test boot".into(),
        });

        let handles = OrchestratorHandles {
            token_store,
            auth_state_tx,
            last_worker_url: Arc::new(Mutex::new(None)),
            refresh_lock: Arc::new(Mutex::new(RefreshGate::default())),
            sync_state,
        };

        let cancel = CancellationToken::new();
        let config = make_test_config();

        let stamper = Arc::new(AccessTagStamper::new(SyncStampConfig {
            user_tag: format!("user:{}", config.user_id),
            default_collection_tags: vec![config.collection.clone()],
        }));
        let sync_service_local: Arc<NodeService> =
            Arc::new(node_service.with_client("sync-service"));
        let echo = Arc::new(EchoGuard::new());
        let fetch_state: Arc<Mutex<HashMap<String, i64>>> = Arc::new(Mutex::new(HashMap::new()));

        let cancel_for_loop = cancel.clone();
        let loop_handle = tokio::spawn(run_orchestrator_loop(OrchestratorContext {
            handles,
            node_service,
            sync_service_local,
            stamper,
            echo,
            fetch_state,
            config,
            status_tx,
            cancel: cancel_for_loop,
        }));

        // Wait for the loop to enter the auth-failure backoff branch.
        // The branch sends `PbState::Error` on status_tx (added in
        // this PR — see `run_orchestrator_loop`). Polling status_rx
        // is more deterministic than a fixed sleep: it passes as
        // soon as the loop reaches the right code path, and fails
        // fast (within the 30s timeout) if the loop takes any other
        // path. 30s is generous because authenticate_fresh's
        // connect timeout dominates the wall-clock here.
        let observed_error = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            loop {
                if status_rx.borrow().state == PbState::Error as i32 {
                    return;
                }
                status_rx.changed().await.expect("status_tx closed");
            }
        })
        .await;
        assert!(
            observed_error.is_ok(),
            "orchestrator loop never published Error status — auth-failure backoff branch not entered within 30s"
        );

        // Cancel and confirm clean exit. The cancellation must
        // interrupt the backoff sleep (via `wait_or_cancel`) and the
        // loop returns. If it doesn't, the timeout below trips and
        // the test fails — which is the "no tight spin / honors
        // cancellation" invariant from #69.
        cancel.cancel();
        let exit = tokio::time::timeout(std::time::Duration::from_secs(3), loop_handle).await;
        assert!(
            exit.is_ok(),
            "orchestrator loop should exit within 3s of cancellation"
        );
        let join_result = exit.unwrap();
        assert!(
            join_result.is_ok(),
            "orchestrator loop task must not panic; got {join_result:?}"
        );
    }
}
