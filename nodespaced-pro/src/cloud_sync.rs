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
use nodespace_sync::push::{AccessTagStamper, StampedNode, SyncStampConfig};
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
    status_tx: watch::Sender<SyncStatusEvent>,
    status_rx: watch::Receiver<SyncStatusEvent>,
}

impl CloudSyncSvc {
    pub fn new(
        config: ProConfig,
        node_service: Arc<NodeService>,
        local_db: Arc<Surreal<Any>>,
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
}

/// Build the orchestrator config, spawn the run loop, and start the
/// status-bridge task. Reused by both `InitiateOAuth` and the
/// `--auto-signin` boot path.
pub async fn spawn_orchestrator(
    db: Surreal<Any>,
    node_service: Arc<NodeService>,
    config: &ProConfig,
    status_tx: watch::Sender<SyncStatusEvent>,
    cancel: CancellationToken,
) -> anyhow::Result<()> {
    // Subscribe to the local broadcast BEFORE building the sync
    // service so no events fired during init are lost.
    let domain_events = node_service.subscribe_to_events();

    let stamper = Arc::new(AccessTagStamper::new(SyncStampConfig {
        user_tag: format!("user:{}", config.user_id),
        default_collection_tags: vec![config.collection.clone()],
    }));

    // Apply-side NodeService is tagged `sync-service` so the L1
    // echo gate suppresses the resulting domain event from being
    // re-pushed.
    let sync_service_local: Arc<NodeService> = Arc::new(node_service.with_client("sync-service"));
    let echo = Arc::new(EchoGuard::new());

    let fetch_node_service = node_service.clone();
    let fetch_stamper = stamper.clone();
    let fetch_state: Arc<Mutex<HashMap<String, i64>>> = Arc::new(Mutex::new(HashMap::new()));
    let fetch_state_for_apply = fetch_state.clone();

    let fetch_stamped = move |node_id: String| {
        let ns = fetch_node_service.clone();
        let st = fetch_stamper.clone();
        let state = fetch_state.clone();
        async move {
            let Some(node) = ns
                .get_node(&node_id)
                .await
                .map_err(|e| anyhow!(e.to_string()))?
            else {
                return Ok::<_, anyhow::Error>(None);
            };
            let tags = st.tags_for(&node).map_err(|e| anyhow!(e.to_string()))?;
            let expected = state.lock().await.get(&node_id).copied();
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
            apply_remote(&ns, &state, &echo, change).await;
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

    // Bridge orchestrator status → our gRPC-facing watch channel.
    let mut svc_status_rx = svc.subscribe_status();
    let bridge_cancel = cancel.clone();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = bridge_cancel.cancelled() => return,
                changed = svc_status_rx.changed() => {
                    if changed.is_err() { return; }
                    let s = svc_status_rx.borrow().clone();
                    let evt = sync_status_to_pb(&s);
                    let _ = status_tx.send(evt);
                }
            }
        }
    });

    tokio::spawn(async move {
        match svc.run().await {
            Ok(()) => info!("orchestrator exited cleanly"),
            Err(e) => error!(error = %e, "orchestrator returned error"),
        }
    });

    Ok(())
}

/// Apply a pulled `RemoteChange` to the local DB via the
/// sync-tagged `NodeService`. Mirrors the helper from the archived
/// `pro-app::apply_remote`.
async fn apply_remote(
    ns: &Arc<NodeService>,
    state: &Arc<Mutex<HashMap<String, i64>>>,
    echo: &Arc<EchoGuard>,
    change: RemoteChange,
) {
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
            let outcome = apply_node_upsert(ns, &id, &core).await;
            if let Err(e) = outcome {
                error!(node_id = %id, error = %e, "apply_remote: write failed");
                return;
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
                    return;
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
                    if let Err(e) = ns.create_parent_edge(&to, &from, None).await {
                        // `create_parent_edge` is idempotent at the
                        // store level (insert-or-update on the
                        // unique edge); a NotFound on either node is
                        // the only common failure here. Either way,
                        // log and continue — a follow-up
                        // reconciliation sweep can repair gaps.
                        error!(
                            from = %from,
                            to = %to,
                            error = %e,
                            "apply_remote: create_parent_edge failed"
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
) -> Result<(), NodeServiceError> {
    let update = || NodeUpdate {
        content: Some(core.content.clone()),
        ..Default::default()
    };
    match ns.get_node(id).await.ok().flatten() {
        Some(existing) => match ns.update_node(id, existing.version, update()).await {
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
        },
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
}

impl AutoSignin {
    pub async fn run(self) -> anyhow::Result<()> {
        let _ = self.status_tx.send(SyncStatusEvent {
            state: PbState::Authenticating as i32,
            detail: "auto-signin: dev-auth".into(),
        });

        let db = any::connect(&self.config.cloud_endpoint)
            .await
            .with_context(|| format!("connect {}", self.config.cloud_endpoint))?;
        db.use_ns(&self.config.namespace)
            .use_db(&self.config.database)
            .await?;
        let owner_tag = format!("{}:owner", self.config.collection);
        let email = format!("{}@local", self.config.user_id);
        let _tok = signup_or_signin(
            &db,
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

        spawn_orchestrator(
            db,
            self.node_service,
            &self.config,
            self.status_tx,
            self.cancel,
        )
        .await?;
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
        let token_store = self.token_store.clone();
        let auth_state_tx = self.auth_state_tx.clone();
        let last_worker_url = self.last_worker_url.clone();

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

            // Persist auth material BEFORE authenticate so even if
            // authenticate fails (transport blip), trigger_sync can
            // still surface meaningful state to the desktop. `clone()`
            // the JWT because `db.authenticate` consumes it.
            let access_token = outcome.jwt.clone();
            let expires_in_secs = outcome.expires_in.unwrap_or(3600).max(60);
            let entry = TokenEntry {
                access_token: access_token.clone(),
                refresh_token: outcome.refresh_token,
                expires_at: Utc::now() + ChronoDuration::seconds(expires_in_secs),
            };
            token_store.set(entry).await;
            *last_worker_url.lock().await = Some(worker_url.clone());
            let _ = auth_state_tx.send(AuthState::Authenticated);

            let _ = status_tx.send(SyncStatusEvent {
                state: PbState::Connecting as i32,
                detail: format!("authenticating against {}", config.cloud_endpoint),
            });

            let auth_result = (async {
                let db = any::connect(&config.cloud_endpoint)
                    .await
                    .with_context(|| format!("connect {}", config.cloud_endpoint))?;
                db.use_ns(&config.namespace)
                    .use_db(&config.database)
                    .await?;
                db.authenticate(access_token).await?;
                anyhow::Ok(db)
            })
            .await;

            match auth_result {
                Ok(db) => {
                    if let Err(e) =
                        spawn_orchestrator(db, node_service, &config, status_tx.clone(), cancel)
                            .await
                    {
                        warn!(error = %e, "orchestrator spawn failed");
                        let _ = status_tx.send(SyncStatusEvent {
                            state: PbState::Error as i32,
                            detail: format!("orchestrator spawn failed: {e}"),
                        });
                    }
                }
                Err(e) => {
                    error!(error = %e, "cloud authenticate failed");
                    let _ = status_tx.send(SyncStatusEvent {
                        state: PbState::Error as i32,
                        detail: format!("cloud authenticate failed: {e}"),
                    });
                }
            }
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
