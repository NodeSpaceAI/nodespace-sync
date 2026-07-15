//! `nodespaced-pro` — Pro-tier daemon binary.
//!
//! ## Composition
//!
//! - `SqliteStore` at `--db-path` (default `$HOME/.nodespace/daemon-pro-db`)
//! - `nodespace_core::NodeService` over the store
//! - gRPC `nodespace.v1.NodeService` via `nodespace_daemon::NodeServiceImpl`,
//!   with background embedding generation when the NLP model is present (#180)
//! - gRPC `nodespace.pro.v1.CloudSyncService` via this crate's
//!   [`cloud_sync::CloudSyncSvc`]
//!
//! ## Transport (ADR-033)
//!
//! Binds a Unix Domain Socket so the Tauri desktop app's standard
//! `GrpcClient::connect()` path can dial it the same way it dials the
//! community `nodespaced`. The path resolution order is:
//!
//!   1. `--socket` flag if explicit
//!   2. `NODESPACED_SOCKET` env var
//!   3. `~/.nodespace/daemon-<user_id>.sock` (per-user, so the
//!      two-window dev harness can run two daemons on the same
//!      machine without colliding)
//!
//! The desktop app sets `NODESPACED_SOCKET` per window to point at
//! the matching daemon socket. ADR-033's production default
//! (`~/.nodespace/daemon.sock`) is what's used when only one daemon
//! runs on the machine — the per-user fallback is purely a dev
//! convenience.
//!
//! ## Sign-in paths
//!
//! - **PKCE** (production): UI calls `InitiateOAuth`, browser opens
//!   against the cloud-worker, daemon exchanges code for JWT, then
//!   spawns the `nodespace_sync::CloudSyncService` orchestrator on
//!   the authenticated handle.
//! - **`--auto-signin`** (dev/test only): the daemon signs in at boot via the
//!   Supabase Auth password grant ([`nodespace_sync::auth::supabase::sign_in_password`])
//!   and starts the orchestrator without a browser — used by the two-daemon
//!   propagation smoke.

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result};
use clap::Parser;
use nodespace_agent::acp::context_assembly::GraphContextAssembler;
use nodespace_agent::pty::PtySessionManager;
use nodespace_core::services::{
    EmbeddingProcessor, EmbeddingScheduler, NodeAccessor, NodeEmbeddingService,
};
use nodespace_core::{NodeService as CoreNodeService, SqliteStore};
use nodespace_daemon::services::embeddings_service::EmbeddingReady;
// #209 (ADR-043): build the base gRPC router from the shared `build_base_router`
// factory — the single source of truth for which community services a NodeSpace
// daemon registers — then chain the Pro-only CloudSyncService. This replaces the
// hand-maintained `.add_service()` list that silently drifted from the community
// daemon (#207's missing Import/Settings/AgentSession/LocalAgent services were
// exactly that drift; EmbeddingsService was missing too). Adding a field to
// `BaseServices` now fails this crate's build until it provides the impl.
use nodespace_daemon::{
    build_base_router, AgentSessionHandler, BaseServices, DatabaseManager, DatabaseServiceImpl,
    EmbeddingsServiceImpl, ImportServiceImpl, LocalAgentServiceImpl, NodeServiceImpl,
    SettingsServiceImpl, SharedContext,
};
use tokio::net::UnixListener;
use tokio::sync::RwLock;
use tokio_stream::wrappers::UnixListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use tracing::{error, info, warn};

mod auth;
mod cloud_sync;

/// Generated proto types for `nodespace.pro.v1`.
pub mod pb {
    tonic::include_proto!("nodespace.pro.v1");
}

use cloud_sync::{AutoSignin, CloudSyncSvc, ProConfig};
use pb::cloud_sync_service_server::CloudSyncServiceServer;

#[derive(Parser, Debug, Clone)]
#[command(name = "nodespaced-pro", about = "NodeSpace Pro-tier daemon")]
struct Args {
    /// Unix Domain Socket path. Honors `NODESPACED_SOCKET` env var.
    /// Defaults to `~/.nodespace/daemon-<user_id>.sock` so the
    /// two-window dev harness can run multiple daemons without
    /// colliding on `~/.nodespace/daemon.sock`.
    #[arg(long, env = "NODESPACED_SOCKET")]
    socket: Option<PathBuf>,

    /// Local SurrealKV path. Two-daemon demo uses different paths so
    /// the two daemons don't race on the single-writer lock.
    #[arg(long, env = "NODESPACED_DB_PATH")]
    db_path: Option<PathBuf>,

    /// Supabase project URL, e.g. `https://abc.supabase.co`. No default — an
    /// unconfigured daemon must not silently point at a hardcoded live project
    /// (matches `anon_key`/`email`/`password`).
    #[arg(long, env = "NODESPACED_PRO_SUPABASE_URL", default_value = "")]
    supabase_url: String,

    /// Supabase anon/publishable key (the `apikey`).
    #[arg(long, env = "NODESPACED_PRO_ANON_KEY", default_value = "")]
    anon_key: String,

    /// Tenant schema this database syncs to. Defaults to the public NodeSpace
    /// workspace: a fresh, unbound database seeds its binding from this value
    /// (ADR-053 per-database cloud sync), so most installs sync to the public
    /// tenant with no configuration. Private tenants (e.g. internal deployments)
    /// are selected by passing this explicitly; dev/test harnesses override it.
    #[arg(long, env = "NODESPACED_PRO_SCHEMA", default_value = "tenant_public")]
    schema: String,

    /// User identity — drives per-user socket/state paths. Two daemons MUST use
    /// distinct values.
    #[arg(long, env = "NODESPACED_PRO_USER_ID", default_value = "default")]
    user_id: String,

    /// Default collection the daemon's new nodes join (atomic node+`member_of`
    /// target). Two daemons MUST share one to see each other's nodes.
    #[arg(
        long,
        env = "NODESPACED_PRO_COLLECTION",
        default_value = "c0000000-0000-0000-0000-000000000001"
    )]
    collection: String,

    /// Supabase Auth email for `--auto-signin` (dev/test password grant).
    #[arg(long, env = "NODESPACED_PRO_EMAIL", default_value = "")]
    email: String,

    // The `--auto-signin` password and pre-acquired access-token JWT are read
    // from the environment only (NODESPACED_PRO_PASSWORD / NODESPACED_PRO_ACCESS_TOKEN),
    // never as CLI flags: process argv is visible to other local users via `ps`,
    // so a secret passed as `--password`/`--access-token` would leak. See where
    // `ProConfig` is built below.
    /// Skip the PKCE flow and bring up the sync orchestrator at boot via the
    /// Supabase password grant. Dev/test only.
    #[arg(long, env = "NODESPACED_PRO_AUTO_SIGNIN", default_value_t = false)]
    auto_signin: bool,

    /// DEV/TEST ONLY: serve gRPC on this TCP address (e.g. `[::1]:50071`) instead
    /// of the UDS, for the headless two-daemon smoke / CI. A TCP listener has no
    /// socket-permission boundary — the OS socket mode is the entire local
    /// authorization boundary (ADR-052) — so this flag and its listener are
    /// compiled out of release builds entirely; a release binary rejects the flag
    /// and can only ever serve the UDS.
    #[cfg(debug_assertions)]
    #[arg(long, env = "NODESPACED_ADDR")]
    grpc_addr: Option<String>,
}

fn resolve_db_path(args: &Args) -> Result<PathBuf> {
    if let Some(p) = args.db_path.clone() {
        return Ok(p);
    }
    let home = std::env::var("HOME").context("HOME unset and --db-path not provided")?;
    Ok(PathBuf::from(home).join(".nodespace").join("daemon-pro-db"))
}

/// The cloud tenant a database syncs to: a persisted per-database binding wins over
/// the CLI/env tenant; when there is no binding, the CLI/env tenant is used (and
/// seeded as the binding by the caller). ADR-053 per-database cloud sync.
fn effective_tenant(
    bound: Option<(String, String)>,
    cli_schema: &str,
    cli_collection: &str,
) -> (String, String) {
    bound.unwrap_or_else(|| (cli_schema.to_string(), cli_collection.to_string()))
}

fn resolve_socket_path(args: &Args) -> Result<PathBuf> {
    if let Some(p) = args.socket.clone() {
        return Ok(p);
    }
    let home = std::env::var("HOME").context("HOME unset and --socket not provided")?;
    // Refuse path separators in `--user-id` so we can't synthesize a
    // socket path that escapes `~/.nodespace/` — alpha-num plus dashes is the
    // expected shape; reject anything that looks like a path.
    if args.user_id.contains('/') || args.user_id.contains("..") || args.user_id.is_empty() {
        anyhow::bail!(
            "invalid --user-id {:?}: must not contain '/', '..', or be empty",
            args.user_id
        );
    }
    // Per-user so two daemons on the same machine (two-window dev
    // harness) don't collide on `~/.nodespace/daemon.sock`. The
    // production default (single daemon, single socket) would
    // override via the env var or flag.
    Ok(PathBuf::from(home)
        .join(".nodespace")
        .join(format!("daemon-{}.sock", args.user_id)))
}

/// Returns `true` if `path` exists and is a Unix domain socket.
/// Used before unlinking so we never delete a regular file at the
/// configured socket path (typo, env-var leak, etc.).
#[cfg(unix)]
fn is_unix_socket(path: &std::path::Path) -> bool {
    use std::os::unix::fs::FileTypeExt;
    match std::fs::symlink_metadata(path) {
        Ok(meta) => meta.file_type().is_socket(),
        Err(_) => false,
    }
}

/// Restrict a path to owner-only access, independent of the ambient umask. The
/// daemon's UDS carries the full community gRPC surface plus `CloudSyncService`
/// (node CRUD, membership, sync control), so a group/other-accessible socket
/// would let any local user drive this user's graph and act under their cloud
/// identity (ADR-052: the socket mode is the local authorization boundary).
/// Applied to the socket (`0o600`) before serving and to the containing
/// `~/.nodespace` directory (`0o700`).
async fn restrict_to_owner(path: &std::path::Path, mode: u32) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
        .await
        .with_context(|| format!("chmod {mode:o} {}", path.display()))
}

#[tokio::main]
async fn main() -> Result<()> {
    // surrealdb (ring) + reqwest (aws-lc-rs) + tokio-tungstenite (ring) all link
    // rustls 0.23, leaving its process-level CryptoProvider ambiguous — Supabase
    // TLS (Realtime + PostgREST) would panic on first use. Install one first.
    let _ = rustls::crypto::ring::default_provider().install_default();

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    // Early-exit flags handled before clap parsing (which requires the normal
    // runtime args) so the installer postinstall can query the binary cheaply
    // without spinning up the daemon. nodespaced-pro is always the Pro edition;
    // the community `nodespaced` returns "community" from the same flag, which is
    // how a Community .pkg's postinstall detects (and warns before overwriting) a
    // Pro install — and vice-versa (#210).
    let raw_args: Vec<String> = std::env::args().collect();
    if raw_args.iter().any(|a| a == "--edition") {
        println!("pro");
        return Ok(());
    }
    if raw_args.iter().any(|a| a == "--version") {
        println!("{}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }

    let args = Args::parse();
    let db_path = resolve_db_path(&args)?;
    let socket_path = resolve_socket_path(&args)?;
    if let Some(parent) = db_path.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .with_context(|| format!("create db parent dir {}", parent.display()))?;
    }
    if let Some(parent) = socket_path.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .with_context(|| format!("create socket parent dir {}", parent.display()))?;
        // Tighten ~/.nodespace to owner-only, independent of umask (ADR-052) —
        // it also holds the local DB, daemon config, and session artifacts.
        restrict_to_owner(parent, 0o700).await?;
    }
    // Remove a stale socket from a previous run. UnixListener::bind
    // refuses to bind if the file already exists. Guarded by a
    // type check: only unlink if the existing path is actually a
    // Unix domain socket, never a regular file pointed at by a
    // typo / env-var leak / another tool.
    if socket_path.exists() {
        if !is_unix_socket(&socket_path) {
            anyhow::bail!(
                "refusing to bind: {} exists and is not a Unix socket",
                socket_path.display()
            );
        }
        tokio::fs::remove_file(&socket_path)
            .await
            .with_context(|| format!("remove stale socket {}", socket_path.display()))?;
    }
    info!(
        socket = %socket_path.display(),
        db = %db_path.display(),
        supabase = %args.supabase_url,
        schema = %args.schema,
        user = %args.user_id,
        collection = %args.collection,
        auto_signin = args.auto_signin,
        "nodespaced-pro: starting"
    );

    // --- Local services ---------------------------------------------
    let mut store = Arc::new(
        SqliteStore::new(db_path.clone())
            .await
            .context("init SqliteStore")?,
    );
    let node_service = Arc::new(
        CoreNodeService::new(&mut store)
            .await
            .context("init NodeService")?,
    );

    let cancel = CancellationToken::new();

    // Embedding generation (#180): mirror the community daemon. A background task
    // loads the NLP model (if present) and wires the EmbeddingProcessor so node
    // edits generate root embeddings LOCALLY. Embeddings are never replicated to
    // the cloud (ADR-045); each device regenerates them from synced node content.
    // Absent model → stays disabled (warned, non-fatal).
    let embedding_state: Arc<RwLock<Option<EmbeddingReady>>> = Arc::new(RwLock::new(None));
    // #207: a separate handle holding just `Arc<NodeEmbeddingService>` once the
    // model loads — what LocalAgentService and the agent-session GraphContextAssembler
    // consume (None until loaded; both degrade gracefully). Populated by the
    // background load task alongside `embedding_state`, mirroring the community daemon.
    let embedding_svc_state: Arc<RwLock<Option<Arc<NodeEmbeddingService>>>> =
        Arc::new(RwLock::new(None));
    // Process-global embedding scheduler (ADR-053: per-database compute scoping).
    // The Pro daemon serves a single database, so it never contends — but core's
    // NodeServiceImpl / EmbeddingProcessor require the shared handle. The sole
    // database never defers, so no active-database signal is needed here.
    let scheduler = Arc::new(EmbeddingScheduler::new());

    let node_service_grpc = NodeServiceImpl::new(
        node_service.clone(),
        embedding_state.clone(),
        scheduler.clone(),
    );

    // #209: register EmbeddingsService too (the community daemon does; the old
    // manual Pro wiring omitted it). The service reads from `embedding_state`, so
    // it's registered up front whenever a model file exists and answers once the
    // background load below populates the state. No model file → `None`, and
    // `build_base_router` skips the service (semantic search disabled), exactly as
    // in the community daemon.
    let embeddings = match resolve_model_path() {
        Some(model_path) => {
            let state = embedding_state.clone();
            let svc_state = embedding_svc_state.clone();
            let store_for_emb = store.clone();
            let ns_for_emb = node_service.clone();
            let scheduler_for_emb = scheduler.clone();
            let load_cancel = cancel.clone();
            tokio::spawn(async move {
                load_embedding_model_bg(
                    model_path,
                    store_for_emb,
                    ns_for_emb,
                    state,
                    svc_state,
                    scheduler_for_emb,
                    load_cancel,
                )
                .await;
            });
            Some(EmbeddingsServiceImpl::new(
                node_service.clone(),
                embedding_state.clone(),
            ))
        }
        None => None,
    };

    // Resolve the cloud tenant this database is bound to (ADR-053 per-database cloud
    // sync). A persisted binding on the DatabaseSettingsNode wins; when the database
    // is unbound, fall back to the CLI/env tenant and seed it as the binding so later
    // runs read it back. The CLI/env tenant is a seed, not the runtime source — the
    // tenant resolved at sign-in takes its place once that lands. An empty tenant is
    // left unbound (no cloud sync target yet).
    let bound_tenant = match node_service.get_bound_tenant().await {
        Ok(bound) => bound,
        Err(e) => {
            warn!(error = %e, "failed to read bound cloud tenant; using CLI/env config");
            None
        }
    };
    if bound_tenant.is_none() && !args.schema.is_empty() && !args.collection.is_empty() {
        match node_service
            .set_bound_tenant(&args.schema, &args.collection)
            .await
        {
            Ok(()) => info!(
                schema = %args.schema,
                collection = %args.collection,
                "seeded cloud tenant binding from CLI/env config"
            ),
            Err(e) => warn!(
                error = %e,
                "failed to seed cloud tenant binding; using CLI/env config for this run"
            ),
        }
    }
    let (schema, collection) = effective_tenant(bound_tenant, &args.schema, &args.collection);
    info!(schema = %schema, collection = %collection, "effective cloud tenant");

    // --- Pro services -----------------------------------------------
    let pro_config = ProConfig {
        base_url: args.supabase_url.clone(),
        anon_key: args.anon_key.clone(),
        schema,
        collection,
        user_id: args.user_id.clone(),
        email: args.email.clone(),
        // Secrets are env-only (no CLI argv — `ps`-visible to other local users).
        password: std::env::var("NODESPACED_PRO_PASSWORD").unwrap_or_default(),
        access_token: std::env::var("NODESPACED_PRO_ACCESS_TOKEN").unwrap_or_default(),
    };
    // File-backed per-user sync state — the reconnect-replay cursor (T9/T10).
    let sync_state_path = cloud_sync::sync_state_path(&pro_config.user_id)?;
    if let Some(parent) = sync_state_path.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .with_context(|| format!("create sync-state parent dir {}", parent.display()))?;
    }
    let sync_state = Arc::new(tokio::sync::Mutex::new(
        nodespace_sync::state::SyncStateManager::load(sync_state_path)
            .context("load sync state")?,
    ));
    // #96/#123: if the DB was reset/replaced without also clearing this state file,
    // a stale advanced cursor would skip rows the fresh DB never received. Stamp the
    // DB identity (its file creation time) and drop both cursors when it changes —
    // makes "wipe DB + state together" load-bearing instead of conventional.
    let db_epoch = std::fs::metadata(&db_path)
        .and_then(|m| m.created().or_else(|_| m.modified()))
        .map(|t| format!("{t:?}"))
        .unwrap_or_else(|_| "unknown".to_string());
    {
        let mut st = sync_state.lock().await;
        if st.reset_cursors_if_db_changed(&db_epoch) {
            tracing::warn!(
                "sync state: local DB changed identity (reset without clearing state) — \
                 cursors reset so the reconnect sweep re-pulls from the start"
            );
        }
        st.save()
            .context("persist sync state after DB-epoch check")?;
    }

    let cloud_sync = CloudSyncSvc::new(
        pro_config.clone(),
        node_service.clone(),
        sync_state,
        cancel.clone(),
    );
    let status_tx_for_auto = cloud_sync.status_tx_handle();

    // One-time cleanup of any legacy #154 plaintext session file (superseded by
    // keychain storage, #199 S2) — runs whichever launch path follows.
    auth::session::purge_legacy_file(&pro_config.user_id);

    // --- Optional auto-signin (dev/test), else resume a persisted session ----
    if args.auto_signin {
        // `--auto-signin` is dev/test only and stands in for explicit operator consent
        // to sync this database, so opt it in here. The GUI never takes this path — it
        // flips `sync_enabled` via the first-Pro consent modal's EnableSync at consent
        // time, after sign-in. Without one of those the push sweep refuses to upload the
        // local graph (defense in depth), so seeding it here keeps the headless smokes
        // working.
        if let Err(e) = node_service.set_sync_enabled(true).await {
            warn!(error = %e, "auto-signin: enabling sync failed");
        }
        let auto = AutoSignin {
            config: pro_config,
            node_service: node_service.clone(),
            status_tx: status_tx_for_auto,
            cancel: cancel.clone(),
            handles: cloud_sync.handles(),
        };
        tokio::spawn(async move {
            if let Err(e) = auto.run().await {
                error!(error = %e, "auto-signin failed");
            }
        });
    } else if let Some(sess) = auth::session::load(
        &auth::keychain::KeychainStore::new(&pro_config.schema),
        &pro_config.user_id,
    ) {
        // #154 + #199 S3: resume without the pill. Seed the saved refresh token
        // into the bus (already-expired so the proactive-refresh step mints a fresh
        // JWT on the first tick) and start sync — no sign-in UI. A revoked/expired
        // token simply fails the refresh → falls back to the normal sign-in wait.
        info!("resuming persisted Pro session — refreshing without sign-in");
        let handles = cloud_sync.handles();
        cloud_sync::seed_resumed_session(&handles, sess).await;
        cloud_sync::spawn_orchestrator(
            handles,
            node_service.clone(),
            pro_config.clone(),
            status_tx_for_auto,
            cancel.clone(),
        );
    }

    // --- Base community service impls (#209) ------------------------
    // Construct the community service impls the shared `build_base_router` factory
    // expects in `BaseServices` (NodeService + Embeddings built above; the rest
    // here). The impls live in the pinned `nodespace-core` rev; the factory owns
    // the actual `.add_service` registration so Pro stays in lock-step with
    // community (the #207 Unimplemented bug came from hand-maintaining this list).
    let import_svc = ImportServiceImpl::new(node_service.clone());
    let settings_svc = SettingsServiceImpl::with_default_path()
        .map_err(|e| anyhow::anyhow!("init SettingsService: {e}"))?;
    // Same daemon config path the community assembly uses (`~/.nodespace/daemon.toml`),
    // so the Pro daemon's LocalAgentService reads/writes the same model config.
    let daemon_config_path = {
        let home = std::env::var("HOME").unwrap_or_else(|_| ".".to_string());
        PathBuf::from(home).join(".nodespace").join("daemon.toml")
    };
    let local_agent = LocalAgentServiceImpl::new(
        node_service.clone(),
        embedding_svc_state.clone(),
        daemon_config_path,
    );
    local_agent.start_event_watcher();

    let pty_manager = Arc::new(PtySessionManager::new());

    // ADR-053: the community `DatabaseService` is part of `BaseServices`, so the
    // Pro daemon must provide it. The Pro daemon serves a single database wired to
    // cloud sync and installs no per-request routing layer, so this registry
    // manager is a truthful view of that one active database — `List` reports it
    // as the default. Serving multiple local databases under one cloud-sync
    // session is deferred (undefined tenant mapping), so the manager is never
    // routed through; its build context is inert (no model, never opened).
    let (_db_model_tx, db_model_rx) = tokio::sync::watch::channel(None);
    let database_manager = Arc::new(
        DatabaseManager::load(
            DatabaseManager::default_registry_path()?,
            SharedContext {
                pty_manager: pty_manager.clone(),
                model: db_model_rx,
                has_model: false,
                scheduler: scheduler.clone(),
            },
        )
        .await?,
    );
    database_manager
        .ensure_default_registered("Default".to_string(), db_path.clone())
        .await?;

    let assembler = Arc::new(GraphContextAssembler::new(
        node_service.clone(),
        embedding_svc_state.clone(),
    ));
    let capture_config_path = {
        let home = std::env::var("HOME").unwrap_or_default();
        PathBuf::from(home).join(".nodespace").join("daemon.toml")
    };
    let agent_session = AgentSessionHandler::new(
        pty_manager,
        assembler,
        node_service.clone(),
        capture_config_path,
    );

    // --- gRPC bind: TCP (dev/test) or UDS (production, ADR-033) ------
    let shutdown_cancel = cancel.clone();
    let shutdown = async move {
        shutdown_signal().await;
        shutdown_cancel.cancel();
    };
    // #209: all base (community) services come from `build_base_router`; the Pro
    // daemon only chains its own CloudSyncService on top. `BaseServices` is the
    // contract — a new community service added to it breaks this build until wired,
    // so Pro can no longer silently fall behind community (the #207 bug class).
    let base_services = BaseServices {
        node_service: node_service_grpc,
        agent_session,
        import: import_svc,
        settings: settings_svc,
        local_agent,
        embeddings,
        database: DatabaseServiceImpl::new(database_manager),
    };
    let router = build_base_router(Server::builder(), base_services)
        .add_service(CloudSyncServiceServer::new(cloud_sync));
    // The TCP dev/test surface (`--grpc-addr`) has no socket-permission boundary
    // (ADR-052 T7), so it exists only in debug builds: in release the `grpc_addr`
    // field is absent from `Args`, this resolves to `None`, and the daemon can
    // only serve the UDS below.
    #[cfg(debug_assertions)]
    let dev_tcp_addr = args.grpc_addr.clone();
    #[cfg(not(debug_assertions))]
    let dev_tcp_addr: Option<String> = None;
    if let Some(addr) = dev_tcp_addr {
        let sock: std::net::SocketAddr = addr
            .parse()
            .with_context(|| format!("invalid --grpc-addr {addr:?}"))?;
        info!(%sock, "gRPC: serving base community services + CloudSyncService on TCP (dev/test)");
        router
            .serve_with_shutdown(sock, shutdown)
            .await
            .context("tonic server (tcp)")?;
    } else {
        let listener = UnixListener::bind(&socket_path)
            .with_context(|| format!("bind unix socket {}", socket_path.display()))?;
        // Force 0o600 regardless of the ambient umask, before the server accepts
        // any connection. A world-readable socket is a full local-privilege
        // escalation into this user's graph and cloud identity (ADR-052).
        restrict_to_owner(&socket_path, 0o600).await?;
        info!(
            socket = %socket_path.display(),
            "gRPC: serving base community services + CloudSyncService on UDS"
        );
        router
            .serve_with_incoming_shutdown(UnixListenerStream::new(listener), shutdown)
            .await
            .context("tonic server")?;
    }

    // Release the GPU/NLP context before exit (#180), mirroring the community
    // daemon's drain protocol: drop the processor task first, then the engine.
    drain_gpu(embedding_state).await;

    // Don't unlink the socket on shutdown. The inode lingers but the
    // next startup's bind-time check (`is_unix_socket` → remove)
    // cleans it up. Removing here would race a supervisor restart
    // that brings up a new daemon between our `serve_with_…`
    // returning and this line firing: the new daemon's
    // `UnixListener::bind` would succeed, then we'd unlink its
    // socket out from under it.

    info!("nodespaced-pro: shutdown complete");
    Ok(())
}

/// Resolve the NLP model path without loading it (#180). `NODESPACED_MODEL_PATH`
/// overrides the default `~/.nodespace/models/nomic-embed-text-v1.5.Q8_0.gguf`.
/// Returns `None` (semantic search disabled) when the file is absent.
fn resolve_model_path() -> Option<PathBuf> {
    let p = if let Ok(custom) = std::env::var("NODESPACED_MODEL_PATH") {
        PathBuf::from(custom)
    } else {
        let home = std::env::var("HOME").ok()?;
        PathBuf::from(home)
            .join(".nodespace")
            .join("models")
            .join("nomic-embed-text-v1.5.Q8_0.gguf")
    };
    if !p.exists() {
        info!(path = %p.display(), "NLP model not found — embedding generation disabled");
        return None;
    }
    Some(p)
}

/// Background task (#180): load the NLP model and wire the `EmbeddingProcessor`
/// so node edits generate root embeddings locally. Non-fatal — logs and leaves
/// `state` `None` if anything fails, so the daemon keeps working without
/// generation.
async fn load_embedding_model_bg(
    model_path: PathBuf,
    store: Arc<SqliteStore>,
    node_service: Arc<CoreNodeService>,
    state: Arc<RwLock<Option<EmbeddingReady>>>,
    // #207: also publish the bare embedding-service handle for LocalAgentService +
    // the agent-session GraphContextAssembler, mirroring the community daemon.
    svc_state: Arc<RwLock<Option<Arc<NodeEmbeddingService>>>>,
    scheduler: Arc<EmbeddingScheduler>,
    cancel: CancellationToken,
) {
    use nodespace_nlp_engine::{EmbeddingConfig, EmbeddingService};

    info!(path = %model_path.display(), "Loading embedding model in background");
    let config = EmbeddingConfig {
        model_path: Some(model_path),
        ..Default::default()
    };

    // `new` + `initialize` are synchronous CPU/IO-bound (~6-8s) — keep them off a
    // tokio worker thread.
    let nlp = match tokio::task::spawn_blocking(move || {
        let mut svc = EmbeddingService::new(config)?;
        svc.initialize()?;
        Ok::<_, nodespace_nlp_engine::EmbeddingError>(svc)
    })
    .await
    {
        Ok(Ok(svc)) => Arc::new(svc),
        Ok(Err(e)) => {
            tracing::warn!(error = %e, "Failed to load NLP model — embedding generation disabled");
            return;
        }
        Err(e) => {
            tracing::warn!(error = %e, "NLP model load task panicked — embedding generation disabled");
            return;
        }
    };

    let node_accessor: Arc<dyn NodeAccessor> = Arc::new((*node_service).clone());
    let behaviors = node_service.behaviors().clone();
    let embedding_service = Arc::new(NodeEmbeddingService::new(
        nlp,
        store,
        node_accessor,
        behaviors,
    ));

    // The Pro daemon serves a single database, so its registry id is empty (matching
    // NodeServiceImpl's default) and the sole database never defers behind another.
    let processor = match EmbeddingProcessor::new(
        embedding_service.clone(),
        scheduler,
        String::new(),
    ) {
        Ok(p) => Arc::new(p),
        Err(e) => {
            tracing::warn!(error = %e, "Failed to init EmbeddingProcessor — embedding generation disabled");
            return;
        }
    };

    // If shutdown landed during the ~6-8s load, don't activate — otherwise we'd
    // store an `EmbeddingReady` after `drain_gpu` already ran (saw `None`), and
    // its GPU context would never be released.
    if cancel.is_cancelled() {
        info!("shutdown during model load — skipping embedding activation");
        return;
    }

    // Wire wake-on-change, then process anything that went stale during the load.
    node_service.set_embedding_waker(processor.waker());
    processor.wake();

    // #207: publish the bare service handle for LocalAgent / agent-session context
    // assembly (clone before `embedding_service` moves into EmbeddingReady).
    *svc_state.write().await = Some(embedding_service.clone());
    *state.write().await = Some(EmbeddingReady {
        embedding_service,
        processor,
    });
    info!("Embedding model loaded — local generation active");
}

/// GPU drain (#180): drop the processor (shuts down its background task), then
/// release the NLP engine's GPU context. No-op if generation never came up.
async fn drain_gpu(state: Arc<RwLock<Option<EmbeddingReady>>>) {
    if let Some(ready) = state.write().await.take() {
        drop(ready.processor);
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        ready.embedding_service.nlp_engine().release_gpu_context();
        info!("NLP/GPU context released");
    }
}

#[cfg(unix)]
async fn shutdown_signal() {
    use tokio::signal::unix::{signal, SignalKind};
    let mut term = signal(SignalKind::terminate()).expect("install SIGTERM");
    let mut intr = signal(SignalKind::interrupt()).expect("install SIGINT");
    tokio::select! {
        _ = term.recv() => info!("SIGTERM received"),
        _ = intr.recv() => info!("SIGINT received"),
    }
}

#[cfg(not(unix))]
async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
    info!("Ctrl-C received");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn effective_tenant_prefers_the_persisted_binding() {
        let bound = Some(("tenant_demo".to_string(), "coll-a".to_string()));
        assert_eq!(
            effective_tenant(bound, "tenant_cli", "coll-cli"),
            ("tenant_demo".to_string(), "coll-a".to_string()),
            "a persisted binding must win over the CLI/env tenant"
        );
    }

    #[test]
    fn effective_tenant_falls_back_to_cli_when_unbound() {
        assert_eq!(
            effective_tenant(None, "tenant_cli", "coll-cli"),
            ("tenant_cli".to_string(), "coll-cli".to_string()),
            "an unbound database falls back to the CLI/env tenant"
        );
    }

    use std::os::unix::fs::PermissionsExt;

    fn mode_of(path: &std::path::Path) -> u32 {
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    // The UDS is the local authorization boundary (ADR-052): after bind it must
    // be 0o600 no matter what mode the ambient umask left it — assert we override
    // a deliberately-widened socket down to owner-only.
    #[tokio::test]
    async fn restrict_to_owner_forces_socket_to_0o600() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("daemon.sock");
        let listener = tokio::net::UnixListener::bind(&sock).unwrap();
        // Simulate a permissive-umask bind by widening the socket first.
        std::fs::set_permissions(&sock, std::fs::Permissions::from_mode(0o777)).unwrap();
        assert_eq!(mode_of(&sock), 0o777, "precondition: socket widened");

        restrict_to_owner(&sock, 0o600).await.unwrap();

        assert_eq!(
            mode_of(&sock),
            0o600,
            "socket must be owner-only after restrict"
        );
        drop(listener);
    }

    #[tokio::test]
    async fn restrict_to_owner_forces_dir_to_0o700() {
        let dir = tempfile::tempdir().unwrap();
        let sub = dir.path().join("dot-nodespace");
        std::fs::create_dir(&sub).unwrap();
        std::fs::set_permissions(&sub, std::fs::Permissions::from_mode(0o755)).unwrap();

        restrict_to_owner(&sub, 0o700).await.unwrap();

        assert_eq!(
            mode_of(&sub),
            0o700,
            "dir must be owner-only after restrict"
        );
    }

    // The TCP dev surface must exist only in debug builds. These two tests are
    // cfg-split so the invariant is asserted in BOTH profiles: `cargo test`
    // proves the flag is available for the smoke harness; `cargo test --release`
    // proves a release binary rejects it (no un-permissioned TCP gRPC ships).
    #[cfg(debug_assertions)]
    #[test]
    fn grpc_addr_flag_is_accepted_in_debug_builds() {
        let parsed = Args::try_parse_from(["nodespaced-pro", "--grpc-addr", "[::1]:50071"]);
        assert!(
            parsed.is_ok(),
            "debug builds expose --grpc-addr for the two-daemon smoke harness"
        );
        assert_eq!(parsed.unwrap().grpc_addr.as_deref(), Some("[::1]:50071"));
    }

    #[cfg(not(debug_assertions))]
    #[test]
    fn grpc_addr_flag_is_rejected_in_release_builds() {
        let parsed = Args::try_parse_from(["nodespaced-pro", "--grpc-addr", "[::1]:50071"]);
        assert!(
            parsed.is_err(),
            "release builds must reject --grpc-addr: TCP gRPC has no socket-permission boundary (ADR-052)"
        );
    }
}
