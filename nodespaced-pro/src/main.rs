//! `nodespaced-pro` — Pro-tier daemon binary.
//!
//! ## Composition
//!
//! - `SurrealStore` at `--db-path` (default `$HOME/.nodespace/daemon-pro-db`)
//! - `nodespace_core::NodeService` over the store
//! - gRPC `nodespace.v1.NodeService` via `nodespace_daemon::NodeServiceImpl`
//!   (embeddings disabled)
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
//! - **`--auto-signin`** (dev/test only, gated by the
//!   `nodespace-sync/dev-auth` feature): the daemon signs in at
//!   boot via dev-auth and starts the orchestrator without a
//!   browser. Used by `examples/smoke.rs` to validate end-to-end
//!   propagation between two daemons.

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result};
use clap::Parser;
use nodespace_core::{NodeService as CoreNodeService, SurrealStore};
use nodespace_daemon::{NodeServiceImpl, NodeServiceServer};
use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use tracing::{error, info};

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

    /// Tenant schema.
    #[arg(long, env = "NODESPACED_PRO_SCHEMA", default_value = "tenant_demo")]
    schema: String,

    /// User identity. Per-user socket/state paths and the `user:<id>` tag the
    /// migration stamps. Two daemons MUST use distinct values.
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

    /// Supabase Auth password for `--auto-signin` (dev/test password grant).
    #[arg(long, env = "NODESPACED_PRO_PASSWORD", default_value = "")]
    password: String,

    /// Skip the PKCE flow and bring up the sync orchestrator at boot via the
    /// Supabase password grant. Dev/test only.
    #[arg(long, env = "NODESPACED_PRO_AUTO_SIGNIN", default_value_t = false)]
    auto_signin: bool,
}

fn resolve_db_path(args: &Args) -> Result<PathBuf> {
    if let Some(p) = args.db_path.clone() {
        return Ok(p);
    }
    let home = std::env::var("HOME").context("HOME unset and --db-path not provided")?;
    Ok(PathBuf::from(home).join(".nodespace").join("daemon-pro-db"))
}

fn resolve_socket_path(args: &Args) -> Result<PathBuf> {
    if let Some(p) = args.socket.clone() {
        return Ok(p);
    }
    let home = std::env::var("HOME").context("HOME unset and --socket not provided")?;
    // Refuse path separators in `--user-id` so we can't synthesize a
    // socket path that escapes `~/.nodespace/`. The flag is also a
    // dev-auth account key downstream — alpha-num plus dashes is the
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
        SurrealStore::new(db_path.clone())
            .await
            .context("init SurrealStore")?,
    );
    let node_service = Arc::new(
        CoreNodeService::new(&mut store)
            .await
            .context("init NodeService")?,
    );

    let node_service_grpc = NodeServiceImpl::new(node_service.clone(), None);

    // --- Pro services -----------------------------------------------
    let cancel = CancellationToken::new();
    let pro_config = ProConfig {
        base_url: args.supabase_url.clone(),
        anon_key: args.anon_key.clone(),
        schema: args.schema.clone(),
        collection: args.collection.clone(),
        user_id: args.user_id.clone(),
        email: args.email.clone(),
        password: args.password.clone(),
    };
    // Pull the local DB handle off the store; the migration RPC needs
    // it to stamp `access_tags` directly. Cheap clone: it's an Arc
    // around the same `Surreal<Any>` the NodeService is using.
    let local_db = store.db().clone();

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

    let cloud_sync = CloudSyncSvc::new(
        pro_config.clone(),
        node_service.clone(),
        local_db,
        sync_state,
        cancel.clone(),
    );
    let status_tx_for_auto = cloud_sync.status_tx_handle();

    // --- Optional auto-signin (dev/test) ----------------------------
    if args.auto_signin {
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
    }

    // --- gRPC bind (UDS) --------------------------------------------
    let listener = UnixListener::bind(&socket_path)
        .with_context(|| format!("bind unix socket {}", socket_path.display()))?;
    info!(
        socket = %socket_path.display(),
        "gRPC: serving NodeService + CloudSyncService on UDS"
    );
    let shutdown_cancel = cancel.clone();
    Server::builder()
        .add_service(NodeServiceServer::new(node_service_grpc))
        .add_service(CloudSyncServiceServer::new(cloud_sync))
        .serve_with_incoming_shutdown(UnixListenerStream::new(listener), async move {
            shutdown_signal().await;
            shutdown_cancel.cancel();
        })
        .await
        .context("tonic server")?;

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
