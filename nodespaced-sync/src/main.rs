//! `nodespaced` — NodeSpace Sync daemon binary.
//!
//! ## Composition
//!
//! - `SqliteStore` at `<nodespace_dir>/daemon-sync-db` (which itself follows
//!   `NODESPACE_HOME`; debug builds also accept `--db-path`)
//! - `nodespace_core::NodeService` over the store
//! - gRPC `nodespace.v1.NodeService` via `nodespace_daemon::NodeServiceImpl`,
//!   with background embedding generation when the NLP model is present
//! - gRPC `nodespace.sync.v1.CloudSyncService` via this crate's
//!   [`cloud_sync::CloudSyncSvc`]
//!
//! ## Transport (ADR-033)
//!
//! Binds a Unix Domain Socket so the Tauri desktop app's standard
//! `GrpcClient::connect()` path can dial it the same way it dials the
//! community `nodespaced`. The path resolution order is:
//!
//!   1. `NODESPACED_SOCKET` (an absolute path; also the debug-only `--socket`)
//!   2. `~/.nodespace/daemon.sock`, the shared name core's app and CLI dial
//!      (`daemon-dev.sock` in a debug build); the dev harness's other user ids
//!      keep `daemon-<user_id>.sock` (debug builds only)
//!
//! ## Registration contract (ADR-084 section 4.2)
//!
//! The daemon is registered under the shared service identity, so before it
//! loads the registry, opens a database or binds the socket it takes core's
//! single-instance lock (`daemon.lock` beside the socket) and exits 0 when a
//! peer holds it. It accepts exactly the arguments in core's `LAUNCHER_ARGS`
//! (`--tray` shows core's tray) and exits 0 only for a deliberate stop (tray
//! Quit, a signal, the incompatible-database refusal, a held lock) and non-zero
//! on a crash. See [`launch`] for the pure parts.
//!
//! ## Log
//!
//! The installer's machine-wide LaunchAgent names no log file, so launchd leaves
//! stdout and stderr on `/dev/null`; on macOS the daemon then writes to
//! `<state dir>/logs/nodespaced.log` itself (`service_log`). Core's stdio rotation
//! keeps whatever regular file is behind stdout and stderr bounded.
//!
//! A release binary parses no other flag and reads only the three plist variables
//! plus `NODESPACED_SOCKET` (see [`Args`]); the dev harnesses that run several
//! daemons on one machine use the debug-only flags.
//!
//! ## Sign-in paths
//!
//! - **PKCE** (production): UI calls `InitiateOAuth`, browser opens
//!   against the cloud-worker, daemon exchanges code for JWT, then
//!   spawns the `nodespace_sync::CloudSyncService` orchestrator on
//!   the authenticated handle.
//! - **`--auto-signin`** (debug builds only): the daemon starts the orchestrator at
//!   boot on a pre-acquired access token (`NODESPACED_SYNC_ACCESS_TOKEN`, an
//!   admin-magic-link token for the NON-production Supabase project) with no
//!   browser — used by the two-daemon propagation smoke. There is no password
//!   grant in any build. The flag and the token read are compiled out of release
//!   builds.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
#[cfg(debug_assertions)]
use clap::Parser;
use nodespace_core::services::{CollectionService, NodeService};
// (ADR-043 / ADR-053): build the base gRPC router from the shared
// `build_base_router` factory — the single source of truth for which community
// services a NodeSpace daemon registers — then chain the Sync-only
// CloudSyncService. The base service impls come from the `DatabaseManager`'s
// default-database bundle (opened via `build_shared_services` + `get_or_open`),
// so the Sync daemon stays in lock-step with the community daemon and `DbManagerLayer` can
// route requests that name a specific database.
use nodespace_daemon::tray;
use nodespace_daemon::{
    build_base_router, build_shared_services, incompatible_database, nodespace_dir, BaseServices,
    DatabaseManager, DatabaseServiceImpl, DbManagerLayer,
};
use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use tracing::{error, info, warn};

mod auth;
mod cloud_sync;
mod launch;
#[cfg(target_os = "macos")]
mod service_log;
mod startup_advice;
mod sync_settings;
mod sync_types;

/// Generated proto types for `nodespace.sync.v1`.
pub mod pb {
    tonic::include_proto!("nodespace.sync.v1");
}

#[cfg(debug_assertions)]
use cloud_sync::AutoSignin;
use cloud_sync::{mint_restricted_landing_collection, CloudSyncSvc, SyncConfig};
use pb::cloud_sync_service_server::CloudSyncServiceServer;

/// The daemon's configuration.
///
/// **Release builds take their configuration from the launchd plist environment
/// only** — `NODESPACED_SYNC_SUPABASE_URL`, `NODESPACED_SYNC_ANON_KEY` and
/// `NODESPACED_SYNC_HOST`, plus the `NODESPACED_SOCKET` override the registration
/// contract requires — and accept no command-line flag but the launcher arguments
/// core exports (`--tray`; ADR-084 section 4.2, ADR-096): see
/// [`Args::from_launch`]. The installer's `--edition` / `--version` probes are
/// answered before any of this runs.
///
/// **Debug builds** additionally parse the dev/test flags below (and their
/// environment variables) so the headless two-daemon harnesses can run several
/// daemons on one machine. Every one of those fields is compiled out of release
/// builds, together with the clap parser, so a release binary has no flag or
/// environment route to them.
#[derive(Debug, Clone, Default)]
#[cfg_attr(debug_assertions, derive(Parser))]
#[cfg_attr(
    debug_assertions,
    command(name = "nodespaced", about = "NodeSpace Sync daemon")
)]
struct Args {
    /// Supabase project URL, e.g. `https://abc.supabase.co`. No default — an
    /// unconfigured daemon must not silently point at a hardcoded live project.
    #[cfg_attr(
        debug_assertions,
        arg(long, env = "NODESPACED_SYNC_SUPABASE_URL", default_value = "")
    )]
    supabase_url: String,

    /// Supabase anon/publishable key (the `apikey`).
    #[cfg_attr(
        debug_assertions,
        arg(long, env = "NODESPACED_SYNC_ANON_KEY", default_value = "")
    )]
    anon_key: String,

    /// The Worker host, e.g. `sync.nodespace.ai`: where the browser sign-in and
    /// the token exchange/refresh happen. Never taken from a request.
    #[cfg_attr(
        debug_assertions,
        arg(long, env = "NODESPACED_SYNC_HOST", default_value = "")
    )]
    worker_host: String,

    /// Unix Domain Socket path. In release builds this is the validated
    /// `NODESPACED_SOCKET` variable only (see `launch::socket_override_from_env`);
    /// debug builds also take `--socket`.
    #[cfg_attr(debug_assertions, arg(long, env = "NODESPACED_SOCKET"))]
    socket: Option<PathBuf>,

    /// Show core's tray icon and run its event loop on the main thread. This is
    /// the one flag a release daemon accepts: the launchers pass it (core's
    /// `LAUNCHER_ARGS`).
    #[cfg_attr(debug_assertions, arg(long))]
    tray: bool,

    /// DEV/TEST ONLY. Local database path; the two-daemon demo uses different
    /// paths so the daemons don't race on the single-writer lock.
    #[cfg(debug_assertions)]
    #[arg(long, env = "NODESPACED_DB_PATH")]
    db_path: Option<PathBuf>,

    /// DEV/TEST ONLY. Tenant schema a fresh, unbound database is seeded to. There
    /// is NO default: in production a database's workspace comes only from the
    /// browser sign-in's token response, never from configuration.
    #[cfg(debug_assertions)]
    #[arg(long, env = "NODESPACED_SYNC_SCHEMA", default_value = "")]
    schema: String,

    /// DEV/TEST ONLY. User identity — drives per-user socket/state paths. Two
    /// daemons MUST use distinct values.
    #[cfg(debug_assertions)]
    #[arg(long, env = "NODESPACED_SYNC_USER_ID", default_value = "default")]
    user_id: String,

    /// DEV/TEST ONLY. Default collection the daemon's new nodes join (atomic
    /// node+`member_of` target). **Omitted is the production default** — then a
    /// fresh install MINTS a per-install RESTRICTED landing collection so its graph
    /// is private by construction (sync#297). An EXPLICIT value is bound verbatim.
    #[cfg(debug_assertions)]
    #[arg(long, env = "NODESPACED_SYNC_COLLECTION")]
    collection: Option<String>,

    // The pre-acquired access-token JWT (`NODESPACED_SYNC_ACCESS_TOKEN`, an
    // admin-magic-link token for the NON-production Supabase project) is read from
    // the environment only, never as a CLI flag: process argv is visible to other
    // local users via `ps`. There is no password sign-in at all (ADR-096 §9).
    /// DEV/TEST ONLY. Bring up the sync orchestrator at boot on the injected
    /// access token, with no browser. Compiled out of release builds entirely.
    #[cfg(debug_assertions)]
    #[arg(long, env = "NODESPACED_SYNC_AUTO_SIGNIN", default_value_t = false)]
    auto_signin: bool,

    /// DEV/TEST ONLY: serve gRPC on this TCP address (e.g. `[::1]:50071`) instead
    /// of the UDS, for the headless two-daemon smoke / CI. A TCP listener has no
    /// socket-permission boundary — the OS socket mode is the entire local
    /// authorization boundary (ADR-052) — so this flag and its listener are
    /// compiled out of release builds entirely.
    #[cfg(debug_assertions)]
    #[arg(long, env = "NODESPACED_ADDR")]
    grpc_addr: Option<String>,
}

impl Args {
    /// The production configuration: the three plist variables, the validated
    /// `NODESPACED_SOCKET` override, and the launcher arguments. No other flag is
    /// parsed and no other variable is read, so a launcher cannot change where the
    /// daemon puts its database, who it signs in as, or which workspace a database
    /// starts in. (This describes the `Args` surface; core's own libraries still read
    /// `NODESPACE_HOME`, `NODESPACED_MODEL_PATH` and the like.) `argv` is the full command line; `get` reads the environment
    /// (both injected so a test can prove which names are, and are not, consulted).
    #[cfg(any(test, not(debug_assertions)))] // debug builds parse flags instead
    fn from_launch(argv: &[String], get: &dyn Fn(&str) -> Option<String>) -> Result<Self> {
        if let Some(arg) = launch::first_unrecognized_arg(argv) {
            anyhow::bail!("unrecognized argument '{arg}'");
        }
        Ok(Self {
            supabase_url: get("NODESPACED_SYNC_SUPABASE_URL").unwrap_or_default(),
            anon_key: get("NODESPACED_SYNC_ANON_KEY").unwrap_or_default(),
            worker_host: get("NODESPACED_SYNC_HOST").unwrap_or_default(),
            socket: launch::socket_override_from_env(get(launch::SOCKET_ENV_VAR))?,
            tray: launch::tray_requested(argv),
            #[cfg(debug_assertions)]
            db_path: None,
            #[cfg(debug_assertions)]
            schema: String::new(),
            #[cfg(debug_assertions)]
            user_id: "default".to_string(),
            #[cfg(debug_assertions)]
            collection: None,
            #[cfg(debug_assertions)]
            auto_signin: false,
            #[cfg(debug_assertions)]
            grpc_addr: None,
        })
    }

    /// The arguments for this process: flags + environment in debug builds, the
    /// plist environment and the launcher arguments in release builds. An
    /// argument a release daemon does not accept exits with status 2, before
    /// anything starts.
    fn for_process() -> Self {
        #[cfg(debug_assertions)]
        {
            Self::parse()
        }
        #[cfg(not(debug_assertions))]
        {
            let argv: Vec<String> = std::env::args_os()
                .map(|a| a.to_string_lossy().into_owned())
                .collect();
            match Self::from_launch(&argv, &|k| {
                std::env::var_os(k).map(|v| v.to_string_lossy().into_owned())
            }) {
                Ok(args) => args,
                Err(e) => {
                    eprintln!("nodespaced: {e:#}");
                    std::process::exit(launch::USAGE_EXIT_CODE);
                }
            }
        }
    }

    fn socket(&self) -> Option<PathBuf> {
        self.socket.clone()
    }

    fn db_path(&self) -> Option<PathBuf> {
        #[cfg(debug_assertions)]
        {
            self.db_path.clone()
        }
        #[cfg(not(debug_assertions))]
        {
            None
        }
    }

    /// The dev/test seed tenant; always empty in release (see the field doc).
    fn schema(&self) -> &str {
        #[cfg(debug_assertions)]
        {
            &self.schema
        }
        #[cfg(not(debug_assertions))]
        {
            ""
        }
    }

    fn user_id(&self) -> &str {
        #[cfg(debug_assertions)]
        {
            &self.user_id
        }
        #[cfg(not(debug_assertions))]
        {
            "default"
        }
    }

    fn collection(&self) -> Option<&str> {
        #[cfg(debug_assertions)]
        {
            self.collection.as_deref()
        }
        #[cfg(not(debug_assertions))]
        {
            None
        }
    }
}

/// Whether `--auto-signin` was requested. Always `false` in release builds,
/// where the flag does not exist.
fn auto_signin_requested(args: &Args) -> bool {
    #[cfg(debug_assertions)]
    {
        args.auto_signin
    }
    #[cfg(not(debug_assertions))]
    {
        let _ = args;
        false
    }
}

/// The pre-acquired access token the `--auto-signin` boot path starts with
/// (`NODESPACED_SYNC_ACCESS_TOKEN`, env-only: argv is `ps`-visible). Debug builds
/// only: in release there is no such function, no `SyncConfig` field to hold it,
/// and so no environment read of it.
#[cfg(debug_assertions)]
fn auto_signin_access_token() -> String {
    std::env::var("NODESPACED_SYNC_ACCESS_TOKEN").unwrap_or_default()
}

/// Resolved through `nodespace_daemon::nodespace_dir()` (not a raw `$HOME` read) so
/// this honors `NODESPACE_HOME` in lockstep with the community daemon and with
/// `resolve_registry_path`'s default-user-id case. Reading `$HOME` directly here
/// used to mean an isolated `NODESPACE_HOME` redirected the registry but not the
/// database it registers, so a test/dev run pointed at a scratch `NODESPACE_HOME`
/// would silently register — and open — the real user's live Sync database.
fn resolve_db_path(args: &Args) -> Result<PathBuf> {
    if let Some(p) = args.db_path() {
        return Ok(p);
    }
    Ok(nodespace_dir()?.join("daemon-sync-db"))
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

/// The legacy shared, **OPEN** default landing collection every install used to
/// bind to. Binding here means "world-visible under ADR-037 open RLS", so the whole
/// graph of every default install lands in one collection readable/writable by every
/// tenant user (sync#297). It is therefore the trigger to mint a per-install
/// RESTRICTED collection instead — an explicitly-chosen non-legacy collection (a
/// private tenant, or the intentional shared-*restricted* workspace of sync#303) is
/// used verbatim.
const LEGACY_SHARED_COLLECTION: &str = nodespace_sync::push::LEGACY_DEFAULT_COLLECTION_ID;

/// Whether `collection` is the retired shared-OPEN default ([`LEGACY_SHARED_COLLECTION`]).
fn is_legacy_shared_collection(collection: &str) -> bool {
    collection == LEGACY_SHARED_COLLECTION
}

/// Retire a database still bound to the legacy shared-OPEN collection: mint a
/// per-install RESTRICTED collection, re-file every local member of the legacy
/// collection into it, and only then rebind the node to the new collection (so a
/// multi-membership secondary push targets the new collection and the desktop tree
/// reflects the new root). Returns the new collection id; the caller mirrors it to
/// the registry via the usual path.
///
/// The rebind is deliberately the LAST step: it is what makes the next boot's gate
/// stop treating this tenant as having a pending legacy migration (`main.rs`'s
/// `is_legacy_shared_collection` check), so it must never fire until every member is
/// actually off the legacy collection. Enumerating members or re-filing any one of
/// them can fail (`?` propagates), and on failure the binding is left untouched —
/// still legacy — so the caller's "keep current binding, retry next boot" contract
/// genuinely retries the whole migration next boot rather than silently stranding
/// whatever wasn't re-filed. Already-pushed CLOUD rows keep their legacy
/// `member_of`; clearing that is a cloud-side operation outside this daemon's reach
/// and is handled separately.
async fn migrate_legacy_binding(node_service: &Arc<NodeService>, schema: &str) -> Result<String> {
    let new_id = mint_restricted_landing_collection(node_service).await?;
    let collections = CollectionService::new(node_service.store(), node_service);
    let members = collections
        .get_collection_members(LEGACY_SHARED_COLLECTION, true)
        .await
        .context("enumerate legacy shared-open collection members to re-file")?;
    for m in &members {
        collections
            .add_to_collection(&m.id, &new_id)
            .await
            .with_context(|| {
                format!("re-file legacy member {} into restricted collection", m.id)
            })?;
        collections
            .remove_from_collection(&m.id, LEGACY_SHARED_COLLECTION)
            .await
            .with_context(|| {
                format!("remove legacy member {} from shared-open collection", m.id)
            })?;
    }
    crate::sync_settings::set_bound_tenant(node_service, schema, &new_id)
        .await
        .context("rebind legacy-open binding to restricted collection")?;
    info!(
        new_collection = %new_id,
        refiled = members.len(),
        "migrated legacy shared-open binding to a per-install restricted collection (sync#297)"
    );
    Ok(new_id)
}

/// Whether `schema` is already bound to a registered database other than
/// `exclude_id` (ADR-053 §4 one-tenant-per-database, checked against the registry
/// mirror). Takes the id as a string so this stays free of the core `DatabaseId`
/// type, which the daemon crate does not re-export.
async fn schema_bound_elsewhere(manager: &DatabaseManager, exclude_id: &str, schema: &str) -> bool {
    manager.list().await.databases.iter().any(|l| {
        l.entry.id.as_str() != exclude_id
            && sync_settings::registry_bound_schema(&l.entry.extensions) == Some(schema)
    })
}

/// The socket this daemon serves: the override when one is set, else the shared
/// name core's app and CLI dial (`launch::default_socket_path_for`), in the state
/// directory (which `NODESPACE_HOME` moves, a test setting).
fn resolve_socket_path(args: &Args) -> Result<PathBuf> {
    if let Some(p) = args.socket() {
        return Ok(p);
    }
    launch::default_socket_path_for(cfg!(debug_assertions), args.user_id(), &nodespace_dir()?)
}

/// The database-registry path this daemon uses (ADR-053). Per-user — mirroring
/// the socket and sync-state — so two daemons on one machine (the two-daemon dev
/// harness) each own their registry and its default, rather than racing on a
/// single shared `databases.toml` whose one default they'd both resolve to (and
/// then collide on the same file's single-writer lock). The production default
/// (`--user-id default`) uses the standard `~/.nodespace/databases.toml` so the
/// desktop app and community CLI share one registry.
fn resolve_registry_path(args: &Args) -> Result<PathBuf> {
    if args.user_id() == "default" {
        return DatabaseManager::default_registry_path();
    }
    if args.user_id().contains('/') || args.user_id().contains("..") || args.user_id().is_empty() {
        anyhow::bail!(
            "invalid --user-id {:?}: must not contain '/', '..', or be empty",
            args.user_id()
        );
    }
    // Resolved through `nodespace_dir()` (not a raw `$HOME` read), for the same
    // reason as `resolve_db_path` and `resolve_socket_path` — so a non-default
    // `--user-id` registry also honors `NODESPACE_HOME`.
    Ok(nodespace_dir()?.join(format!("databases-{}.toml", args.user_id())))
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

/// Create a directory (and any missing parents) owner-only from the instant it
/// exists. `create_dir_all` applies the ambient umask to a default `0o777`, so a
/// create-then-`chmod` leaves the directory group/other-traversable in between —
/// and a process of another uid that opens a descriptor on it during that window
/// keeps resolving names inside it afterwards, because path resolution from an
/// existing directory descriptor never re-checks the directory's execute bit. The
/// `~/.nodespace` tree holds the local database, session artifacts, and the UDS
/// whose mode is the local authorization boundary (ADR-052), so it must never be
/// reachable at all, not even briefly. `umask` can only clear bits, so requesting
/// `0o700` is owner-only under every ambient umask.
async fn create_dir_owner_only(dir: &std::path::Path) -> Result<()> {
    tokio::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)
        .await
        .with_context(|| format!("create dir {}", dir.display()))
}

/// Bind the daemon's UDS so no other local user can ever reach it, without
/// mutating any process-global state. The socket carries the full community gRPC
/// surface plus `CloudSyncService`, so a group/other-reachable socket is a local
/// privilege escalation into this user's graph and cloud identity (ADR-052: the
/// socket mode is the local authorization boundary).
///
/// `UnixListener::bind` creates the socket file honoring the ambient umask, so a
/// plain `bind`-then-`chmod` leaves it briefly at a wider mode. The tempting fix —
/// narrowing the umask around the bind — is not usable here: `umask(2)` is
/// process-global rather than per-thread, so mutating it silently re-modes every
/// file and directory any *other* thread creates in that window. This bind happens
/// with a multi-threaded Tokio runtime already live (the shared services and their
/// background tasks are built first), and the test binary runs every test in one
/// process, so that race is real in both.
///
/// The containing directory carries the guarantee instead: the caller restricts it
/// to owner-only before binding (`create_dir_owner_only`), so nobody else can traverse
/// into it and the post-`bind` window is unreachable. Because that precondition is
/// the entire basis of the guarantee, it is enforced here fail-closed rather than
/// assumed.
fn bind_uds_owner_only(sock: &std::path::Path) -> Result<UnixListener> {
    use std::os::unix::fs::PermissionsExt;

    let dir = sock
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .with_context(|| format!("socket path {} has no directory", sock.display()))?;
    let dir_mode = std::fs::metadata(dir)
        .with_context(|| format!("stat socket directory {}", dir.display()))?
        .permissions()
        .mode()
        & 0o777;
    anyhow::ensure!(
        dir_mode & 0o077 == 0,
        "refusing to bind {}: its directory {} is mode {dir_mode:o} — group/other can reach \
         the socket during the window between bind and chmod",
        sock.display(),
        dir.display()
    );

    let listener =
        UnixListener::bind(sock).with_context(|| format!("bind unix socket {}", sock.display()))?;
    std::fs::set_permissions(sock, std::fs::Permissions::from_mode(0o600))
        .with_context(|| format!("chmod 0o600 {}", sock.display()))?;
    Ok(listener)
}

fn main() -> Result<()> {
    // surrealdb (ring) + reqwest (aws-lc-rs) + tokio-tungstenite (ring) all link
    // rustls 0.23, leaving its process-level CryptoProvider ambiguous — Supabase
    // TLS (Realtime + PostgREST) would panic on first use. Install one first.
    let _ = rustls::crypto::ring::default_provider().install_default();

    // Early-exit flags handled before anything else (and before clap, which would
    // otherwise need the normal runtime args) so the installer postinstall can query
    // the binary cheaply without spinning up the daemon. nodespaced here is always
    // the NodeSpace Sync build; the community `nodespaced` answers `community`, which
    // is how an installer detects (and warns before overwriting) the other product.
    let raw_args: Vec<String> = std::env::args_os()
        .map(|a| a.to_string_lossy().into_owned())
        .collect();
    if raw_args.iter().any(|a| a == "--edition") {
        println!("{PRODUCT}");
        return Ok(());
    }
    if raw_args.iter().any(|a| a == "--version") {
        println!("{}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }

    let args = Args::for_process();

    // The installer's machine-wide LaunchAgent names no log file (launchd does not
    // expand `~`, and one plist serves every user), so launchd leaves stdout and
    // stderr on /dev/null: point them at this user's log before anything is logged.
    // After the arguments are accepted, so a refused argument creates nothing.
    #[cfg(target_os = "macos")]
    service_log::redirect_null_stdio_to_log();

    tracing_subscriber::util::SubscriberInitExt::init(log_dispatch(
        std::io::stdout,
        std::io::IsTerminal::is_terminal(&std::io::stdout()),
        tracing_subscriber::EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
    ));

    let socket_path = resolve_socket_path(&args)?;

    // Take the single-instance lock before anything touches state the daemons share
    // (the registry, the databases, the socket): both daemons delete an existing
    // socket file before binding, so a second one would take the socket over while
    // the first keeps its databases open (ADR-084 section 4.1). A held lock is
    // waited for (a restart starts the new daemon while the old one drains); if it
    // is still held and the socket answers, a peer really serves and this daemon
    // exits 0; if nothing answers it exits non-zero so the service manager retries.
    // The lock lives as long as `main` does.
    let _instance_lock = match take_instance_lock(&socket_path)? {
        Some(lock) => lock,
        None => return Ok(()),
    };

    // Keep the regular file behind stdout/stderr bounded, as core's daemon does: the
    // log opened above, or one a service manager names. After the lock, so only the
    // daemon that serves rotates it.
    #[cfg(unix)]
    nodespace_daemon::stdio_log_rotation::spawn();

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("build tokio runtime")?;

    // A refusal to open an incompatible database exits 0 (launchd's
    // `KeepAlive{SuccessfulExit:false}` does not respawn it); every other startup
    // failure keeps its non-zero status.
    if !args.tray {
        return startup_advice::stop_cleanly_on_incompatible_database(runtime.block_on(run(
            args,
            socket_path,
            None,
        )));
    }

    // Tray mode: the tray's event loop must own the main thread on macOS, so the
    // daemon runs on the runtime and `tray::run` takes this thread. It returns once
    // the user picks Quit, or once the daemon task stops on its own (a signal, an
    // error), which `bridge_task_completion_to_tray` reports to the loop.
    let runtime_handle = runtime.handle().clone();
    let daemon_task = tray::run(move |controller| {
        let bridge_controller = controller.clone();
        let task = runtime_handle.spawn(run(args, socket_path, Some(controller)));
        runtime_handle.spawn(bridge_task_completion_to_tray(
            task,
            move || bridge_controller.grpc_task_finished(),
            TRAY_EXIT_GRACE,
            |code| {
                error!(
                    grace_secs = TRAY_EXIT_GRACE.as_secs(),
                    "the daemon has stopped but the tray loop did not exit (it may never have started); forcing exit"
                );
                std::process::exit(code)
            },
        ))
    })?;

    // The tray loop has exited. Wait for the daemon to drain, bounded so a stuck
    // teardown cannot make Quit hang forever; a forced exit after a deliberate stop
    // is still status 0 (a non-zero one would make launchd restart what the user
    // just quit).
    let watchdog = arm_shutdown_watchdog(SHUTDOWN_WATCHDOG_TIMEOUT, || {
        error!(
            timeout_secs = SHUTDOWN_WATCHDOG_TIMEOUT.as_secs(),
            "graceful shutdown did not complete in time; forcing exit"
        );
        std::process::exit(0);
    });
    let result = startup_advice::stop_cleanly_on_incompatible_database(
        runtime
            .block_on(daemon_task)
            .context("daemon task panicked")
            .and_then(|served| served.context("daemon task returned an error")),
    );
    watchdog.store(true, Ordering::SeqCst);
    result
}

/// The daemon's log subscriber. `ansi` says whether the writer is a terminal: a log
/// file (or a pipe) must hold plain text, so colour escape sequences are written
/// only when a person is watching the terminal.
fn log_dispatch<W>(
    writer: W,
    ansi: bool,
    filter: tracing_subscriber::EnvFilter,
) -> tracing::Dispatch
where
    W: for<'w> tracing_subscriber::fmt::MakeWriter<'w> + Send + Sync + 'static,
{
    tracing::Dispatch::new(
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_ansi(ansi)
            .with_writer(writer)
            .finish(),
    )
}

/// Pushes the current registry to the tray once, then again on every registry or
/// open-set change, so the Databases submenu does not stay as it was at boot.
fn spawn_tray_database_sync(controller: tray::TrayController, manager: Arc<DatabaseManager>) {
    tokio::spawn(async move {
        let mut changes = manager.subscribe_changes();
        controller.databases_changed(manager.list().await);
        while changes.changed().await.is_ok() {
            controller.databases_changed(manager.list().await);
        }
    });
}

/// How long a deliberate quit waits for the drain before forcing exit.
const SHUTDOWN_WATCHDOG_TIMEOUT: Duration = Duration::from_secs(15);

/// Runs `on_timeout` once after `timeout` unless the returned flag is set first.
/// The thread only reads the flag, so it fires even when the bounded work is wedged
/// on a call that cannot be cancelled.
fn arm_shutdown_watchdog(
    timeout: Duration,
    on_timeout: impl FnOnce() + Send + 'static,
) -> Arc<AtomicBool> {
    let defused = Arc::new(AtomicBool::new(false));
    let flag = defused.clone();
    std::thread::spawn(move || {
        std::thread::sleep(timeout);
        if !flag.load(Ordering::SeqCst) {
            on_timeout();
        }
    });
    defused
}

/// How long the tray loop gets to exit after the daemon task has finished. The drain is
/// already complete by then; the loop only has to handle one event. A loop that never
/// started (no window server) never handles it, so the process is ended after this.
const TRAY_EXIT_GRACE: Duration = Duration::from_secs(5);

/// Tells the tray loop the daemon task is done, so it exits too instead of leaving
/// a tray icon fronting a dead server, and arms a bounded wait for that exit: if the
/// loop never answers (it never initialised), `force_exit` ends the process with the
/// status the outcome calls for (0 for a deliberate stop or a refused incompatible
/// database, so launchd does not respawn it; 1 for a failure). Passes the task's
/// outcome through: an error or a panic still reaches `main` and ends the process non-zero.
async fn bridge_task_completion_to_tray(
    task: tokio::task::JoinHandle<Result<()>>,
    tell_tray: impl FnOnce(),
    grace: Duration,
    force_exit: impl FnOnce(i32) + Send + 'static,
) -> Result<()> {
    let outcome = task.await;
    let result = match outcome {
        Ok(result) => result,
        Err(e) if e.is_panic() => {
            tell_tray();
            // Nothing drains after a panic; the exit code is the panic's.
            arm_shutdown_watchdog(grace, move || force_exit(1));
            std::panic::resume_unwind(e.into_panic())
        }
        Err(e) => Err(e).context("daemon task did not complete"),
    };
    let result = startup_advice::stop_cleanly_on_incompatible_database(result);
    tell_tray();
    let code = if result.is_ok() { 0 } else { 1 };
    arm_shutdown_watchdog(grace, move || force_exit(code));
    if let Err(e) = &result {
        error!(error = format!("{e:#}"), "daemon task failed");
    }
    result
}

/// Takes the single-instance lock for `socket_path`. `Some(lock)` when this process
/// holds it; `None` when a peer holds it and serves the socket (exit 0); an error
/// when the lock is held but nothing answers.
#[cfg(unix)]
fn take_instance_lock(
    socket_path: &std::path::Path,
) -> Result<Option<nodespace_daemon::single_instance::InstanceLock>> {
    use nodespace_daemon::single_instance::{acquire, Acquire};
    match acquire(socket_path).context("take the single-instance lock")? {
        Acquire::Held(lock) => Ok(Some(lock)),
        Acquire::HeldByAnother { holder_pid } => {
            if std::os::unix::net::UnixStream::connect(socket_path).is_ok() {
                info!(
                    sock = %socket_path.display(),
                    holder_pid = ?holder_pid,
                    "another nodespaced holds the lock for this socket; exiting"
                );
                return Ok(None);
            }
            let holder = holder_pid.map_or_else(|| "unknown".to_string(), |p| p.to_string());
            anyhow::bail!(
                "the single-instance lock for {} is held (holder pid {holder}) but nothing \
                 answers on the socket; exiting with an error so the service manager retries",
                socket_path.display()
            )
        }
    }
}

/// The product this binary is: what `--edition` prints, and the value the app's
/// `NodeSpaceProduct` key and the installer's comparison must carry.
/// `scripts/names-agree.test.ts` reads this constant.
const PRODUCT: &str = "sync";

/// The start line. It names no database: the one served is the registry's default,
/// which is known only once the registry is loaded, and the "serving default
/// database" line that follows names it.
fn log_starting(socket_path: &std::path::Path, args: &Args) {
    info!(
        socket = %socket_path.display(),
        supabase = %args.supabase_url,
        schema = %args.schema(),
        user = %args.user_id(),
        collection = ?args.collection(),
        auto_signin = auto_signin_requested(args),
        "nodespaced: starting"
    );
}

/// The daemon proper. `controller` is `Some` when `--tray` was passed: the tray
/// receives the database list and the RPC activity, and its Quit ends the server.
async fn run(
    args: Args,
    socket_path: PathBuf,
    controller: Option<tray::TrayController>,
) -> Result<()> {
    // Signal handlers and the tray's Quit are listened for from the very start, not
    // from the moment the server begins to serve: a SIGTERM during startup (the
    // app sends one when it quits) must be a deliberate stop with status 0, not a
    // death by signal that `KeepAlive{SuccessfulExit=false}` would restart, and a
    // Quit pressed during startup must not be lost.
    let stop = spawn_stop_listener(controller.clone())?;
    let db_path = resolve_db_path(&args)?;
    if let Some(parent) = db_path.parent() {
        create_dir_owner_only(parent)
            .await
            .with_context(|| format!("create db parent dir {}", parent.display()))?;
    }
    if let Some(parent) = socket_path.parent() {
        // Owner-only from birth, and narrowed if it already existed at a wider mode
        // (ADR-052): ~/.nodespace also holds the local DB, daemon config and session
        // artifacts. Core's helper tolerates a directory it cannot chmod only when
        // this user owns it and it is already owner-only, so a `NODESPACED_SOCKET`
        // pointing into a directory someone else controls fails here, and
        // `bind_uds_owner_only` re-checks the mode right before binding.
        nodespace_daemon::create_dir_owner_only(parent)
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
    log_starting(&socket_path, &args);

    // --- Shared + per-database services (ADR-053) -------------------
    // Build the process-global services (PTY manager, daemon settings, one shared
    // embedding model published over a watch channel), then open the default
    // database THROUGH the `DatabaseManager` — mirroring the community daemon's
    // `open_default_database` wiring. Opening via the manager (rather than
    // constructing a store directly) is what makes `database list` report the
    // default as open and lets requests carrying an `x-ns-database-id` header
    // route to it once `DbManagerLayer` is installed below; the same cached
    // service set backs both header-less and default-id-named requests.
    // The daemon declares the `sync` extension and the `sync-database-settings`
    // subtype (ADR-083 §2), so a database marked `required_extensions: ["sync"]`
    // opens here and is refused by a daemon that does not declare it.
    let (shared, _model_task) = build_shared_services(sync_settings::daemon_extensions())
        .await
        .context("build shared services")?;
    // A launched agent session is told where this daemon serves, so the `nodespace`
    // commands run inside it reach this daemon.
    shared
        .context
        .pty_manager
        .set_daemon_socket(socket_path.clone());
    let manager = Arc::new(
        DatabaseManager::load(resolve_registry_path(&args)?, shared.context.clone())
            .await
            .context("load database manager")?,
    );
    // Re-point a default that a test/dev run left at a throwaway temp path back to
    // the standard path before opening it (the OS purges temp dirs).
    manager.repair_doomed_default(&db_path).await?;
    let default_id = manager
        .ensure_default_registered("Default".to_string(), db_path.clone())
        .await?;
    // On a table-shape mismatch (a database created by a different version) this
    // records the incompatible-database marker and returns the refusal, which
    // `main` turns into a clean exit 0 so launchd does not respawn-loop.
    let marker = incompatible_database::marker_path()?;
    let bundle = incompatible_database::open_default_or_record_refusal(
        &manager,
        &default_id,
        &db_path,
        &marker,
    )
    .await?;
    // Reap idle non-default databases so a switched-away database stops consuming
    // compute (ADR-053: per-database compute scoping).
    manager.spawn_idle_reaper();
    if let Some(served) = manager.default_database_path().await {
        info!(served_db_path = %served.display(), "serving default database");
    }

    // Bind cloud-sync, tenant-binding reads, and auto-signin to the *same*
    // `NodeService` the gRPC handlers serve for the default database — never a
    // second store on the same file (single-writer contention). The shared
    // embedding model is wired to this database's `EmbeddingProcessor` by
    // `build_database_services` (inside `get_or_open`), so local embedding
    // generation is unchanged; embeddings are never replicated to the cloud
    // (ADR-045).
    let node_service = bundle.node_service_grpc.node_service();

    let cancel = CancellationToken::new();

    // Resolve the cloud tenant this database is bound to (ADR-053 per-database cloud
    // sync). A persisted binding on the DatabaseSettingsNode wins; when the database
    // is unbound, fall back to the CLI/env tenant and seed it as the binding so later
    // runs read it back. The CLI/env tenant is a seed, not the runtime source — the
    // tenant resolved at sign-in takes its place once that lands. An empty tenant is
    // left unbound (no cloud sync target yet).
    let bound_tenant = match crate::sync_settings::get_bound_tenant(&node_service).await {
        Ok(bound) => bound,
        Err(e) => {
            warn!(error = %e, "failed to read bound cloud tenant; using CLI/env config");
            None
        }
    };
    // An explicitly-requested collection (CLI flag or env). Its PRESENCE is the
    // signal that an operator/harness chose a specific collection (dev smokes, a
    // private tenant, or the shared-restricted workspace of sync#303): such a
    // collection is bound verbatim and never minted or migrated. Its ABSENCE is the
    // production default (the desktop launcher injects nothing), which drives the
    // sync#297 isolation behavior below.
    let explicit_collection = args
        .collection()
        .filter(|c| !c.is_empty())
        .map(str::to_string);

    // Retire an existing PRODUCTION install still bound to the legacy shared-OPEN
    // collection (sync#297): mint a per-install RESTRICTED collection, rebind to it,
    // and re-file the local content. Gated on NO explicit collection this boot, so a
    // harness/tenant that names one is respected verbatim. Self-guarding — after the
    // rebind the binding is no longer legacy, so this runs at most once; a failure
    // keeps the current binding for this run and retries next boot.
    let bound_tenant = match (&explicit_collection, bound_tenant) {
        (None, Some((schema, collection))) if is_legacy_shared_collection(&collection) => {
            match migrate_legacy_binding(&node_service, &schema).await {
                Ok(new_collection) => Some((schema, new_collection)),
                Err(e) => {
                    warn!(error = %e, "failed to migrate legacy shared-open binding; keeping it for this run");
                    Some((schema, collection))
                }
            }
        }
        (_, other) => other,
    };
    // Seed the default's tenant when its node is unbound and no OTHER database already
    // binds that schema (ADR-053 §4 one-tenant-per-database — binding a tenant another
    // database owns would double-push and defeat echo prevention, so stay local-only).
    let tenant_taken_by_other = !args.schema().is_empty()
        && schema_bound_elsewhere(&manager, default_id.as_str(), args.schema()).await;
    let seed_applies =
        bound_tenant.is_none() && !args.schema().is_empty() && !tenant_taken_by_other;
    // Fresh install: bind the tenant. With NO explicit collection (production default)
    // MINT a per-install RESTRICTED landing collection so the graph is private by
    // construction (sync#297); an explicit collection is bound verbatim. On mint
    // failure leave the database UNBOUND (local-only) and retry next boot rather than
    // fall back to the shared-OPEN collection and re-open the leak.
    let seeded_collection = if seed_applies {
        let landing = match &explicit_collection {
            Some(c) => Some(c.clone()),
            None => match mint_restricted_landing_collection(&node_service).await {
                Ok(id) => Some(id),
                Err(e) => {
                    warn!(error = %e, "failed to mint restricted landing collection; leaving database unbound this run");
                    None
                }
            },
        };
        match landing {
            Some(landing) => {
                match crate::sync_settings::set_bound_tenant(&node_service, args.schema(), &landing)
                    .await
                {
                    Ok(()) => {
                        // A seeded binding has confirmed nothing.
                        if let Err(e) =
                            crate::sync_settings::set_sync_enabled(&node_service, false).await
                        {
                            warn!(error = %e, "failed to reset sync consent for the seeded binding");
                        }
                        info!(
                            schema = %args.schema(),
                            collection = %landing,
                            "seeded cloud tenant binding from CLI/env config"
                        );
                        Some(landing)
                    }
                    Err(e) => {
                        warn!(error = %e, "failed to seed cloud tenant binding; using CLI/env config for this run");
                        None
                    }
                }
            }
            None => None,
        }
    } else {
        if bound_tenant.is_none() && tenant_taken_by_other {
            warn!(
                schema = %args.schema(),
                "CLI/env tenant already bound to another database; leaving the default local-only (ADR-053)"
            );
        }
        None
    };
    // Effective tenant: a persisted node binding (including one we just migrated) wins;
    // else the seed we just applied; else local-only. When the CLI tenant is taken by
    // another database, or a fresh seed could not establish a collection, stay
    // local-only rather than double-bind or push into an empty/legacy collection.
    //
    // The headless seed-once / bound-tenant-wins invariant here is exercised by
    // `scripts/tenant-binding-check.sh` (boots this daemon twice, no live Supabase).
    let (schema, collection) = if bound_tenant.is_none() && seeded_collection.is_none() {
        // Unbound and nothing seeded — the tenant is taken by another database, or a
        // fresh seed could not establish a collection. Stay local-only.
        (String::new(), String::new())
    } else {
        // A persisted/migrated binding wins; else the collection we just seeded.
        effective_tenant(
            bound_tenant,
            args.schema(),
            seeded_collection.as_deref().unwrap_or_default(),
        )
    };
    info!(schema = %schema, collection = %collection, "effective cloud tenant");

    // Keep the registry mirror in step with the default's node binding, so
    // `database list` shows its tenant and the one-tenant-per-database invariant
    // (ADR-053 §4) can see it at bind time. Mirror only a real binding — both
    // fields present, matching what the node considers bound — never a partial one.
    if !schema.is_empty() {
        if let Err(e) = manager
            .set_extensions(
                &default_id,
                &sync_settings::registry_binding_entries(
                    Some(schema.clone()),
                    Some(collection.clone()),
                ),
            )
            .await
        {
            warn!(error = %e, "failed to mirror default tenant binding to registry");
        }
    }

    // --- Sync services -----------------------------------------------
    let sync_config = SyncConfig {
        base_url: args.supabase_url.clone(),
        anon_key: args.anon_key.clone(),
        schema,
        collection,
        user_id: args.user_id().to_string(),
        worker_host: args.worker_host.clone(),
        #[cfg(debug_assertions)]
        access_token: auto_signin_access_token(),
    };
    // A missing or malformed plist variable does not stop the daemon: databases
    // open and work as local, sign-in is refused with this message, and the status
    // stream shows it. (The docs do not say what the daemon does here; this is the
    // chosen behavior.)
    // DEV/TEST token guard: a debug daemon must never carry the injected access token
    // toward the production project or host. Refuse to start rather than carry on.
    #[cfg(debug_assertions)]
    if let Some(reason) = sync_config.dev_token_refusal() {
        anyhow::bail!(reason);
    }
    let sync_unavailable = sync_config.unavailable_reason();
    if let Some(reason) = &sync_unavailable {
        warn!(%reason, "cloud sync is unavailable; databases keep working as local");
        startup_advice::report_sync_unavailable(reason);
    }
    // Base directory for this daemon's own local sync-service state (per-database
    // sync-state, the conflict journal) — resolved through `nodespace_dir()`
    // (not a raw `$HOME` read), for the same reason as `resolve_db_path` and
    // friends: so an isolated `NODESPACE_HOME` redirects this too, and so
    // `CloudSyncSvc` never has to reach into the environment on its own.
    let state_root = nodespace_dir()?;

    // File-backed per-database sync state — the reconnect-replay cursor, scoped by
    // database id (ADR-053) so a daemon that switches between databases keeps a
    // distinct cursor per tenant. `load_sync_state_for_db` (shared with the switch
    // path) also runs the reset-without-clear DB-identity guard. Stamp against the
    // path the manager actually serves as the default so the identity matches even
    // when the registry default differs from `--db-path`.
    let served_db_path = manager
        .default_database_path()
        .await
        .unwrap_or_else(|| db_path.clone());
    let sync_state = cloud_sync::load_sync_state_for_db(
        &state_root,
        &sync_config.user_id,
        default_id.as_str(),
        &served_db_path,
    )
    .await?;

    // Daemon-wide (per-user) record of every tenant a session has ever started for.
    // Unlike the per-database sync state, it survives a database being unbound or
    // dropped from the registry — which is what keeps sign-out able to destroy that
    // tenant's keychain item once nothing else names it.
    let tenant_ledger = cloud_sync::load_tenant_ledger(&sync_config.user_id).await?;

    let cloud_sync = CloudSyncSvc::new(
        sync_config.clone(),
        node_service.clone(),
        manager.clone(),
        default_id.to_string(),
        cloud_sync::LocalState {
            sync_state,
            tenant_ledger,
            state_root,
        },
        cancel.clone(),
    )
    // The status and conflict streams end with the rest at a stop, or they hold the drain.
    .with_serving_ended(shared.context.serving_ended.clone());
    let status_tx_for_auto = cloud_sync.status_tx_handle();

    // ADR-041: teach core's cascade delete to refuse a subtree the actor cannot read
    // in full. Community keeps core's always-allow default; a Sync daemon answers from
    // the bound tenant instead. The gate resolves the session/tenant lazily, so it is
    // safe to inject before any sign-in has happened.
    node_service.set_subtree_access_gate(Arc::new(cloud_sync.subtree_access_gate()?));

    // The line above covers the boot database only. Under ADR-053 a request carrying
    // `x-ns-database-id` routes to another database's NodeService, which would keep
    // core's always-allow default — so hand core a factory it calls as each further
    // database is opened, giving every one a gate bound to its OWN id.
    //
    // This has to happen here rather than before `DatabaseManager::load`: the factory
    // needs `cloud_sync`, which needs the manager. The field is an `Arc<OnceLock<_>>`
    // shared with the copy the manager holds, so setting it now is seen by every
    // subsequent open — and on-demand opens are always later than startup.
    if shared
        .context
        .subtree_gate_factory
        .set(cloud_sync.subtree_gate_factory())
        .is_err()
    {
        warn!("subtree gate factory was already set; per-database gating may be incomplete");
    }

    // One-time cleanup of any legacy plaintext session file (superseded by
    // keychain storage, S2) — runs whichever launch path follows.
    auth::session::purge_legacy_file(&sync_config.user_id);

    // --- Optional auto-signin (dev/test), else resume a persisted session ----
    if auto_signin_requested(&args) {
        // Debug builds only: in release `auto_signin_requested` is always false and
        // this block does not exist.
        #[cfg(debug_assertions)]
        {
            // `--auto-signin` is dev/test only and stands in for explicit operator consent
            // to sync this database, so opt it in here. The GUI never takes this path — it
            // flips `sync_enabled` via the first-sync consent modal's EnableSync at consent
            // time, after sign-in. Without one of those the push sweep refuses to upload the
            // local graph (defense in depth), so seeding it here keeps the headless smokes
            // working. `scripts/admin-flow-state-check.sh` asserts this opt-in flips
            // sync_enabled (the Sync UI's enable-prompt → sign-in variant advance).
            if let Err(e) = crate::sync_settings::set_sync_enabled(&node_service, true).await {
                warn!(error = %e, "auto-signin: enabling sync failed");
            }
            let auto = AutoSignin {
                config: sync_config,
                node_service: node_service.clone(),
                status_tx: status_tx_for_auto,
                registrar: cloud_sync.session_registrar(),
                db_id: default_id.to_string(),
                handles: cloud_sync.handles(),
            };
            tokio::spawn(async move {
                if let Err(e) = auto.run().await {
                    error!(error = %e, "auto-signin failed");
                }
            });
        }
    } else if let Some(reason) = &sync_unavailable {
        // Missing/invalid plist environment: no resume, no sign-in; the status
        // stream says why and every database keeps working as local.
        cloud_sync.announce_unavailable(reason);
    } else if let Some(sess) = (!sync_config.schema.is_empty())
        .then(|| {
            auth::session::load(
                &*cloud_sync.secret_stores().store_for(&sync_config.schema),
                &sync_config.user_id,
            )
        })
        .flatten()
    {
        // + S3: resume without the pill. Seed the saved refresh token
        // into the bus (already-expired so the proactive-refresh step mints a fresh
        // JWT on the first tick) and start sync — no sign-in UI. A revoked/expired
        // token simply fails the refresh → falls back to the normal sign-in wait.
        info!("resuming persisted Sync session — refreshing without sign-in");
        let handles = cloud_sync.handles();
        cloud_sync::seed_resumed_session(&handles, sess).await;
        // Register the boot session against the default database so a later
        // ActivateDatabase can stop it (single-active sync); the child of the
        // shutdown token also stops on daemon exit.
        let child = cloud_sync
            .session_registrar()
            .begin(default_id.to_string(), sync_config.schema.clone())
            .await;
        // A database whose first sync was never confirmed asks again instead of
        // syncing: the prompt returns on the next start.
        cloud_sync
            .first_sync_gate()
            .start_or_await(cloud_sync::Launch {
                handles,
                node_service: node_service.clone(),
                config: sync_config.clone(),
                child,
                user_email: String::new(),
            })
            .await;
    }

    // --- gRPC bind: TCP (dev/test) or UDS (production, ADR-033) ------
    let drain_watchdog = DrainWatchdogSlot::default();
    let shutdown = shutdown_signal(
        stop,
        cancel.clone(),
        shared.context.serving_ended.clone(),
        SHUTDOWN_WATCHDOG_TIMEOUT,
        force_exit_on_serve_drain_timeout,
        drain_watchdog.clone(),
    );
    // All base (community) services come from `build_base_router`; the Sync
    // daemon only chains its own CloudSyncService on top. `BaseServices` is the
    // contract — a new community service added to it breaks this build until wired,
    // so the Sync daemon can no longer silently fall behind community (the bug class).
    let base_services = BaseServices {
        node_service: bundle.node_service_grpc.clone(),
        agent_session: bundle.agent_session.clone(),
        import: bundle.import.clone(),
        local_agent: bundle.local_agent.clone(),
        embeddings: bundle.embeddings_service_grpc.clone(),
        database: DatabaseServiceImpl::new(manager.clone()),
    };
    // Install `DbManagerLayer` (ADR-053) so a request carrying an
    // `x-ns-database-id` header resolves + opens that database through the
    // manager; header-less requests keep hitting the default. Chain the Sync-only
    // CloudSyncService on top.
    //
    // With the tray, every RPC is counted for its Status line, and the tray's
    // Databases submenu follows the registry.
    if let Some(c) = &controller {
        spawn_tray_database_sync(c.clone(), manager.clone());
    }
    let router = build_base_router(
        Server::builder()
            .layer(tower::util::option_layer(
                controller.map(tray::layer::TrayMetricsLayer::new),
            ))
            .layer(DbManagerLayer::new(manager.clone())),
        base_services,
    )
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
        let served = router.serve_with_shutdown(sock, shutdown).await;
        defuse_serve_drain_watchdog(&drain_watchdog);
        served.context("tonic server (tcp)")?;
    } else {
        // Bind owner-only. The socket's directory was restricted to 0o700 above,
        // so nobody else can reach the socket at any point; the helper enforces
        // that precondition and chmods the socket to 0o600. A world-readable
        // socket is a full local-privilege escalation into this user's graph and
        // cloud identity (ADR-052).
        let listener = bind_uds_owner_only(&socket_path)?;
        info!(
            socket = %socket_path.display(),
            "gRPC: serving base community services + CloudSyncService on UDS"
        );
        let served = router
            .serve_with_incoming_shutdown(UnixListenerStream::new(listener), shutdown)
            .await;
        defuse_serve_drain_watchdog(&drain_watchdog);
        served.context("tonic server")?;
    }

    // Drain every open database's compute (drops each EmbeddingProcessor task),
    // then release the single shared NLP/GPU context once — mirroring the
    // community daemon's shutdown protocol.
    manager.shutdown_all().await;
    release_shared_gpu(&shared.context.model).await;

    // Don't unlink the socket on shutdown. The inode lingers but the
    // next startup's bind-time check (`is_unix_socket` → remove)
    // cleans it up. Removing here would race a supervisor restart
    // that brings up a new daemon between our `serve_with_…`
    // returning and this line firing: the new daemon's
    // `UnixListener::bind` would succeed, then we'd unlink its
    // socket out from under it.

    info!("nodespaced: shutdown complete");
    Ok(())
}

/// Release the single shared NLP/GPU context on daemon shutdown (ADR-053). A
/// short settle lets any in-flight batch unwind before the model is torn down.
/// No-op when no model was ever loaded. The per-database `EmbeddingProcessor`
/// tasks are already drained by `DatabaseManager::shutdown_all`; this releases
/// the one shared engine they borrowed.
async fn release_shared_gpu(
    model: &tokio::sync::watch::Receiver<Option<Arc<nodespace_nlp_engine::EmbeddingService>>>,
) {
    let Some(nlp) = model.borrow().clone() else {
        return; // no model was ever loaded
    };
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    info!("Releasing GPU context...");
    nlp.release_gpu_context();
    info!("GPU context released");
}

/// Where the serve-drain watchdog's defuse flag waits once [`shutdown_signal`] has armed it.
type DrainWatchdogSlot = Arc<std::sync::Mutex<Option<Arc<AtomicBool>>>>;

/// The server's shutdown future: resolves once `stop` is cancelled, after stopping
/// the sync tasks (`cancel`) and ending every open stream (`serving_ended`). Tonic's
/// drain waits for open streams, so a subscriber that stays connected (a window's
/// WatchNodes stream, a `nodespace wait`, this daemon's own status and conflict
/// streams) would otherwise hold the drain. Core's daemon cancels the same token at
/// the same point.
///
/// It also arms a watchdog that runs `on_timeout` if the drain has not finished after
/// `timeout`, so a stuck drain is bounded on every path (the tray's own watchdog only
/// covers a tray run; a headless run has none). The flag that defuses it waits in
/// `slot` for [`defuse_serve_drain_watchdog`], which the caller runs once the server
/// has returned.
async fn shutdown_signal(
    stop: CancellationToken,
    cancel: CancellationToken,
    serving_ended: CancellationToken,
    timeout: Duration,
    on_timeout: impl FnOnce() + Send + 'static,
    slot: DrainWatchdogSlot,
) {
    stop.cancelled().await;
    cancel.cancel();
    serving_ended.cancel();
    let defused = arm_shutdown_watchdog(timeout, on_timeout);
    if let Ok(mut held) = slot.lock() {
        *held = Some(defused);
    }
}

/// Defuses the watchdog [`shutdown_signal`] armed, once the server has returned.
fn defuse_serve_drain_watchdog(slot: &DrainWatchdogSlot) {
    if let Some(defused) = slot.lock().ok().and_then(|mut held| held.take()) {
        defused.store(true, Ordering::SeqCst);
    }
}

/// `on_timeout` of the serve-drain watchdog: a deliberate stop that cannot drain ends
/// the process with status 0, so launchd does not respawn what the person just quit.
fn force_exit_on_serve_drain_timeout() {
    error!(
        timeout_secs = SHUTDOWN_WATCHDOG_TIMEOUT.as_secs(),
        "the gRPC server did not finish draining in time after the stop; forcing exit"
    );
    std::process::exit(0);
}

/// Starts listening for a deliberate stop (SIGTERM, SIGINT, or the tray's Quit) and
/// returns a token that is cancelled when one arrives. The handlers are installed
/// before this returns, so nothing that follows can miss a signal.
fn spawn_stop_listener(controller: Option<tray::TrayController>) -> Result<CancellationToken> {
    use tokio::signal::unix::{signal, SignalKind};
    let mut term = signal(SignalKind::terminate()).context("install SIGTERM handler")?;
    let mut intr = signal(SignalKind::interrupt()).context("install SIGINT handler")?;
    let stop = CancellationToken::new();
    let token = stop.clone();
    tokio::spawn(async move {
        let quit = async {
            match &controller {
                Some(c) => c.shutdown().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            _ = term.recv() => info!("SIGTERM received"),
            _ = intr.recv() => info!("SIGINT received"),
            () = quit => info!("tray Quit received"),
        }
        token.cancel();
    });
    Ok(stop)
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodespace_core::services::{CreateNodeParams, InsertPositionOwned};

    /// A `MakeWriter` collecting everything the subscriber writes.
    #[derive(Clone, Default)]
    struct Captured(Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for Captured {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .map_err(|_| std::io::Error::other("poisoned"))?
                .extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Captured {
        type Writer = Captured;
        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    fn captured_log(ansi: bool, emit: impl FnOnce()) -> String {
        let out = Captured::default();
        let dispatch = log_dispatch(
            out.clone(),
            ansi,
            tracing_subscriber::EnvFilter::new("info"),
        );
        tracing::dispatcher::with_default(&dispatch, emit);
        let bytes = out.0.lock().unwrap().clone();
        String::from_utf8(bytes).unwrap()
    }

    #[test]
    fn log_lines_are_plain_text_unless_the_writer_is_a_terminal() {
        let plain = captured_log(false, || info!("hello"));
        assert!(plain.contains("hello"));
        assert!(!plain.contains('\u{1b}'), "no escape sequences: {plain:?}");

        let coloured = captured_log(true, || info!("hello"));
        assert!(
            coloured.contains("\u{1b}["),
            "a terminal still gets colour: {coloured:?}"
        );
    }

    #[test]
    fn the_start_line_names_no_database() {
        let args = Args::from_launch(&["nodespaced".to_string()], &|_| None).unwrap();
        let line = captured_log(false, || {
            log_starting(std::path::Path::new("/tmp/x/d.sock"), &args)
        });
        assert!(line.contains("nodespaced: starting"), "{line}");
        assert!(line.contains("socket=/tmp/x/d.sock"), "{line}");
        assert!(!line.contains("db="), "{line}");
        assert!(!line.contains("daemon-sync-db"), "{line}");
    }

    #[tokio::test]
    async fn a_tray_loop_that_never_answers_does_not_keep_the_process_alive() {
        // The loop never initialised, so telling it does nothing: the exit is forced.
        let (tx, rx) = std::sync::mpsc::channel();
        let task = tokio::spawn(async { Ok(()) });
        let told = Arc::new(AtomicBool::new(false));
        let told_in = told.clone();
        let result = bridge_task_completion_to_tray(
            task,
            move || told_in.store(true, Ordering::SeqCst),
            Duration::from_millis(50),
            move |code| tx.send(code).unwrap(),
        )
        .await;
        assert!(result.is_ok());
        assert!(
            told.load(Ordering::SeqCst),
            "the loop is told the daemon is done"
        );
        assert_eq!(rx.recv_timeout(Duration::from_secs(5)).unwrap(), 0);
    }

    #[tokio::test]
    async fn a_failed_daemon_task_forces_a_non_zero_exit_when_the_loop_never_answers() {
        let (tx, rx) = std::sync::mpsc::channel();
        let task = tokio::spawn(async { Err(anyhow::anyhow!("boom")) });
        let result = bridge_task_completion_to_tray(
            task,
            || {},
            Duration::from_millis(50),
            move |code| tx.send(code).unwrap(),
        )
        .await;
        assert!(result.is_err(), "the failure still reaches main");
        assert_eq!(rx.recv_timeout(Duration::from_secs(5)).unwrap(), 1);
    }

    #[tokio::test]
    async fn a_refused_database_forces_exit_zero_when_the_loop_never_answers() {
        // launchd's KeepAlive{SuccessfulExit:false} must not respawn a daemon that refused a database.
        let (tx, rx) = std::sync::mpsc::channel();
        let mismatch = nodespace_core::db::schema::SchemaMismatch {
            missing_tables: vec!["x".into()],
            unexpected_tables: vec![],
            tables: vec![],
            core_types: vec![],
        };
        let task =
            tokio::spawn(async move { Err(anyhow::Error::new(mismatch).context("open default")) });
        let result = bridge_task_completion_to_tray(
            task,
            || {},
            Duration::from_millis(50),
            move |code| tx.send(code).unwrap(),
        )
        .await;
        assert!(result.is_ok(), "a refusal is a clean stop");
        assert_eq!(rx.recv_timeout(Duration::from_secs(5)).unwrap(), 0);
    }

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

    /// The boot invariant helper (ADR-053 §4): a schema bound to database A is
    /// "elsewhere" for every database except A, and a free schema is bound nowhere.
    #[tokio::test]
    async fn schema_bound_elsewhere_excludes_self_and_detects_conflicts() {
        use nodespace_daemon::build_shared_services;
        let dir = tempfile::tempdir().unwrap();
        let (shared, _model_task) = build_shared_services(sync_settings::daemon_extensions())
            .await
            .unwrap();
        let manager = DatabaseManager::load(dir.path().join("databases.toml"), shared.context)
            .await
            .unwrap();
        let a = manager
            .create("A".into(), Some(dir.path().join("a.db")))
            .await
            .unwrap();
        let b = manager
            .create("B".into(), Some(dir.path().join("b.db")))
            .await
            .unwrap();
        manager
            .set_extensions(
                &a.id,
                &sync_settings::registry_binding_entries(
                    Some("tenant_demo".into()),
                    Some("c".into()),
                ),
            )
            .await
            .unwrap();

        // tenant_demo is bound to A → elsewhere for B, not for A itself.
        assert!(schema_bound_elsewhere(&manager, b.id.as_str(), "tenant_demo").await);
        assert!(!schema_bound_elsewhere(&manager, a.id.as_str(), "tenant_demo").await);
        // A free tenant is bound nowhere.
        assert!(!schema_bound_elsewhere(&manager, b.id.as_str(), "tenant_free").await);
    }

    /// sync#370 (rebind after local-DB deletion): removing a database must clear its
    /// registry binding, so the one-tenant-per-database guard never trips on a ghost
    /// — re-joining the same tenant from a fresh database is unblocked. This is the
    /// local half; the cloud re-bind itself is the ordinary fresh-device flow.
    #[tokio::test]
    async fn removing_a_database_frees_its_tenant_for_rebind() {
        use nodespace_daemon::build_shared_services;
        let dir = tempfile::tempdir().unwrap();
        let (shared, _model_task) = build_shared_services(sync_settings::daemon_extensions())
            .await
            .unwrap();
        let manager = DatabaseManager::load(dir.path().join("databases.toml"), shared.context)
            .await
            .unwrap();
        let a = manager
            .create("A".into(), Some(dir.path().join("a.db")))
            .await
            .unwrap();
        manager
            .set_extensions(
                &a.id,
                &sync_settings::registry_binding_entries(
                    Some("tenant_demo".into()),
                    Some("c".into()),
                ),
            )
            .await
            .unwrap();

        // While A holds the tenant, a fresh database B is blocked from binding it.
        let b = manager
            .create("B".into(), Some(dir.path().join("b.db")))
            .await
            .unwrap();
        assert!(
            schema_bound_elsewhere(&manager, b.id.as_str(), "tenant_demo").await,
            "one-tenant-per-database: a second database can't bind a tenant A already holds"
        );

        // Deleting A must FREE the tenant — no ghost registry entry keeps it taken.
        manager.remove(&a.id).await.unwrap();
        assert!(
            !schema_bound_elsewhere(&manager, b.id.as_str(), "tenant_demo").await,
            "after A is removed, its tenant is free — re-joining from a fresh database is unblocked"
        );
    }

    #[test]
    fn is_legacy_shared_collection_matches_only_the_legacy_id() {
        assert!(is_legacy_shared_collection(LEGACY_SHARED_COLLECTION));
        assert!(is_legacy_shared_collection(
            "c0000000-0000-0000-0000-000000000001"
        ));
        // The intentional shared-RESTRICTED workspace (sync#303) and any minted
        // per-install id must NOT be treated as legacy — they are bound verbatim.
        assert!(!is_legacy_shared_collection(
            "514c22df-0000-0000-0000-000000000000"
        ));
        assert!(!is_legacy_shared_collection(
            &uuid::Uuid::new_v4().to_string()
        ));
        assert!(!is_legacy_shared_collection(""));
    }

    /// sync#297: two fresh installs must land in DISTINCT RESTRICTED collections so
    /// they cannot see each other under ADR-037 open-by-default RLS. Mint on two
    /// independent databases and assert the ids differ and each minted collection is
    /// `restrictedToMembers: true`.
    #[tokio::test]
    #[ignore = "ADR-083 section 5: restrictedToMembers moves to the sync-collection subtype, which the Sync data-model rebuild adds; core stores no such field on a collection"]
    async fn fresh_installs_mint_distinct_restricted_collections() {
        use nodespace_daemon::build_shared_services;
        let dir = tempfile::tempdir().unwrap();
        let (shared, _model_task) = build_shared_services(sync_settings::daemon_extensions())
            .await
            .unwrap();
        let manager = DatabaseManager::load(dir.path().join("databases.toml"), shared.context)
            .await
            .unwrap();

        let mut ids = Vec::new();
        for (name, file) in [("A", "a.db"), ("B", "b.db")] {
            let db = manager
                .create(name.into(), Some(dir.path().join(file)))
                .await
                .unwrap();
            let ns = manager
                .get_or_open(&db.id)
                .await
                .unwrap()
                .node_service_grpc
                .node_service();
            let id = mint_restricted_landing_collection(&ns).await.unwrap();
            // The minted collection is RESTRICTED — the whole point of the fix.
            let node = ns
                .get_node(&id)
                .await
                .unwrap()
                .expect("minted collection node exists");
            assert_eq!(
                node.properties["collection"]["restrictedToMembers"],
                serde_json::json!(true),
                "minted landing collection must be restricted"
            );
            // A real v4 uuid, never the shared legacy constant.
            assert!(uuid::Uuid::parse_str(&id).is_ok());
            assert!(!is_legacy_shared_collection(&id));
            ids.push(id);
        }
        assert_ne!(
            ids[0], ids[1],
            "two fresh installs must mint distinct collections"
        );
    }

    /// sync#476: the pre-fix `migrate_legacy_binding` called `set_bound_tenant`
    /// (flipping the persisted binding to the new collection) BEFORE attempting to
    /// re-file any legacy member, then swallowed re-file failures (`let _ = ...` /
    /// an `is_ok()` check) and unconditionally returned `Ok`. That meant a genuine
    /// per-member re-file failure never surfaced: the binding had already flipped,
    /// so the next boot's `is_legacy_shared_collection` gate (main.rs:577) no
    /// longer saw a pending migration, and the stranded member never got retried.
    ///
    /// Reproduce a real re-file failure using the ADR-059 §2 root-only membership
    /// invariant, which `add_to_collection` enforces on every insert (and which
    /// `move_node` enforces symmetrically, so the service API itself can never be
    /// used to construct this state — every legitimate write path refuses it).
    /// Write the inconsistency directly at the SQLite level instead: add a root
    /// node to the legacy collection (legal at that moment) through the normal
    /// service API, then insert a `has_child` edge for it via a raw connection to
    /// the same database file, bypassing the service layer entirely — exactly the
    /// shape of stale data a migration like this exists to be robust against
    /// (rows written by an older app version, a partial write, direct DB tooling).
    ///
    /// Fixed behavior: `migrate_legacy_binding` must return `Err` (not silently
    /// `Ok`), and — because the fix re-files members BEFORE calling
    /// `set_bound_tenant` rather than after — the persisted binding must still be
    /// the legacy collection afterward, so the caller's documented "keep current
    /// binding, retry next boot" contract actually retries next boot instead of
    /// hiding the failure behind an already-flipped binding.
    #[tokio::test]
    #[ignore = "ADR-083 section 5: restrictedToMembers moves to the sync-collection subtype, which the Sync data-model rebuild adds; core stores no such field on a collection"]
    async fn migrate_legacy_binding_fails_loud_and_keeps_legacy_binding_on_refile_failure() {
        use nodespace_daemon::build_shared_services;
        let dir = tempfile::tempdir().unwrap();
        let (shared, _model_task) = build_shared_services(sync_settings::daemon_extensions())
            .await
            .unwrap();
        let manager = DatabaseManager::load(dir.path().join("databases.toml"), shared.context)
            .await
            .unwrap();
        let db_path = dir.path().join("a.db");
        let db = manager
            .create("A".into(), Some(db_path.clone()))
            .await
            .unwrap();
        let node_service = manager
            .get_or_open(&db.id)
            .await
            .unwrap()
            .node_service_grpc
            .node_service();

        // Simulate a pre-sync#297 install still bound to the legacy shared-OPEN
        // collection.
        crate::sync_settings::set_bound_tenant(
            &node_service,
            "tenant_demo",
            LEGACY_SHARED_COLLECTION,
        )
        .await
        .unwrap();

        let collections = CollectionService::new(node_service.store(), &node_service);

        // `add_to_collection` (service layer) requires the target collection node
        // to actually exist locally, so seed the legacy collection itself — a real
        // pre-sync#297 install would already have this row from before the cutover.
        node_service
            .create_node_with_parent(CreateNodeParams {
                id: Some(LEGACY_SHARED_COLLECTION.to_string()),
                node_type: "collection".to_string(),
                content: "Shared".to_string(),
                parent_id: None,
                position: InsertPositionOwned::End,
                properties: serde_json::json!({}),
                lifecycle_status: None,
            })
            .await
            .unwrap();

        // A root content node, legally added as a legacy member...
        let stray_id = node_service
            .create_node_with_parent(CreateNodeParams {
                id: None,
                node_type: "text".to_string(),
                content: "stray legacy member".to_string(),
                parent_id: None,
                position: InsertPositionOwned::End,
                properties: serde_json::json!({}),
                lifecycle_status: None,
            })
            .await
            .unwrap();
        collections
            .add_to_collection(&stray_id, LEGACY_SHARED_COLLECTION)
            .await
            .unwrap();

        // ...then given a parent via a raw `has_child` edge insert (bypassing the
        // service layer, which refuses this both on `add_to_collection` and on
        // `move_node`), leaving it a real, stale violator of the root-only
        // membership invariant by the time re-file runs.
        let parent_id = node_service
            .create_node_with_parent(CreateNodeParams {
                id: None,
                node_type: "text".to_string(),
                content: "new parent".to_string(),
                parent_id: None,
                position: InsertPositionOwned::End,
                properties: serde_json::json!({}),
                lifecycle_status: None,
            })
            .await
            .unwrap();
        {
            let raw = libsql::Builder::new_local(&db_path)
                .build()
                .await
                .unwrap()
                .connect()
                .unwrap();
            raw.execute(
                "INSERT INTO relationship \
                 (id, in_node, out_node, relationship_type, properties, version, created_at, modified_at) \
                 VALUES (?1, ?2, ?3, 'has_child', '{}', 1, ?4, ?4)",
                libsql::params![
                    uuid::Uuid::new_v4().to_string(),
                    parent_id.clone(),
                    stray_id.clone(),
                    chrono::Utc::now().to_rfc3339()
                ],
            )
            .await
            .unwrap();
        }

        let err = migrate_legacy_binding(&node_service, "tenant_demo")
            .await
            .expect_err(
                "a legacy member that cannot be re-filed must fail the whole migration, \
                 not be silently dropped while the function returns Ok",
            );
        assert!(
            format!("{err:#}").contains(&stray_id),
            "the error should name the member that failed to re-file, got: {err:#}"
        );

        // The crux of sync#476: the persisted binding must still be legacy, so the
        // NEXT boot's `is_legacy_shared_collection` gate fires again and retries —
        // rather than the migration having already flipped the binding and erased
        // all memory of the incomplete re-file.
        let (_, bound_collection) = crate::sync_settings::get_bound_tenant(&node_service)
            .await
            .unwrap()
            .expect("tenant is still bound");
        assert!(
            is_legacy_shared_collection(&bound_collection),
            "binding must remain the legacy collection after a failed migration, \
             got {bound_collection}"
        );

        // The stray member was never removed from the legacy collection — it is
        // not stranded silently as "migrated"; it is still visibly a legacy member
        // for the next retry to find.
        let legacy_members = collections
            .get_collection_members(LEGACY_SHARED_COLLECTION, true)
            .await
            .unwrap();
        assert!(
            legacy_members.iter().any(|n| n.id == stray_id),
            "the failed member must remain a legacy member, not silently dropped"
        );
    }

    use std::os::unix::fs::PermissionsExt;

    fn mode_of(path: &std::path::Path) -> u32 {
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    // The state directory is tightened to owner-only whatever mode it already had
    // (ADR-052), through core's helper: the socket directory is the boundary.
    #[tokio::test]
    async fn the_socket_directory_is_narrowed_to_owner_only() {
        let dir = tempfile::tempdir().unwrap();
        let sub = dir.path().join("dot-nodespace");
        std::fs::create_dir(&sub).unwrap();
        std::fs::set_permissions(&sub, std::fs::Permissions::from_mode(0o755)).unwrap();

        nodespace_daemon::create_dir_owner_only(&sub).await.unwrap();

        assert_eq!(mode_of(&sub), 0o700);
    }

    // The binary is the ONE daemon name, `nodespaced`: the CLI name clap shows must be
    // the name Cargo builds (`[[bin]] name`), and the product must be `sync`.
    #[test]
    fn cli_name_matches_the_built_binary_name() {
        use clap::CommandFactory;
        assert_eq!(Args::command().get_name(), env!("CARGO_BIN_NAME"));
        assert_eq!(env!("CARGO_BIN_NAME"), "nodespaced");
        assert_eq!(PRODUCT, "sync");
    }

    // The TCP dev surface must exist only in debug builds. These two tests are
    // cfg-split so the invariant is asserted in BOTH profiles: `cargo test`
    // proves the flag is available for the smoke harness; `cargo test --release`
    // proves a release binary rejects it (no un-permissioned TCP gRPC ships).
    #[cfg(debug_assertions)]
    #[test]
    fn grpc_addr_flag_is_accepted_in_debug_builds() {
        let parsed = Args::try_parse_from(["nodespaced", "--grpc-addr", "[::1]:50071"]);
        assert!(
            parsed.is_ok(),
            "debug builds expose --grpc-addr for the two-daemon smoke harness"
        );
        assert_eq!(parsed.unwrap().grpc_addr.as_deref(), Some("[::1]:50071"));
    }

    #[cfg(not(debug_assertions))]
    #[test]
    fn grpc_addr_flag_is_rejected_in_release_builds() {
        let parsed = Args::try_parse_from(["nodespaced", "--grpc-addr", "[::1]:50071"]);
        assert!(
            parsed.is_err(),
            "release builds must reject --grpc-addr: TCP gRPC has no socket-permission boundary (ADR-052)"
        );
    }

    // `--auto-signin` is a dev/test stand-in that must not ship: it is compiled out
    // of release builds with the clap parser itself. There is no password sign-in
    // in any build: no `--email`, no `NODESPACED_SYNC_PASSWORD`.
    #[cfg(debug_assertions)]
    #[test]
    fn auto_signin_flag_is_accepted_in_debug_builds_and_the_password_flags_are_gone() {
        let parsed = Args::try_parse_from(["nodespaced-sync", "--auto-signin"])
            .expect("debug builds expose --auto-signin for the smoke harness");
        assert!(auto_signin_requested(&parsed));
        for retired in [["--email", "dev@example.com"], ["--password", "x"]] {
            let argv: Vec<&str> = std::iter::once("nodespaced-sync").chain(retired).collect();
            assert!(
                Args::try_parse_from(argv).is_err(),
                "{retired:?} must not be accepted in any build (ADR-096 §9)"
            );
        }
    }

    // A release binary configures itself from the three plist variables plus the
    // socket override the registration contract requires, and nothing else.
    // `from_launch` is what release `main` calls; it is exercised here under the
    // default profile with a getter that offers EVERY variable the daemon has ever
    // read, to prove only those four are consulted.
    #[test]
    fn plist_environment_is_the_only_configuration_source() {
        let seen = std::cell::RefCell::new(Vec::<String>::new());
        let args = Args::from_launch(&argv(&[]), &|k| {
            seen.borrow_mut().push(k.to_string());
            Some(match k {
                "NODESPACED_SOCKET" => "/s/ns.sock".to_string(),
                _ => format!("value-of-{k}"),
            })
        })
        .unwrap();
        let mut names = seen.into_inner();
        names.sort();
        assert_eq!(
            names,
            [
                "NODESPACED_SOCKET",
                "NODESPACED_SYNC_ANON_KEY",
                "NODESPACED_SYNC_HOST",
                "NODESPACED_SYNC_SUPABASE_URL"
            ]
        );
        assert_eq!(args.supabase_url, "value-of-NODESPACED_SYNC_SUPABASE_URL");
        assert_eq!(args.anon_key, "value-of-NODESPACED_SYNC_ANON_KEY");
        assert_eq!(args.worker_host, "value-of-NODESPACED_SYNC_HOST");
        // The socket override is honoured in release; nothing else is overridable.
        assert_eq!(args.socket(), Some(PathBuf::from("/s/ns.sock")));
        assert!(!args.tray);
        assert_eq!(args.db_path(), None);
        assert_eq!(
            args.schema(),
            "",
            "no default workspace (not tenant_public)"
        );
        assert_eq!(args.user_id(), "default");
        assert_eq!(args.collection(), None);
        assert!(!auto_signin_requested(&args));
    }

    fn argv(a: &[&str]) -> Vec<String> {
        std::iter::once("nodespaced")
            .chain(a.iter().copied())
            .map(String::from)
            .collect()
    }

    /// A release launch with core's launcher arguments is in tray mode and binds
    /// the shared default socket when nothing overrides it.
    #[test]
    fn a_launch_with_core_s_launcher_arguments_runs_the_tray_on_the_shared_socket() {
        let launcher: Vec<&str> = nodespace_daemon::LAUNCHER_ARGS.to_vec();
        let args = Args::from_launch(&argv(&launcher), &|_| None).unwrap();
        assert!(args.tray);
        assert_eq!(args.socket(), None);
    }

    /// Anything beyond the launcher arguments is refused by a release launch: no
    /// sign-in, configuration or socket flag.
    #[test]
    fn a_release_launch_refuses_every_other_argument() {
        for flag in [
            "--socket",
            "--user-id",
            "--email",
            "--auto-signin",
            "--bogus",
        ] {
            let err = Args::from_launch(&argv(&["--tray", flag]), &|_| None)
                .unwrap_err()
                .to_string();
            assert!(err.contains(flag), "{flag}: {err}");
        }
    }

    /// A relative `NODESPACED_SOCKET` fails the launch rather than binding
    /// relative to wherever the daemon happens to run.
    #[test]
    fn a_release_launch_refuses_a_relative_socket_override() {
        let err = Args::from_launch(&argv(&[]), &|k| {
            (k == "NODESPACED_SOCKET").then(|| "rel.sock".to_string())
        });
        assert!(err.is_err());
    }

    #[test]
    fn a_fresh_database_is_never_seeded_to_a_default_workspace() {
        // Debug builds accept `--schema` for the dev harnesses, but with no flag
        // and no variable there is NO seed (the old default was tenant_public).
        let _guard = NODESPACE_HOME_ENV_LOCK.lock().unwrap();
        let _restore = EnvVarRestore::snapshot("NODESPACED_SYNC_SCHEMA");
        std::env::remove_var("NODESPACED_SYNC_SCHEMA");
        let args = Args::parse_from(["nodespaced"]);
        assert_eq!(args.schema(), "");
    }

    // The bind must leave the socket at 0o600 whatever the ambient umask would
    // have created it as. Note what these two tests deliberately do NOT do: touch
    // the process umask. `umask(2)` is process-global, not per-thread, so a test
    // that mutates it re-modes every file and directory every *other* test creates
    // while it is in flight — a narrowed umask strips the execute bit off their
    // fresh temp directories and they fail with a bogus `Permission denied`.
    #[tokio::test]
    async fn bind_uds_owner_only_forces_socket_to_0o600() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let sock = dir.path().join("sync.sock");

        let listener = bind_uds_owner_only(&sock).unwrap();

        assert_eq!(mode_of(&sock), 0o600, "UDS must be owner-only once bound");
        drop(listener);
    }

    // A deliberate stop must end the open streams as well as the sync tasks: the
    // drain waits for every open stream, so one left open holds Quit until the
    // watchdog forces the exit. Nothing is cancelled before the stop arrives.
    #[tokio::test]
    async fn shutdown_signal_ends_the_streams_and_the_sync_tasks_on_a_stop() {
        let stop = CancellationToken::new();
        let cancel = CancellationToken::new();
        let serving_ended = CancellationToken::new();
        let slot = DrainWatchdogSlot::default();
        let shutdown = tokio::spawn(shutdown_signal(
            stop.clone(),
            cancel.clone(),
            serving_ended.clone(),
            Duration::from_secs(3600),
            || {},
            slot.clone(),
        ));
        tokio::task::yield_now().await;
        assert!(!cancel.is_cancelled() && !serving_ended.is_cancelled());
        assert!(!shutdown.is_finished());

        stop.cancel();
        shutdown.await.unwrap();

        assert!(cancel.is_cancelled(), "the sync tasks are stopped");
        assert!(serving_ended.is_cancelled(), "the open streams are ended");
        defuse_serve_drain_watchdog(&slot);
    }

    // A drain that never finishes is bounded: the watchdog armed at the stop fires, and
    // a drain that does finish defuses it. A stop that never arrives arms nothing.
    #[tokio::test]
    async fn the_serve_drain_watchdog_fires_on_a_stuck_drain_and_not_on_a_finished_one() {
        for (finishes, expect_fired) in [(false, true), (true, false)] {
            let stop = CancellationToken::new();
            let fired = Arc::new(AtomicBool::new(false));
            let slot = DrainWatchdogSlot::default();
            let flag = fired.clone();
            let shutdown = tokio::spawn(shutdown_signal(
                stop.clone(),
                CancellationToken::new(),
                CancellationToken::new(),
                Duration::from_millis(1000),
                move || flag.store(true, Ordering::SeqCst),
                slot.clone(),
            ));
            tokio::time::sleep(Duration::from_millis(1200)).await;
            assert!(
                !fired.load(Ordering::SeqCst),
                "nothing is armed before the stop"
            );
            stop.cancel();
            shutdown.await.unwrap();
            if finishes {
                defuse_serve_drain_watchdog(&slot);
            }
            tokio::time::sleep(Duration::from_millis(1500)).await;
            assert_eq!(
                fired.load(Ordering::SeqCst),
                expect_fired,
                "finishes={finishes}"
            );
        }
    }

    // The owner-only socket directory is what makes the window between `bind` and
    // the chmod harmless, so a directory anyone else can traverse must fail closed
    // rather than bind and hope (ADR-052).
    #[tokio::test]
    async fn bind_uds_owner_only_refuses_a_group_or_other_reachable_directory() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
        let sock = dir.path().join("sync.sock");

        let err = bind_uds_owner_only(&sock).unwrap_err().to_string();

        assert!(
            err.contains("group/other can reach"),
            "a traversable socket directory must be refused, got: {err}"
        );
        assert!(!sock.exists(), "nothing may be bound when the check fails");
    }

    // https is always accepted. http is a localhost-dev-harness affordance only,
    // gated to debug builds exactly like the dev TCP listener — cfg-split so the
    // invariant is asserted in BOTH profiles.
    #[test]
    fn supabase_url_https_is_always_accepted() {
        assert!(cloud_sync::check_supabase_url_scheme(
            "https://x.supabase.co",
            cfg!(debug_assertions)
        )
        .is_ok());
    }

    #[cfg(debug_assertions)]
    #[test]
    fn supabase_url_http_is_accepted_in_debug_builds() {
        assert!(
            cloud_sync::check_supabase_url_scheme("http://localhost:54321", cfg!(debug_assertions))
                .is_ok(),
            "debug builds allow http:// for the localhost dev harness"
        );
    }

    #[cfg(not(debug_assertions))]
    #[test]
    fn supabase_url_http_is_rejected_in_release_builds() {
        assert!(
            cloud_sync::check_supabase_url_scheme("http://localhost:54321", cfg!(debug_assertions)).is_err(),
            "release builds must reject non-https supabase_url: TLS is the only transit protection (T11)"
        );
    }

    #[test]
    fn supabase_url_unknown_scheme_is_always_rejected() {
        assert!(cloud_sync::check_supabase_url_scheme("ftp://x", cfg!(debug_assertions)).is_err());
        assert!(
            cloud_sync::check_supabase_url_scheme("x.supabase.co", cfg!(debug_assertions)).is_err()
        );
    }

    // Profile-independent coverage of the pure scheme decision, so the
    // release-critical invariant "http is rejected when allow_http=false" is
    // asserted under the default (debug) `cargo test`, not only `--release`.
    #[test]
    fn check_supabase_url_scheme_release_semantics() {
        // allow_http = false models a release build.
        assert!(cloud_sync::check_supabase_url_scheme("https://x.supabase.co", false).is_ok());
        assert!(
            cloud_sync::check_supabase_url_scheme("http://localhost:54321", false).is_err(),
            "release must reject http:// — TLS is the only transit protection"
        );
        // allow_http = true models a debug build.
        assert!(cloud_sync::check_supabase_url_scheme("http://localhost:54321", true).is_ok());
        // Non-http(s) schemes are rejected in both modes.
        assert!(cloud_sync::check_supabase_url_scheme("ftp://x", true).is_err());
        assert!(cloud_sync::check_supabase_url_scheme("wss://x", false).is_err());
    }

    #[test]
    fn registry_path_is_shared_for_default_user_per_user_otherwise() {
        // The default user shares the standard registry so the desktop app and
        // community CLI see the same databases.
        let default = Args::parse_from(["nodespaced", "--user-id", "default"]);
        assert!(resolve_registry_path(&default)
            .unwrap()
            .ends_with("databases.toml"));
        // A non-default user (two-daemon dev harness) gets its own registry so the
        // two daemons don't race on one shared default.
        let smoke = Args::parse_from(["nodespaced", "--user-id", "smoke-a"]);
        assert!(resolve_registry_path(&smoke)
            .unwrap()
            .ends_with("databases-smoke-a.toml"));
    }

    // Serializes tests that mutate the process-wide `NODESPACE_HOME` / `NODESPACED_DB_PATH`
    // env vars — `cargo test` runs every test in this binary on a shared thread pool, so two
    // tests racing on the same process-global env var would flake or clobber each other's
    // expectations (the same class of bug CLAUDE.md's umask lesson warns about generally).
    static NODESPACE_HOME_ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// Restores a snapshotted env var on drop, so a test that mutates process-global
    /// state can't leave it mutated for whatever runs next even if an assertion panics.
    struct EnvVarRestore {
        key: &'static str,
        previous: Option<String>,
    }

    impl EnvVarRestore {
        fn snapshot(key: &'static str) -> Self {
            Self {
                key,
                previous: std::env::var(key).ok(),
            }
        }
    }

    impl Drop for EnvVarRestore {
        fn drop(&mut self) {
            match &self.previous {
                Some(v) => std::env::set_var(self.key, v),
                None => std::env::remove_var(self.key),
            }
        }
    }

    /// `resolve_db_path()` must fall through to `nodespace_daemon::nodespace_dir()` — and
    /// therefore honor `NODESPACE_HOME` — whenever `--db-path` is not given. Before this was
    /// fixed, the function read `$HOME` directly and ignored `NODESPACE_HOME` entirely, so an
    /// isolated test/dev harness silently resolved against the real user's home directory
    /// instead of the isolated one it asked for.
    #[test]
    fn resolve_db_path_honors_nodespace_home_when_no_explicit_db_path() {
        let _guard = NODESPACE_HOME_ENV_LOCK.lock().unwrap();
        let _restore_home = EnvVarRestore::snapshot("NODESPACE_HOME");
        let _restore_db_path = EnvVarRestore::snapshot("NODESPACED_DB_PATH");
        std::env::remove_var("NODESPACED_DB_PATH");
        std::env::set_var("NODESPACE_HOME", "/tmp/nodespaced-sync-test-nodespace-home");

        let args = Args::parse_from(["nodespaced"]);

        assert_eq!(
            resolve_db_path(&args).unwrap(),
            PathBuf::from("/tmp/nodespaced-sync-test-nodespace-home")
                .join(".nodespace")
                .join("daemon-sync-db"),
            "resolve_db_path must be built from NODESPACE_HOME, not the ambient $HOME"
        );
    }

    /// An explicit `--db-path` always wins over `NODESPACE_HOME` — the flag is a stronger,
    /// per-invocation override than the environment-wide one.
    #[test]
    fn resolve_db_path_prefers_an_explicit_db_path_over_nodespace_home() {
        let _guard = NODESPACE_HOME_ENV_LOCK.lock().unwrap();
        let _restore_home = EnvVarRestore::snapshot("NODESPACE_HOME");
        std::env::set_var("NODESPACE_HOME", "/tmp/nodespaced-sync-test-nodespace-home");

        let args = Args::parse_from(["nodespaced", "--db-path", "/tmp/explicit-db-path"]);

        assert_eq!(
            resolve_db_path(&args).unwrap(),
            PathBuf::from("/tmp/explicit-db-path")
        );
    }

    /// `resolve_socket_path()` must fall through to `nodespace_dir()` — and therefore
    /// honor `NODESPACE_HOME` — whenever `--socket` is not given, the same gap that
    /// `resolve_db_path` had before it was fixed.
    #[test]
    fn resolve_socket_path_honors_nodespace_home_when_no_explicit_socket() {
        let _guard = NODESPACE_HOME_ENV_LOCK.lock().unwrap();
        let _restore_home = EnvVarRestore::snapshot("NODESPACE_HOME");
        let _restore_socket = EnvVarRestore::snapshot("NODESPACED_SOCKET");
        std::env::remove_var("NODESPACED_SOCKET");
        std::env::set_var("NODESPACE_HOME", "/tmp/nodespaced-sync-test-nodespace-home");

        let args = Args::parse_from(["nodespaced"]);

        assert_eq!(
            resolve_socket_path(&args).unwrap(),
            PathBuf::from("/tmp/nodespaced-sync-test-nodespace-home")
                .join(".nodespace")
                .join(nodespace_proto::socket::daemon_socket_name(cfg!(
                    debug_assertions
                ))),
            "resolve_socket_path must be built from NODESPACE_HOME, not the ambient $HOME"
        );
    }

    /// An explicit `--socket` always wins over `NODESPACE_HOME`.
    #[test]
    fn resolve_socket_path_prefers_an_explicit_socket_over_nodespace_home() {
        let _guard = NODESPACE_HOME_ENV_LOCK.lock().unwrap();
        let _restore_home = EnvVarRestore::snapshot("NODESPACE_HOME");
        std::env::set_var("NODESPACE_HOME", "/tmp/nodespaced-sync-test-nodespace-home");

        let args = Args::parse_from(["nodespaced", "--socket", "/tmp/explicit.sock"]);

        assert_eq!(
            resolve_socket_path(&args).unwrap(),
            PathBuf::from("/tmp/explicit.sock")
        );
    }

    /// A `--user-id` containing a path separator must be rejected rather than used to
    /// synthesize a socket path that could escape the resolved base directory.
    #[test]
    fn resolve_socket_path_rejects_a_user_id_with_a_path_separator() {
        let _guard = NODESPACE_HOME_ENV_LOCK.lock().unwrap();
        let _restore_home = EnvVarRestore::snapshot("NODESPACE_HOME");
        std::env::set_var("NODESPACE_HOME", "/tmp/nodespaced-sync-test-nodespace-home");

        let args = Args::parse_from(["nodespaced", "--user-id", "../escape"]);

        assert!(resolve_socket_path(&args).is_err());
    }

    /// `resolve_registry_path()` must fall through to `nodespace_dir()` — and therefore
    /// honor `NODESPACE_HOME` — for a non-default `--user-id`, the same gap that
    /// `resolve_db_path` had before it was fixed.
    #[test]
    fn resolve_registry_path_honors_nodespace_home_for_a_non_default_user_id() {
        let _guard = NODESPACE_HOME_ENV_LOCK.lock().unwrap();
        let _restore_home = EnvVarRestore::snapshot("NODESPACE_HOME");
        std::env::set_var("NODESPACE_HOME", "/tmp/nodespaced-sync-test-nodespace-home");

        let args = Args::parse_from(["nodespaced", "--user-id", "alice"]);

        assert_eq!(
            resolve_registry_path(&args).unwrap(),
            PathBuf::from("/tmp/nodespaced-sync-test-nodespace-home")
                .join(".nodespace")
                .join("databases-alice.toml"),
            "resolve_registry_path must be built from NODESPACE_HOME, not the ambient $HOME"
        );
    }

    /// A `--user-id` containing a path separator must be rejected rather than used to
    /// synthesize a registry path that could escape the resolved base directory.
    #[test]
    fn resolve_registry_path_rejects_a_user_id_with_a_path_separator() {
        let _guard = NODESPACE_HOME_ENV_LOCK.lock().unwrap();
        let _restore_home = EnvVarRestore::snapshot("NODESPACE_HOME");
        std::env::set_var("NODESPACE_HOME", "/tmp/nodespaced-sync-test-nodespace-home");

        let args = Args::parse_from(["nodespaced", "--user-id", "../escape"]);

        assert!(resolve_registry_path(&args).is_err());
    }
}
