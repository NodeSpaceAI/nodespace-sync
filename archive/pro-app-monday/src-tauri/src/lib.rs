//! NodeSpace Pro — Tauri desktop app with cloud sync.
//!
//! Boots a local `nodespace_core::NodeService` + a `CloudSyncService`
//! against a SurrealDB Cloud (or local bootstrap) endpoint. Two users
//! running this app against the same namespace see each other's
//! nodes propagate in real time through the existing sync pipeline
//! (push #12 + pull #13 + echo gate #3 + stamping #28 +
//! orchestrator #15).
//!
//! ## Per-user isolation
//!
//! The app is invoked with `--user <name>` (default: `default`).
//! Each user gets:
//! - their own local SurrealKV at
//!   `<data_dir>/nodespace-pro/<user>/db`
//! - their own dev-auth identity (`<user>@local`)
//! - the same cloud namespace + collection tag
//!
//! That's enough for two-window cross-user sync on one machine.
//! Cross-machine works once `--endpoint` points at a shared cloud.
//!
//! ## Auth status (Monday delivery)
//!
//! dev-auth signup/signin only. OAuth PKCE (#11) lands on Day 2
//! and replaces the email/password form in the UI.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use clap::Parser;
use nodespace_core::{EventEnvelope, Node, NodeFilter, NodeService, NodeUpdate, SurrealStore};
use nodespace_sync::echo::EchoGuard;

mod auth;
use auth::Pkce;
use nodespace_sync::pull::RemoteChange;
use nodespace_sync::push::event_consumer::FetchedStamped;
use nodespace_sync::push::{AccessTagStamper, StampedNode, SyncStampConfig};
use nodespace_sync::{CloudSyncConfig, CloudSyncService, SyncStatus};
use serde::Serialize;
use surrealdb::engine::any;
use tauri::{AppHandle, Emitter, Manager};
use tokio::sync::{watch, Mutex};
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

/// CLI arguments. The Tauri app accepts these straight from
/// `std::env::args()` — we parse them before building the Tauri
/// builder so the per-user data dir is known up-front.
#[derive(Parser, Debug, Clone)]
#[command(name = "nodespace-pro", about = "NodeSpace Pro desktop app")]
struct Args {
    /// User identity. Picks the data dir + dev-auth email; two
    /// instances with different `--user` values can sync against
    /// the same cloud namespace.
    #[arg(long, env = "NODESPACE_PRO_USER", default_value = "default")]
    user: String,
    /// SurrealDB cloud (or local bootstrap) WebSocket endpoint.
    #[arg(
        long,
        env = "NODESPACE_PRO_ENDPOINT",
        default_value = "ws://127.0.0.1:8001"
    )]
    endpoint: String,
    /// Cloud namespace (bootstrapped via `sync-bootstrap`).
    #[arg(
        long,
        env = "NODESPACE_PRO_NAMESPACE",
        default_value = "nodespace_demo"
    )]
    namespace: String,
    #[arg(long, env = "NODESPACE_PRO_DATABASE", default_value = "main")]
    database: String,
    /// Collection tag. Two users must share at least one collection
    /// to see each other's nodes (cloud RLS gate). Same value for
    /// every demo participant by default.
    #[arg(long, env = "NODESPACE_PRO_COLLECTION", default_value = "col:demo")]
    collection: String,
    /// Cloud-worker base URL for OAuth PKCE sign-in.
    #[arg(
        long,
        env = "NODESPACE_PRO_WORKER_URL",
        default_value = "http://127.0.0.1:8787"
    )]
    worker_url: String,
}

/// Tauri-side state. Cloned into command handlers via
/// `tauri::State<AppState>`. `node_service` is the user-tagged
/// instance for UI-driven writes; the orchestrator owns its own
/// sync-tagged clone internally.
struct AppState {
    node_service: Arc<NodeService>,
    status_rx: watch::Receiver<SyncStatus>,
    args: Args,
}

/// Lightweight serializable view emitted to the frontend. The full
/// `nodespace_core::Node` carries fields the minimal UI doesn't need.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct NodeView {
    id: String,
    content: String,
    version: i64,
    modified_at: String,
}

impl From<&Node> for NodeView {
    fn from(n: &Node) -> Self {
        NodeView {
            id: n.id.clone(),
            content: n.content.clone(),
            version: n.version,
            modified_at: n.modified_at.to_rfc3339(),
        }
    }
}

#[tauri::command]
async fn list_nodes(state: tauri::State<'_, AppState>) -> Result<Vec<NodeView>, String> {
    let nodes = state
        .node_service
        .query_nodes(NodeFilter {
            node_type: Some("text".into()),
            ..Default::default()
        })
        .await
        .map_err(|e| e.to_string())?;
    Ok(nodes.iter().map(NodeView::from).collect())
}

#[tauri::command]
async fn create_node(content: String, state: tauri::State<'_, AppState>) -> Result<String, String> {
    let now = chrono::Utc::now();
    let node = Node {
        id: uuid::Uuid::new_v4().to_string(),
        node_type: "text".into(),
        content,
        version: 1,
        created_at: now,
        modified_at: now,
        properties: serde_json::json!({}),
        mentions: vec![],
        mentioned_in: vec![],
        title: None,
        lifecycle_status: "active".into(),
    };
    state
        .node_service
        .create_node(node)
        .await
        .map_err(|e| e.to_string())
}

#[tauri::command]
async fn update_node(
    id: String,
    content: String,
    state: tauri::State<'_, AppState>,
) -> Result<(), String> {
    let existing = state
        .node_service
        .get_node(&id)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("node {id} not found"))?;
    state
        .node_service
        .update_node(
            &id,
            existing.version,
            NodeUpdate {
                content: Some(content),
                ..Default::default()
            },
        )
        .await
        .map_err(|e| e.to_string())?;
    Ok(())
}

#[tauri::command]
async fn delete_node(id: String, state: tauri::State<'_, AppState>) -> Result<(), String> {
    let existing = state
        .node_service
        .get_node(&id)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("node {id} not found"))?;
    state
        .node_service
        .delete_node(&id, existing.version)
        .await
        .map_err(|e| e.to_string())?;
    Ok(())
}

#[tauri::command]
async fn sync_status(state: tauri::State<'_, AppState>) -> Result<String, String> {
    Ok(format!("{:?}", state.status_rx.borrow().clone()))
}

#[tauri::command]
async fn whoami(state: tauri::State<'_, AppState>) -> Result<WhoAmI, String> {
    Ok(WhoAmI {
        user: state.args.user.clone(),
        namespace: state.args.namespace.clone(),
        collection: state.args.collection.clone(),
    })
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct WhoAmI {
    user: String,
    namespace: String,
    collection: String,
}

/// Per-user data dir: `<data_local_dir>/nodespace-pro/<user>`.
fn user_data_dir(user: &str) -> Result<PathBuf> {
    let base =
        dirs::data_local_dir().ok_or_else(|| anyhow!("no platform data_local_dir available"))?;
    let dir = base.join("nodespace-pro").join(user);
    std::fs::create_dir_all(&dir).with_context(|| format!("create_dir_all {}", dir.display()))?;
    Ok(dir)
}

/// Spawn the CloudSyncService and event bridges. Called from
/// Tauri's `setup` closure.
async fn bring_up_sync(
    app: AppHandle,
    args: Args,
    node_service: Arc<NodeService>,
    status_tx: watch::Sender<SyncStatus>,
    cancel: CancellationToken,
) -> Result<()> {
    info!(user = %args.user, worker = %args.worker_url, "nodespace-pro: signing in via OAuth PKCE");
    let pkce = Pkce {
        worker_url: args.worker_url.clone(),
        user_hint: args.user.clone(),
        timeout: Duration::from_secs(300),
    };
    let outcome = pkce.run().await.context("PKCE sign-in")?;

    let db = any::connect(&args.endpoint)
        .await
        .with_context(|| format!("connect {}", args.endpoint))?;
    db.use_ns(&args.namespace)
        .use_db(&args.database)
        .await
        .context("use_ns/use_db")?;
    db.authenticate(outcome.jwt)
        .await
        .context("authenticate with PKCE-minted JWT")?;

    // Subscribe to the local broadcast BEFORE building the sync
    // service so no events fired during init are lost.
    let domain_events = node_service.subscribe_to_events();

    // Push-side stamper: stamps every cloud-bound node with the
    // configured `collection` tag. User tag is derived from the
    // dev-auth email so two users get distinct user tags.
    let stamper = Arc::new(AccessTagStamper::new(SyncStampConfig {
        user_tag: format!("user:{}", args.user),
        default_collection_tags: vec![args.collection.clone()],
    }));

    // For the apply closure we need a NodeService instance tagged
    // with `source_client_id = "sync-service"` so the L1 echo gate
    // on push catches the local broadcast that our own apply
    // produces.
    let sync_service_local: Arc<NodeService> = Arc::new(node_service.with_client("sync-service"));
    let echo = Arc::new(EchoGuard::new());

    let fetch_node_service = node_service.clone();
    let fetch_stamper = stamper.clone();
    let fetch_state: Arc<Mutex<std::collections::HashMap<String, i64>>> =
        Arc::new(Mutex::new(std::collections::HashMap::new()));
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

    // Bridge the orchestrator's watch channel to the Tauri event
    // bus (so the UI's status pill updates live).
    let mut svc_status_rx = svc.subscribe_status();
    let app_for_status = app.clone();
    let status_cancel = cancel.clone();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = status_cancel.cancelled() => return,
                changed = svc_status_rx.changed() => {
                    if changed.is_err() { return; }
                    let s = svc_status_rx.borrow().clone();
                    let _ = status_tx.send(s.clone());
                    let _ = app_for_status.emit("sync:status", format!("{:?}", s));
                }
            }
        }
    });

    // Spawn the orchestrator. Errors / Degraded states surface via
    // the watch channel above; this task just keeps the JoinHandle
    // alive so panics don't go unnoticed.
    tokio::spawn(async move {
        match svc.run().await {
            Ok(()) => info!("nodespace-pro: orchestrator exited cleanly"),
            Err(e) => error!(error = %e, "nodespace-pro: orchestrator returned error"),
        }
    });

    // Bridge NodeService domain events to the frontend so it can
    // refresh on local writes (including the writes the sync apply
    // closure makes when a remote change lands).
    let mut event_rx = node_service.subscribe_to_events();
    let app_for_events = app.clone();
    let events_cancel = cancel;
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = events_cancel.cancelled() => return,
                ev = event_rx.recv() => {
                    match ev {
                        Ok(envelope) => emit_event(&app_for_events, &envelope),
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                            warn!(missed = n, "frontend event bridge lagged");
                        }
                        Err(_) => return,
                    }
                }
            }
        }
    });

    Ok(())
}

/// Apply a pulled `RemoteChange` to the local DB via the
/// sync-tagged `NodeService`. Also updates the
/// `(node_id -> expected_cloud_version)` map so the push side knows
/// what version to OCC-UPDATE against next time, and records
/// `local_written` into the echo cache so the resulting domain
/// event doesn't round-trip back to cloud.
async fn apply_remote(
    ns: &Arc<NodeService>,
    state: &Arc<Mutex<std::collections::HashMap<String, i64>>>,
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
            // Try update first; if the node doesn't exist locally, create it.
            let existing = ns.get_node(&id).await.ok().flatten();
            let outcome = if let Some(existing) = existing {
                ns.update_node(
                    &id,
                    existing.version,
                    NodeUpdate {
                        content: Some(core.content.clone()),
                        ..Default::default()
                    },
                )
                .await
                .map(|_| ())
            } else {
                ns.create_node(core).await.map(|_| ())
            };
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
    }
}

/// Emit a refresh event for the UI. The frontend re-fetches its
/// list rather than try to apply a diff — small N for the demo,
/// cheap.
fn emit_event(app: &AppHandle, envelope: &EventEnvelope) {
    use nodespace_core::DomainEvent::*;
    let kind = match &envelope.event {
        NodeCreated { .. } | NodeUpdated { .. } | NodeDeleted { .. } => "node",
        RelationshipCreated { .. } | RelationshipUpdated { .. } | RelationshipDeleted { .. } => {
            "relationship"
        }
    };
    let _ = app.emit("node:changed", kind);
}

/// Tauri entry point.
pub fn run() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .try_init()
        .ok();

    // Parse CLI args. clap-derive handles `--help` + reports
    // parse failures to stderr; bail before Tauri boots.
    let args = Args::parse();
    let user_dir = match user_data_dir(&args.user) {
        Ok(d) => d,
        Err(e) => {
            eprintln!("nodespace-pro: failed to resolve user data dir: {e}");
            std::process::exit(1);
        }
    };
    info!(user = %args.user, dir = %user_dir.display(), "nodespace-pro: starting");

    let cancel = CancellationToken::new();
    let cancel_for_setup = cancel.clone();

    // Initial status channel (Disconnected). Replaced with the
    // sync service's channel once setup completes; the frontend
    // pill defaults to "Disconnected" until then.
    let (status_tx, status_rx) = watch::channel(SyncStatus::Disconnected);

    tauri::Builder::default()
        .plugin(tauri_plugin_opener::init())
        .plugin(tauri_plugin_dialog::init())
        .setup(move |app| {
            let handle = app.handle().clone();
            let args = args.clone();
            let user_dir = user_dir.clone();
            let status_tx = status_tx.clone();
            let status_rx = status_rx.clone();
            let cancel = cancel_for_setup.clone();
            tauri::async_runtime::spawn(async move {
                match init_app(handle.clone(), args, user_dir, status_tx, cancel).await {
                    Ok(state) => {
                        // `Manager::manage` returns `bool` in Tauri 2 (true if a value
                        // for this type was already stored — usually false on first
                        // call). Discard either way.
                        let _ = handle.manage(state);
                    }
                    Err(e) => {
                        error!(error = %e, "init_app failed");
                        let _ = handle.emit("sync:status", format!("InitFailed: {e}"));
                    }
                }
            });
            // Manage the initial Disconnected status receiver so commands
            // can always look up *some* state, even before init finishes.
            // It gets replaced when `init_app` succeeds.
            let _ = status_rx;
            Ok(())
        })
        .on_window_event(move |_window, ev| {
            if let tauri::WindowEvent::Destroyed = ev {
                cancel.cancel();
            }
        })
        .invoke_handler(tauri::generate_handler![
            list_nodes,
            create_node,
            update_node,
            delete_node,
            sync_status,
            whoami,
        ])
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}

async fn init_app(
    app: AppHandle,
    args: Args,
    user_dir: PathBuf,
    status_tx: watch::Sender<SyncStatus>,
    cancel: CancellationToken,
) -> Result<AppState> {
    // Local DB lives in a per-user data dir so two instances on
    // the same machine don't race on the SurrealKV lock.
    let db_path = user_dir.join("db");
    info!(db = %db_path.display(), "opening local SurrealStore");
    let mut store = Arc::new(SurrealStore::new(db_path).await?);
    let node_service = Arc::new(
        NodeService::new(&mut store)
            .await?
            .with_client("tauri-main"),
    );

    let status_rx = status_tx.subscribe();

    // Bring up the sync service. Failure here logs but doesn't
    // bring down the app — the user can still browse/edit local
    // nodes; the status pill shows the error.
    let cancel_for_sync = cancel.clone();
    let node_service_for_sync = node_service.clone();
    let args_for_sync = args.clone();
    tokio::spawn(async move {
        if let Err(e) = bring_up_sync(
            app.clone(),
            args_for_sync,
            node_service_for_sync,
            status_tx,
            cancel_for_sync,
        )
        .await
        {
            error!(error = %e, "bring_up_sync failed");
            let _ = app.emit("sync:status", format!("SyncBringupFailed: {e}"));
        }
    });

    // Give the spawn a beat so the initial Connecting status reaches the UI.
    tokio::time::sleep(Duration::from_millis(50)).await;

    Ok(AppState {
        node_service,
        status_rx,
        args,
    })
}
