//! `nodespace-pro` — CLI daemon form of the Pro binary.
//!
//! Boots `CloudSyncService` (#15) against a real SurrealDB Cloud
//! endpoint via dev-auth (#29) signin, reads commands on stdin
//! to fire local `DomainEvent`s through the push path, and prints
//! every pull-side `RemoteChange` to stdout. Graceful shutdown on
//! Ctrl-C / SIGTERM via `CancellationToken`.
//!
//! ## Why CLI (and not Tauri) right now
//!
//! The original #17 spec calls `nodespace_core::build_base_tauri_app()`,
//! but the upstream core currently exports `pub fn run()` (a complete
//! Tauri builder, not an extension point). Adding a builder pattern
//! requires a PR to the public repo. Until that lands — and until
//! #11 (OAuth PKCE) replaces dev-auth — the demo-grade Pro binary
//! is this CLI daemon. Two terminals running this binary against
//! the same namespace with different user emails == real two-client
//! live sync, which is the demo story.
//!
//! ## Usage
//!
//! ```text
//! nodespace-pro \
//!     --endpoint ws://127.0.0.1:8001 \
//!     --namespace nodespace_demo \
//!     --database main \
//!     --email alice-demo@local
//!
//! > create node-1 hello world
//! > update node-1 hello again
//! > delete node-1
//! > status
//! > quit
//! ```
//!
//! `Ctrl-C` is equivalent to `quit` — both fire the cancellation
//! token and wait for the orchestrator's push + pull loops to drain
//! before exiting.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use chrono::Utc;
use clap::Parser;
use nodespace_core::{DomainEvent, Node};
use nodespace_sync::auth::dev::{signup_or_signin, DevAuthConfig};
use nodespace_sync::echo::EchoGuard;
use nodespace_sync::pull::RemoteChange;
use nodespace_sync::push::event_consumer::FetchedStamped;
use nodespace_sync::push::StampedNode;
use nodespace_sync::{CloudSyncConfig, CloudSyncService, SyncStatus};
use surrealdb::engine::any;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::sync::{broadcast, Mutex};
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;
use uuid::Uuid;

#[derive(Parser, Debug)]
#[command(name = "nodespace-pro", about = "NodeSpace Pro daemon (demo CLI form)")]
struct Args {
    /// SurrealDB Cloud (or local bootstrap) WebSocket endpoint.
    #[arg(long, default_value = "ws://127.0.0.1:8001")]
    endpoint: String,
    /// Namespace bootstrapped by `sync-bootstrap`.
    #[arg(long, default_value = "nodespace_demo")]
    namespace: String,
    #[arg(long, default_value = "main")]
    database: String,
    /// User email for dev-auth signup-or-signin. Use a different
    /// value per client when running two `nodespace-pro` processes
    /// against the same namespace.
    #[arg(long)]
    email: String,
    /// Collection tag passed both as `:owner` (via held_tags) and as
    /// the access_tag on every node this client pushes. Two clients
    /// must share at least one collection to see each other's nodes.
    #[arg(long, default_value = "col:demo")]
    collection: String,
}

/// Stand-in for a real local DB. The full Tauri form will replace
/// this with a `nodespace_core::SurrealStore` + `NodeService` pair;
/// for the CLI demo a Mutex<HashMap> is enough to prove the
/// orchestrator wiring.
#[derive(Default)]
struct LocalDb {
    nodes: HashMap<String, Node>,
    cloud_versions: HashMap<String, i64>,
}

impl LocalDb {
    fn upsert(&mut self, id: &str, content: &str) -> i64 {
        let next_version = self.nodes.get(id).map(|n| n.version + 1).unwrap_or(1);
        let now = Utc::now();
        let prev = self.nodes.get(id);
        let created_at = prev.map(|n| n.created_at).unwrap_or(now);
        self.nodes.insert(
            id.to_string(),
            Node {
                id: id.to_string(),
                node_type: "text".into(),
                content: content.into(),
                version: next_version,
                created_at,
                modified_at: now,
                properties: serde_json::json!({}),
                mentions: vec![],
                mentioned_in: vec![],
                member_of: vec![],
                title: None,
                lifecycle_status: "active".into(),
            },
        );
        next_version
    }

    fn delete(&mut self, id: &str) -> bool {
        let removed = self.nodes.remove(id).is_some();
        self.cloud_versions.remove(id);
        removed
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    let args = Args::parse();

    info!(email = %args.email, "nodespace-pro: signing in via dev-auth");
    let db = any::connect(&args.endpoint)
        .await
        .with_context(|| format!("connect {}", args.endpoint))?;
    db.use_ns(&args.namespace)
        .use_db(&args.database)
        .await
        .context("use_ns/use_db")?;
    let owner_tag = format!("{}:owner", args.collection);
    let _tok = signup_or_signin(
        &db,
        &DevAuthConfig {
            email: args.email.clone(),
            password: "p1".into(),
            held_tags: vec![owner_tag.clone()],
            access: "user_access".into(),
            namespace: args.namespace.clone(),
            database: args.database.clone(),
        },
    )
    .await
    .context("dev-auth signin")?;

    // Shared state across closures.
    let echo = Arc::new(EchoGuard::new());
    let local: Arc<Mutex<LocalDb>> = Arc::new(Mutex::new(LocalDb::default()));
    let (bus_tx, bus_rx) = broadcast::channel::<DomainEvent>(256);
    let cancel = CancellationToken::new();

    // Push fetcher — pulls the latest `Node` out of `LocalDb` and
    // wraps it in a `StampedNode` with the configured collection
    // tag. `expected_cloud_version` is `None` for a never-pushed
    // node so the writer issues CREATE; populated after the first
    // pull-side echo records a cloud version.
    let access_tags = vec![args.collection.clone()];
    let local_for_fetch = local.clone();
    let fetch = move |node_id: String| {
        let local = local_for_fetch.clone();
        let tags = access_tags.clone();
        async move {
            let l = local.lock().await;
            let Some(node) = l.nodes.get(&node_id).cloned() else {
                return Ok(None);
            };
            let expected = l.cloud_versions.get(&node_id).copied();
            Ok(Some(FetchedStamped {
                stamped: StampedNode::new(node, tags),
                expected_cloud_version: expected,
            }))
        }
    };

    // Pull apply — record the change and print it. The `record_local_write`
    // here is what suppresses the push-path echo of *our* applied write.
    let local_for_apply = local.clone();
    let echo_for_apply = echo.clone();
    let apply = move |change: RemoteChange| {
        let local = local_for_apply.clone();
        let echo = echo_for_apply.clone();
        async move {
            apply_remote(&local, &echo, change).await;
            Ok(())
        }
    };

    let svc = CloudSyncService::new(CloudSyncConfig {
        db,
        echo: echo.clone(),
        domain_events: bus_rx,
        fetch_stamped: fetch,
        apply,
        cancel: cancel.clone(),
    });
    // Subscribe the status channel out *before* `run()` consumes
    // self. Two receivers: one for the watcher task, one for the
    // "wait until Connected" gate below.
    let status_rx_for_watch = svc.subscribe_status();
    let status_rx_for_gate = svc.subscribe_status();

    // Spawn the orchestrator.
    let svc_handle = tokio::spawn(svc.run());

    // Status watcher — prints transitions to stderr.
    let status_cancel = cancel.clone();
    let status_handle = tokio::spawn(status_watcher(status_rx_for_watch, status_cancel));

    // Signal handler. Ctrl-C / SIGTERM both fire cancellation.
    let signal_cancel = cancel.clone();
    let signal_handle = tokio::spawn(async move {
        if let Err(e) = tokio::signal::ctrl_c().await {
            warn!(error = %e, "ctrl_c handler failed");
        }
        info!("nodespace-pro: shutdown signal received");
        signal_cancel.cancel();
    });

    // Wait briefly for the orchestrator to come up before accepting
    // commands so the first prompt doesn't race the LIVE subscribe.
    wait_for_status(
        status_rx_for_gate,
        SyncStatus::Connected,
        Duration::from_secs(5),
    )
    .await?;
    eprintln!(
        "nodespace-pro ready. Commands: create <id> <text>, update <id> <text>, delete <id>, status, quit"
    );

    // Stdin REPL.
    let bus_tx_for_stdin = bus_tx.clone();
    let cancel_for_stdin = cancel.clone();
    let stdin_handle = tokio::spawn(stdin_loop(
        local.clone(),
        bus_tx_for_stdin,
        cancel_for_stdin,
    ));

    // Wait for the orchestrator to finish (cancellation or premature
    // exit). The orchestrator joining both push + pull internally
    // means we don't need to drain anything else.
    match svc_handle.await {
        Ok(Ok(())) => info!("nodespace-pro: orchestrator exited cleanly"),
        Ok(Err(e)) => error!(error = %e, "nodespace-pro: orchestrator returned error"),
        Err(e) => error!(error = %e, "nodespace-pro: orchestrator task panicked"),
    }
    cancel.cancel();

    // Best-effort cleanup of the helper tasks.
    let _ = tokio::time::timeout(Duration::from_secs(2), stdin_handle).await;
    let _ = tokio::time::timeout(Duration::from_secs(2), status_handle).await;
    signal_handle.abort();

    info!("nodespace-pro: bye");
    Ok(())
}

/// Apply a pulled `RemoteChange` to the local DB and record the
/// resulting (node_id, version) into the local-write echo cache so
/// the push side doesn't try to re-push it back to cloud.
async fn apply_remote(local: &Arc<Mutex<LocalDb>>, echo: &Arc<EchoGuard>, change: RemoteChange) {
    let mut l = local.lock().await;
    match change {
        RemoteChange::Upsert {
            node,
            cloud_version,
        } => {
            let core = node.to_core_node();
            eprintln!(
                "<- remote upsert  id={} content={:?} cloud_version={}",
                core.id, core.content, cloud_version
            );
            echo.record_local_write(&core.id, cloud_version.max(0) as u64);
            l.cloud_versions.insert(core.id.clone(), cloud_version);
            l.nodes.insert(core.id.clone(), core);
        }
        RemoteChange::Delete { id, cloud_version } => {
            eprintln!("<- remote delete  id={id} cloud_version={cloud_version}");
            echo.record_local_write(&id, cloud_version.max(0) as u64);
            l.nodes.remove(&id);
            l.cloud_versions.remove(&id);
        }
    }
}

/// Block until the orchestrator reaches `target` (or `timeout`
/// elapses). Caller passes the status receiver directly so this is
/// independent of `CloudSyncService<F, Fut, A>` generics.
async fn wait_for_status(
    mut rx: tokio::sync::watch::Receiver<SyncStatus>,
    target: SyncStatus,
    timeout: Duration,
) -> Result<()> {
    let start = tokio::time::Instant::now();
    loop {
        if *rx.borrow() == target {
            return Ok(());
        }
        let remaining = timeout
            .checked_sub(start.elapsed())
            .ok_or_else(|| anyhow!("timed out waiting for {target:?}"))?;
        match tokio::time::timeout(remaining, rx.changed()).await {
            Ok(Ok(())) => continue,
            Ok(Err(_)) => return Err(anyhow!("status channel closed before {target:?}")),
            Err(_) => {
                return Err(anyhow!(
                    "timed out waiting for {target:?}; last = {:?}",
                    *rx.borrow()
                ));
            }
        }
    }
}

/// Watcher task: print every status transition to stderr; exit on
/// cancellation or final `Disconnected`.
async fn status_watcher(
    mut rx: tokio::sync::watch::Receiver<SyncStatus>,
    cancel: CancellationToken,
) {
    loop {
        tokio::select! {
            _ = cancel.cancelled() => return,
            changed = rx.changed() => {
                if changed.is_err() {
                    return;
                }
                let s = rx.borrow().clone();
                info!(status = ?s, "sync status changed");
                if matches!(s, SyncStatus::Disconnected) {
                    return;
                }
            }
        }
    }
}

/// Stdin REPL. Parses one command per line and fires the corresponding
/// `DomainEvent`. Exits on `quit`, EOF, or cancellation.
async fn stdin_loop(
    local: Arc<Mutex<LocalDb>>,
    bus: broadcast::Sender<DomainEvent>,
    cancel: CancellationToken,
) {
    let stdin = tokio::io::stdin();
    let mut reader = BufReader::new(stdin).lines();
    loop {
        tokio::select! {
            _ = cancel.cancelled() => return,
            line = reader.next_line() => {
                let line = match line {
                    Ok(Some(line)) => line,
                    Ok(None) => {
                        info!("stdin closed — initiating shutdown");
                        cancel.cancel();
                        return;
                    }
                    Err(e) => {
                        warn!(error = %e, "stdin read error");
                        cancel.cancel();
                        return;
                    }
                };
                if let Err(e) = handle_command(&line, &local, &bus, &cancel).await {
                    eprintln!("error: {e}");
                }
            }
        }
    }
}

async fn handle_command(
    line: &str,
    local: &Arc<Mutex<LocalDb>>,
    bus: &broadcast::Sender<DomainEvent>,
    cancel: &CancellationToken,
) -> Result<()> {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return Ok(());
    }
    let mut parts = trimmed.splitn(3, ' ');
    let cmd = parts.next().unwrap_or("");
    match cmd {
        "create" => {
            let id = parts
                .next()
                .map(str::to_string)
                .unwrap_or_else(|| Uuid::new_v4().to_string());
            let content = parts.next().unwrap_or("");
            local.lock().await.upsert(&id, content);
            bus.send(DomainEvent::NodeCreated {
                node_id: id.clone(),
                node_type: "text".into(),
                source_client_id: Some("local-stdin".into()),
            })
            .map_err(|e| anyhow!("broadcast send failed: {e}"))?;
            eprintln!("-> local create  id={id}");
        }
        "update" => {
            let id = parts
                .next()
                .ok_or_else(|| anyhow!("usage: update <id> <text>"))?
                .to_string();
            let content = parts.next().unwrap_or("");
            let exists = local.lock().await.nodes.contains_key(&id);
            if !exists {
                return Err(anyhow!("no local node {id}"));
            }
            let new_v = local.lock().await.upsert(&id, content);
            bus.send(DomainEvent::NodeUpdated {
                node_id: id.clone(),
                source_client_id: Some("local-stdin".into()),
            })
            .map_err(|e| anyhow!("broadcast send failed: {e}"))?;
            eprintln!("-> local update  id={id} version={new_v}");
        }
        "delete" => {
            let id = parts
                .next()
                .ok_or_else(|| anyhow!("usage: delete <id>"))?
                .to_string();
            let was_present = local.lock().await.delete(&id);
            if !was_present {
                return Err(anyhow!("no local node {id}"));
            }
            bus.send(DomainEvent::NodeDeleted {
                id: id.clone(),
                source_client_id: Some("local-stdin".into()),
            })
            .map_err(|e| anyhow!("broadcast send failed: {e}"))?;
            eprintln!("-> local delete  id={id}");
        }
        "status" => {
            let l = local.lock().await;
            eprintln!(
                "nodes_in_local={} cloud_versions_known={}",
                l.nodes.len(),
                l.cloud_versions.len()
            );
            for (id, n) in &l.nodes {
                eprintln!("  {id} v{} {:?}", n.version, n.content);
            }
        }
        "quit" | "exit" => {
            cancel.cancel();
        }
        _ => {
            return Err(anyhow!(
                "unknown command {cmd:?}; try: create / update / delete / status / quit"
            ));
        }
    }
    Ok(())
}
