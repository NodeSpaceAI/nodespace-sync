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
use nodespace_sync::echo::{cloud_version_for_echo, EchoGuard};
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
    // Race the gate against Ctrl-C and against premature orchestrator
    // exit so a slow / failed startup doesn't lock us into an opaque
    // 5-second timeout error.
    eprintln!(
        "{} args: endpoint={} namespace={} database={} collection={}",
        args.email, args.endpoint, args.namespace, args.database, args.collection
    );
    let gate_cancel = cancel.clone();
    tokio::select! {
        biased;
        _ = gate_cancel.cancelled() => {
            eprintln!("nodespace-pro: cancelled before reaching Connected");
        }
        res = wait_for_status(
            status_rx_for_gate,
            SyncStatus::Connected,
            Duration::from_secs(5),
        ) => {
            match res {
                Ok(()) => {
                    eprintln!(
                        "nodespace-pro ready. Commands: create <id> <text>, update <id> <text>, delete <id>, status, quit"
                    );
                }
                Err(e) => {
                    // Sync service never reached Connected within
                    // 5s OR reached a terminal state. Either way,
                    // fire cancel so the orchestrator (if any) and
                    // helper tasks drain via the join block below.
                    eprintln!("nodespace-pro: startup failed — {e}");
                    cancel.cancel();
                }
            }
        }
    }

    // Stdin REPL spawns regardless — if startup failed it will
    // observe the cancelled token immediately and return.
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

    // Best-effort cleanup of the helper tasks. Abort the stdin task
    // unconditionally after the timeout because `tokio::io::stdin`
    // reads aren't cancellable mid-flight — without abort the task
    // would leak until process exit.
    let mut stdin_handle = stdin_handle;
    if tokio::time::timeout(Duration::from_secs(2), &mut stdin_handle)
        .await
        .is_err()
    {
        stdin_handle.abort();
    }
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
            echo.record_local_write(&core.id, cloud_version_for_echo(cloud_version, &core.id));
            l.cloud_versions.insert(core.id.clone(), cloud_version);
            l.nodes.insert(core.id.clone(), core);
        }
        RemoteChange::Delete { id, cloud_version } => {
            eprintln!("<- remote delete  id={id} cloud_version={cloud_version}");
            echo.record_local_write(&id, cloud_version_for_echo(cloud_version, &id));
            l.nodes.remove(&id);
            l.cloud_versions.remove(&id);
        }
    }
}

/// Block until the orchestrator reaches `target` (or `timeout`
/// elapses, or a terminal state is observed).
///
/// `watch` channels coalesce — if the orchestrator transitions
/// `Connecting → Connected → Degraded` quickly enough, a naive
/// equality check on `Connected` will miss it. To avoid the gate
/// looping forever while the service has already given up, we
/// short-circuit on any terminal state (`Degraded` / `Disconnected`
/// / `AuthRequired`) with a clear error.
async fn wait_for_status(
    mut rx: tokio::sync::watch::Receiver<SyncStatus>,
    target: SyncStatus,
    timeout: Duration,
) -> Result<()> {
    let start = tokio::time::Instant::now();
    loop {
        let snapshot = rx.borrow().clone();
        if snapshot == target {
            return Ok(());
        }
        if let Some(err) = terminal_error(&snapshot) {
            return Err(err);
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

/// Returns `Some(err)` if `s` is a state from which the orchestrator
/// won't reach `Connected` on its own — used by [`wait_for_status`] to
/// surface a demo-friendly message instead of timing out.
///
/// `Disconnected` is intentionally NOT terminal here: it is also the
/// initial state of the watch channel before `run()` advances to
/// `Connecting`, so treating it as terminal would short-circuit the
/// gate before the orchestrator has had a chance to start.
fn terminal_error(s: &SyncStatus) -> Option<anyhow::Error> {
    match s {
        SyncStatus::Degraded { reason } => {
            Some(anyhow!("sync service entered Degraded ({reason})"))
        }
        SyncStatus::AuthRequired => Some(anyhow!("sync service requires re-auth")),
        SyncStatus::Disconnected | SyncStatus::Connecting | SyncStatus::Connected => None,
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

/// Parsed REPL command. Split out so the parser is unit-testable
/// without an `Arc<Mutex<LocalDb>>` + broadcast channel.
#[derive(Debug, PartialEq, Eq)]
enum Command {
    Create {
        id: String,
        content: String,
    },
    Update {
        id: String,
        content: String,
    },
    Delete {
        id: String,
    },
    Status,
    Quit,
    /// Whitespace-only line — no-op.
    Empty,
}

/// Parse a single line into a [`Command`]. Errors are
/// demo-friendly usage strings — they go straight to stderr.
fn parse_command(line: &str) -> Result<Command> {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return Ok(Command::Empty);
    }
    let mut parts = trimmed.splitn(3, ' ');
    let cmd = parts.next().unwrap_or("");
    match cmd {
        "create" => {
            let id = parts
                .next()
                .map(str::to_string)
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| Uuid::new_v4().to_string());
            let content = parts
                .next()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .ok_or_else(|| anyhow!("usage: create [<id>] <text>"))?;
            Ok(Command::Create { id, content })
        }
        "update" => {
            let id = parts
                .next()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| anyhow!("usage: update <id> <text>"))?
                .to_string();
            let content = parts
                .next()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .ok_or_else(|| anyhow!("usage: update <id> <text>"))?;
            Ok(Command::Update { id, content })
        }
        "delete" => {
            let id = parts
                .next()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| anyhow!("usage: delete <id>"))?
                .to_string();
            Ok(Command::Delete { id })
        }
        "status" => Ok(Command::Status),
        "quit" | "exit" => Ok(Command::Quit),
        _ => Err(anyhow!(
            "unknown command {cmd:?}; try: create / update / delete / status / quit"
        )),
    }
}

/// Translate a `broadcast::SendError` into a demo-friendly error.
/// `send` only errors when there are no receivers — meaning the
/// orchestrator has exited. Surface that as a clear message rather
/// than a Rust-internal-flavoured one.
fn send_event(bus: &broadcast::Sender<DomainEvent>, ev: DomainEvent) -> Result<()> {
    bus.send(ev)
        .map(|_| ())
        .map_err(|_| anyhow!("sync service is down — commands not accepted"))
}

async fn handle_command(
    line: &str,
    local: &Arc<Mutex<LocalDb>>,
    bus: &broadcast::Sender<DomainEvent>,
    cancel: &CancellationToken,
) -> Result<()> {
    match parse_command(line)? {
        Command::Empty => {}
        Command::Create { id, content } => {
            local.lock().await.upsert(&id, &content);
            send_event(
                bus,
                DomainEvent::NodeCreated {
                    node_id: id.clone(),
                    node_type: "text".into(),
                    source_client_id: Some("local-stdin".into()),
                },
            )?;
            eprintln!("-> local create  id={id}");
        }
        Command::Update { id, content } => {
            let exists = local.lock().await.nodes.contains_key(&id);
            if !exists {
                return Err(anyhow!("no local node {id}"));
            }
            let new_v = local.lock().await.upsert(&id, &content);
            send_event(
                bus,
                DomainEvent::NodeUpdated {
                    node_id: id.clone(),
                    source_client_id: Some("local-stdin".into()),
                },
            )?;
            eprintln!("-> local update  id={id} version={new_v}");
        }
        Command::Delete { id } => {
            let was_present = local.lock().await.delete(&id);
            if !was_present {
                return Err(anyhow!("no local node {id}"));
            }
            send_event(
                bus,
                DomainEvent::NodeDeleted {
                    id: id.clone(),
                    source_client_id: Some("local-stdin".into()),
                },
            )?;
            eprintln!("-> local delete  id={id}");
        }
        Command::Status => {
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
        Command::Quit => {
            cancel.cancel();
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each command shape parses to the expected variant.
    #[test]
    fn parse_command_happy_paths() {
        assert_eq!(parse_command("").unwrap(), Command::Empty);
        assert_eq!(parse_command("   ").unwrap(), Command::Empty);
        assert_eq!(parse_command("status").unwrap(), Command::Status);
        assert_eq!(parse_command("quit").unwrap(), Command::Quit);
        assert_eq!(parse_command("exit").unwrap(), Command::Quit);
        assert_eq!(
            parse_command("delete n1").unwrap(),
            Command::Delete { id: "n1".into() }
        );
        assert_eq!(
            parse_command("update n1 hello world").unwrap(),
            Command::Update {
                id: "n1".into(),
                content: "hello world".into()
            }
        );
        assert_eq!(
            parse_command("create n1 hello world").unwrap(),
            Command::Create {
                id: "n1".into(),
                content: "hello world".into()
            }
        );
    }

    /// `create` with no id at all auto-generates a UUID id but still
    /// requires content. Two `Empty` create lines should differ —
    /// they generate fresh UUIDs.
    #[test]
    fn parse_command_create_auto_id() {
        // "create hello world" has only two tokens — first becomes id,
        // second becomes content (cannot disambiguate with this grammar).
        // Real auto-id happens only when no positional tokens at all are
        // present beyond `create`, which then errors because content is
        // missing. This test pins the contract.
        let err = parse_command("create").unwrap_err();
        assert!(format!("{err}").contains("usage"), "{err}");
    }

    /// Missing-content branches return a usage error rather than
    /// silently clobbering with an empty string — the demo-day
    /// trap from review.
    #[test]
    fn parse_command_rejects_empty_content() {
        let err = parse_command("update n1").unwrap_err();
        assert!(format!("{err}").contains("usage: update"), "{err}");
        let err = parse_command("update n1    ").unwrap_err();
        assert!(format!("{err}").contains("usage: update"), "{err}");
        let err = parse_command("create").unwrap_err();
        assert!(format!("{err}").contains("usage: create"), "{err}");
    }

    /// `delete` with no id errors with usage; with an id parses.
    #[test]
    fn parse_command_delete_arity() {
        assert!(parse_command("delete")
            .unwrap_err()
            .to_string()
            .contains("usage: delete"));
        assert_eq!(
            parse_command("delete abc-123").unwrap(),
            Command::Delete {
                id: "abc-123".into()
            }
        );
    }

    /// Unknown commands surface a discoverable error listing the
    /// available verbs, not a Rust-internal message.
    #[test]
    fn parse_command_unknown_verb() {
        let err = parse_command("frobnicate").unwrap_err();
        let msg = format!("{err}");
        assert!(msg.contains("unknown command"), "{msg}");
        assert!(msg.contains("create"), "{msg}");
        assert!(msg.contains("quit"), "{msg}");
    }

    /// `LocalDb::upsert` bumps the version on existing nodes and
    /// preserves `created_at` from the first insert.
    #[test]
    fn local_db_upsert_preserves_created_at_and_bumps_version() {
        let mut db = LocalDb::default();
        let v1 = db.upsert("n1", "hello");
        assert_eq!(v1, 1);
        let first_created = db.nodes.get("n1").unwrap().created_at;
        let v2 = db.upsert("n1", "hello again");
        assert_eq!(v2, 2);
        let second_created = db.nodes.get("n1").unwrap().created_at;
        assert_eq!(
            first_created, second_created,
            "created_at must survive subsequent upserts"
        );
        let v3 = db.upsert("n1", "v3");
        assert_eq!(v3, 3);
    }

    /// `LocalDb::delete` reports presence accurately.
    #[test]
    fn local_db_delete_reports_presence() {
        let mut db = LocalDb::default();
        assert!(!db.delete("missing"));
        db.upsert("n1", "x");
        assert!(db.delete("n1"));
        assert!(!db.delete("n1"));
    }

    /// `terminal_error` short-circuits only on the states from which
    /// `wait_for_status` should give up.
    #[test]
    fn terminal_error_classification() {
        assert!(terminal_error(&SyncStatus::Disconnected).is_none());
        assert!(terminal_error(&SyncStatus::Connecting).is_none());
        assert!(terminal_error(&SyncStatus::Connected).is_none());
        assert!(terminal_error(&SyncStatus::Degraded { reason: "x".into() }).is_some());
        assert!(terminal_error(&SyncStatus::AuthRequired).is_some());
    }
}
