//! `sync-bootstrap` — idempotently apply the cloud-side schema to a
//! SurrealDB namespace.
//!
//! The root password is read from the `NODESPACE_SYNC_ROOT_PASS`
//! environment variable, or — if unset — from stdin (interactive
//! prompt). It is intentionally **not** accepted as a CLI flag: passing
//! `--pass <secret>` would expose the cloud root credential to other
//! users on the host via `ps`/`/proc/<pid>/cmdline`.
//!
//! Usage (env-supplied password):
//! ```text
//! NODESPACE_SYNC_ROOT_PASS='...' sync-bootstrap \
//!     --endpoint wss://demo.surreal.cloud \
//!     --namespace nodespace_demo \
//!     --database main \
//!     --user root
//! ```
//!
//! Usage (interactive prompt — useful for local `surreal start`):
//! ```text
//! sync-bootstrap \
//!     --endpoint ws://127.0.0.1:8001 \
//!     --namespace nodespace_demo \
//!     --database main \
//!     --user root
//! # Root password (env NODESPACE_SYNC_ROOT_PASS or stdin):
//! ```
//!
//! Re-running against an already-bootstrapped namespace is a no-op
//! (acceptance criterion for issue #27).

use std::io::{self, BufRead, Write};

use anyhow::{anyhow, Context, Result};
use clap::Parser;
use nodespace_sync::bootstrap;
use surrealdb::engine::any;
use surrealdb::opt::auth::Root;
use tracing::info;
use tracing_subscriber::EnvFilter;

const PASS_ENV: &str = "NODESPACE_SYNC_ROOT_PASS";

#[derive(Debug, Parser)]
#[command(
    name = "sync-bootstrap",
    about = "Apply the NodeSpace cloud-side schema (Path A) to a SurrealDB namespace",
    long_about = None,
)]
struct Args {
    /// SurrealDB endpoint, e.g. `wss://demo.surreal.cloud` or `ws://127.0.0.1:8001`.
    #[arg(long, env = "NODESPACE_SYNC_ENDPOINT")]
    endpoint: String,

    /// Target namespace (created if missing).
    #[arg(long, env = "NODESPACE_SYNC_NAMESPACE")]
    namespace: String,

    /// Target database (created if missing).
    #[arg(long, env = "NODESPACE_SYNC_DATABASE")]
    database: String,

    /// Root username for the SurrealDB instance.
    #[arg(long, env = "NODESPACE_SYNC_ROOT_USER")]
    user: String,
}

/// Read the root password from `NODESPACE_SYNC_ROOT_PASS` or stdin.
/// Never accept it as a CLI flag — `ps` would leak it on shared hosts.
fn read_root_password() -> Result<String> {
    if let Ok(p) = std::env::var(PASS_ENV) {
        if !p.is_empty() {
            return Ok(p);
        }
    }
    let mut stderr = io::stderr().lock();
    write!(
        stderr,
        "Root password (env {PASS_ENV} unset; reading from stdin): "
    )?;
    stderr.flush()?;
    let mut line = String::new();
    io::stdin().lock().read_line(&mut line)?;
    let trimmed = line.trim_end_matches(['\n', '\r']).to_string();
    if trimmed.is_empty() {
        return Err(anyhow!(
            "no root password supplied via env {PASS_ENV} or stdin"
        ));
    }
    Ok(trimmed)
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    let password = read_root_password()?;

    info!(
        endpoint = %args.endpoint,
        namespace = %args.namespace,
        database = %args.database,
        "connecting to SurrealDB"
    );

    let db = any::connect(&args.endpoint)
        .await
        .with_context(|| format!("connect to {}", args.endpoint))?;

    db.signin(Root {
        username: args.user.clone(),
        password,
    })
    .await
    .context("root signin")?;

    db.use_ns(&args.namespace)
        .use_db(&args.database)
        .await
        .with_context(|| format!("use_ns({})/use_db({})", args.namespace, args.database))?;

    bootstrap::apply_schema(&db)
        .await
        .context("apply cloud schema")?;

    info!(
        namespace = %args.namespace,
        database = %args.database,
        "bootstrap complete"
    );

    Ok(())
}
