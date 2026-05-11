//! `sync-bootstrap` — idempotently apply the cloud-side schema to a
//! SurrealDB namespace.
//!
//! Usage:
//! ```text
//! sync-bootstrap \
//!     --endpoint wss://demo.surreal.cloud \
//!     --namespace nodespace_demo \
//!     --database main \
//!     --user root --pass <root-pass>
//! ```
//!
//! Equivalent for a local `surreal start memory` instance:
//! ```text
//! sync-bootstrap \
//!     --endpoint ws://127.0.0.1:8001 \
//!     --namespace nodespace_demo \
//!     --database main \
//!     --user root --pass root
//! ```
//!
//! Re-running against an already-bootstrapped namespace is a no-op
//! (acceptance criterion for issue #27).

use anyhow::{Context, Result};
use clap::Parser;
use nodespace_sync::bootstrap;
use surrealdb::engine::any;
use surrealdb::opt::auth::Root;
use tracing::info;
use tracing_subscriber::EnvFilter;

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

    /// Root password for the SurrealDB instance.
    #[arg(long, env = "NODESPACE_SYNC_ROOT_PASS", hide_env_values = true)]
    pass: String,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();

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
        password: args.pass.clone(),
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
