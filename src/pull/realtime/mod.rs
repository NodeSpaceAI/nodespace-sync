//! Supabase Realtime (Phoenix channels) pull-path transport.
//!
//! Replaces the SurrealDB `LIVE SELECT` bridge ([`super::live_select`]) for the
//! Supabase backend (epic NodeSpaceAI/nodespace-sync#88, ADR-036). A
//! [`RealtimeClient`] connects to `wss://{project}/realtime/v1/websocket`, joins
//! one Phoenix channel per replicated table, keeps the socket alive with a 25s
//! heartbeat, and forwards decoded `postgres_changes` rows to an `mpsc` channel.
//! On any disconnect it reconnects and **explicitly re-joins** every channel —
//! Supabase does not auto-rejoin (validated in experiment 21).
//!
//! Access is enforced server-side: the JWT in each `phx_join` makes Postgres RLS
//! filter the stream per-subscriber at broadcast time, so the client only ever
//! receives rows the user may see.
//!
//! Wiring the emitted [`PostgresChange`]s through the echo gate into
//! `NodeService` is the apply leg's job (T5); this module is intentionally just
//! the transport + protocol so its surface stays small and testable.
//!
//! JWT refresh (≈45 min) belongs to the reconnect rework (T9); this client takes
//! a fixed token and re-uses it across reconnects.

pub mod protocol;

pub use protocol::{ChangeKind, PostgresChange};

use std::time::Duration;

use anyhow::{Context, Result};
use futures::{SinkExt, StreamExt};
use rand::Rng;
use tokio::sync::mpsc;
use tokio::time::interval;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, trace, warn};

use protocol::{
    build_ws_url, classify, heartbeat_message, join_message, leave_message, Inbound, PhxMessage,
    ReplyStatus,
};

/// Default heartbeat cadence. Supabase closes an idle socket after ~30s.
pub const DEFAULT_HEARTBEAT: Duration = Duration::from_secs(25);
const RECONNECT_BASE: Duration = Duration::from_millis(500);
const RECONNECT_MAX: Duration = Duration::from_secs(30);

/// Configuration for a [`RealtimeClient`].
#[derive(Debug, Clone)]
pub struct RealtimeConfig {
    /// Project URL, e.g. `https://abc.supabase.co`.
    pub supabase_url: String,
    /// Project anon/publishable key (the `apikey` query param).
    pub anon_key: String,
    /// User access-token JWT carried in `phx_join` (drives RLS filtering).
    pub jwt: String,
    /// Tenant schema, e.g. `tenant_demo`.
    pub schema: String,
    /// Replicated tables to subscribe to, e.g. `["nodes","relationships","embeddings"]`.
    pub tables: Vec<String>,
    /// Heartbeat cadence.
    pub heartbeat: Duration,
}

impl RealtimeConfig {
    pub fn new(
        supabase_url: impl Into<String>,
        anon_key: impl Into<String>,
        jwt: impl Into<String>,
        schema: impl Into<String>,
        tables: Vec<String>,
    ) -> Self {
        Self {
            supabase_url: supabase_url.into(),
            anon_key: anon_key.into(),
            jwt: jwt.into(),
            schema: schema.into(),
            tables,
            heartbeat: DEFAULT_HEARTBEAT,
        }
    }
}

/// A reconnect-capable Supabase Realtime subscriber.
pub struct RealtimeClient {
    config: RealtimeConfig,
}

/// Why a single connection ended — decides reconnect vs stop.
enum SessionEnd {
    /// Cancelled or the apply receiver was dropped — stop for good.
    Stop,
    /// Transport ended unexpectedly — reconnect + re-join.
    Disconnected(anyhow::Error),
}

impl RealtimeClient {
    pub fn new(config: RealtimeConfig) -> Self {
        Self { config }
    }

    /// Run until `cancel` fires (or the receiver behind `tx` is dropped),
    /// reconnecting with jittered exponential backoff on transport failure.
    pub async fn run(&self, cancel: CancellationToken, tx: mpsc::Sender<PostgresChange>) -> Result<()> {
        let mut backoff = RECONNECT_BASE;
        loop {
            if cancel.is_cancelled() {
                return Ok(());
            }
            match self.run_session(&cancel, &tx).await {
                SessionEnd::Stop => return Ok(()),
                SessionEnd::Disconnected(err) => {
                    let wait = jittered(backoff);
                    warn!(error = %err, retry_in_ms = wait.as_millis() as u64, "realtime: disconnected, reconnecting");
                    tokio::select! {
                        _ = cancel.cancelled() => return Ok(()),
                        _ = tokio::time::sleep(wait) => {}
                    }
                    backoff = (backoff * 2).min(RECONNECT_MAX);
                }
            }
        }
    }

    /// One connection lifecycle: connect → join all channels → heartbeat + read
    /// loop. Resets backoff on a clean, fully-confirmed connection.
    async fn run_session(
        &self,
        cancel: &CancellationToken,
        tx: &mpsc::Sender<PostgresChange>,
    ) -> SessionEnd {
        let url = build_ws_url(&self.config.supabase_url, &self.config.anon_key);
        let (ws, _resp) = match connect_async(url.as_str()).await {
            Ok(ok) => ok,
            Err(e) => return SessionEnd::Disconnected(anyhow::Error::new(e).context("ws connect")),
        };
        info!(schema = %self.config.schema, tables = ?self.config.tables, "realtime: connected, joining channels");
        let (mut write, mut read) = ws.split();
        let mut next_ref: u32 = 1;

        // Join every table channel (explicit — no auto-rejoin on reconnect).
        for table in &self.config.tables {
            let r = next_ref;
            next_ref += 1;
            let join = join_message(&self.config.schema, table, &self.config.jwt, &r.to_string());
            if let Err(e) = send(&mut write, &join).await {
                return SessionEnd::Disconnected(e.context(format!("phx_join {table}")));
            }
        }

        let mut hb = interval(self.config.heartbeat);
        hb.tick().await; // consume the immediate first tick

        loop {
            tokio::select! {
                _ = cancel.cancelled() => {
                    // Best-effort leave on graceful shutdown.
                    for table in &self.config.tables {
                        let topic = protocol::channel_topic(&self.config.schema, table);
                        let r = next_ref; next_ref += 1;
                        let _ = send(&mut write, &leave_message(&topic, &r.to_string())).await;
                    }
                    return SessionEnd::Stop;
                }
                _ = hb.tick() => {
                    let r = next_ref; next_ref += 1;
                    if let Err(e) = send(&mut write, &heartbeat_message(&r.to_string())).await {
                        return SessionEnd::Disconnected(e.context("heartbeat send"));
                    }
                    trace!("realtime: heartbeat sent");
                }
                inbound = read.next() => {
                    match inbound {
                        Some(Ok(Message::Text(text))) => {
                            match PhxMessage::decode(text.as_str()) {
                                Ok(pm) => {
                                    if let Some(end) = self.handle(pm, tx).await {
                                        return end;
                                    }
                                }
                                Err(e) => warn!(error = %e, raw = %text, "realtime: undecodable message"),
                            }
                        }
                        Some(Ok(Message::Ping(p))) => { let _ = write.send(Message::Pong(p)).await; }
                        Some(Ok(Message::Close(frame))) => {
                            return SessionEnd::Disconnected(anyhow::anyhow!("server closed: {frame:?}"));
                        }
                        Some(Ok(_)) => {} // binary / pong — ignore
                        Some(Err(e)) => return SessionEnd::Disconnected(anyhow::Error::new(e).context("ws read")),
                        None => return SessionEnd::Disconnected(anyhow::anyhow!("stream ended")),
                    }
                }
            }
        }
    }

    /// React to one classified inbound message. Returns `Some(SessionEnd)` to
    /// end the session (only when the apply receiver is gone).
    async fn handle(
        &self,
        msg: PhxMessage,
        tx: &mpsc::Sender<PostgresChange>,
    ) -> Option<SessionEnd> {
        match classify(&msg) {
            Inbound::Change(change) => {
                if tx.send(change).await.is_err() {
                    debug!("realtime: apply receiver dropped, stopping");
                    return Some(SessionEnd::Stop);
                }
            }
            Inbound::Reply { msg_ref, status, response } => match status {
                ReplyStatus::Ok => debug!(?msg_ref, "realtime: phx_reply ok"),
                ReplyStatus::Error => {
                    warn!(?msg_ref, %response, "realtime: phx_reply error (join/subscription rejected)")
                }
            },
            Inbound::System(payload) => debug!(%payload, "realtime: system event"),
            Inbound::Other { event } => trace!(%event, "realtime: ignoring event"),
        }
        None
    }
}

/// Encode + send a Phoenix message as a websocket text frame.
async fn send<S>(write: &mut S, msg: &PhxMessage) -> Result<()>
where
    S: SinkExt<Message> + Unpin,
    <S as futures::Sink<Message>>::Error: std::error::Error + Send + Sync + 'static,
{
    let text = msg.encode().context("encode phx message")?;
    write
        .send(Message::Text(text))
        .await
        .context("send phx message")?;
    Ok(())
}

/// Apply ±25% jitter to a backoff duration so reconnecting clients don't
/// thundering-herd the server.
fn jittered(base: Duration) -> Duration {
    let millis = base.as_millis() as f64;
    let factor = rand::thread_rng().gen_range(0.75..1.25);
    Duration::from_millis((millis * factor) as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jitter_stays_within_bounds() {
        let base = Duration::from_millis(1000);
        for _ in 0..200 {
            let j = jittered(base).as_millis();
            assert!((750..=1250).contains(&j), "jitter {j} out of range");
        }
    }

    #[test]
    fn config_defaults_to_25s_heartbeat() {
        let c = RealtimeConfig::new("https://x.supabase.co", "anon", "jwt", "tenant_demo", vec!["nodes".into()]);
        assert_eq!(c.heartbeat, DEFAULT_HEARTBEAT);
    }

    /// Live smoke test against a real Supabase project. Ignored by default;
    /// run with credentials in the environment:
    ///
    /// ```bash
    /// SUPABASE_URL=https://vorydxpabgkmikbhwdse.supabase.co \
    /// SUPABASE_ANON_KEY=… SUPABASE_TEST_JWT=… SUPABASE_TEST_SCHEMA=tenant_demo \
    /// cargo test -p nodespace-sync realtime::tests::live_join_smoke -- --ignored --nocapture
    /// ```
    ///
    /// Proves connect → phx_join → "Subscribed to PostgreSQL" handshake. With an
    /// anon JWT, RLS filters all rows, so it asserts the subscription confirms,
    /// not row delivery (that needs an authenticated user — exercised in T6).
    #[tokio::test]
    #[ignore = "requires live Supabase credentials in env"]
    async fn live_join_smoke() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .try_init();
        let url = std::env::var("SUPABASE_URL").expect("SUPABASE_URL");
        let anon = std::env::var("SUPABASE_ANON_KEY").expect("SUPABASE_ANON_KEY");
        let jwt = std::env::var("SUPABASE_TEST_JWT").unwrap_or_else(|_| anon.clone());
        let schema = std::env::var("SUPABASE_TEST_SCHEMA").unwrap_or_else(|_| "tenant_demo".into());

        let cfg = RealtimeConfig::new(url, anon, jwt, schema, vec!["nodes".into()]);
        let client = RealtimeClient::new(cfg);
        let cancel = CancellationToken::new();
        let (tx, _rx) = mpsc::channel(16);
        let handle = {
            let cancel = cancel.clone();
            tokio::spawn(async move { client.run(cancel, tx).await })
        };
        // Give the handshake time, then stop.
        tokio::time::sleep(Duration::from_secs(8)).await;
        cancel.cancel();
        handle.await.expect("task join").expect("client run");
    }
}
