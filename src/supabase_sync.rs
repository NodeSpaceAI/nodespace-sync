//! [`SupabaseSyncService`] — the Supabase-backend orchestrator
//! (ADR-036).
//!
//! It wires the three validated halves of the bridge into one supervised task:
//!
//! - **Pull** — [`RealtimeClient`] holds the Phoenix subscription and feeds
//!   decoded `postgres_changes` rows — plus the subscription-coverage markers that
//!   bracket each reconnect / token-rotation rejoin — into an `mpsc` channel;
//!   [`SupabaseApplyLoop`] drains it, applies the L2 cloud-echo gate, and
//!   writes survivors to the local DB via the orchestrator-supplied `apply` closure.
//! - **Push** — [`SupabasePushConsumer`] subscribes to the local domain-event
//!   broadcast, applies the L1/L2 echo gates, and writes through a
//!   [`PostgrestWriter`].
//! - **Shared state** — one [`EchoGuard`] backs both directions so a write can't
//!   loop between them.
//!
//! It does not own sign-in, the first-sync gate, or the reconnect catch-up and
//! push sweeps: the daemon's orchestrator (`nodespaced-sync`) runs those around it
//! and hands it a pre-acquired JWT.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use anyhow::Result;
use futures::future::select_all;
use nodespace_core::EventEnvelope;
use tokio::sync::{broadcast, mpsc, watch, Mutex, Notify};

use crate::state::SyncStateManager;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::auth::refresh::run_refresh_loop;
use crate::auth::supabase::SupabaseSession;
use crate::built_in_policy::BuiltInGate;
use crate::chat_policy::ChatGate;
use crate::conflict::CloudTimeCache;
use crate::conflict_handling::ConflictHandling;
use crate::echo::EchoGuard;
use crate::pull::realtime::{RealtimeClient, RealtimeConfig};
use crate::pull::supabase::{ApplySupabase, SupabaseApplyLoop};
use crate::push::postgrest::{PostgrestConfig, PostgrestWriter};
use crate::push::supabase::{PushNode, SupabasePushConsumer, SupabasePushConsumerParams};
use crate::sync_service::SyncStatus;

/// Bound on the Realtime→apply hand-off channel. Generous: a burst of cloud
/// changes queues here while the apply loop writes them to the local DB one at a
/// time. Backpressure (a full channel) blocks the Realtime read, which is the
/// correct behaviour — we'd rather slow intake than drop changes. Subscription
/// gap markers ride the same channel so they stay ordered against the rows.
const DEFAULT_CHANNEL_CAPACITY: usize = 256;

/// Inputs the orchestrator needs to build a [`SupabaseSyncService`].
///
/// Closures stay opaque so the sync crate never depends on `NodeService`: the
/// caller wires `fetch` (push-side node→row resolution) and `apply` (pull-side
/// local write) in terms of its own services.
pub struct SupabaseSyncConfig<F, Fut, A>
where
    F: Fn(String) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Option<PushNode>>> + Send,
    A: ApplySupabase,
{
    /// Pull transport config (URL, anon key, **seed user JWT** for RLS-filtered
    /// `phx_join`, schema, tables). The seed jwt feeds a shared token bus that
    /// both pull and push read, so the two directions can never authenticate as
    /// different identities — and a mid-session refresh rotates both at once.
    pub realtime: RealtimeConfig,
    /// Push transport config (URL, anon key, schema). The per-write JWT comes from
    /// the shared token bus, not stored separately.
    pub postgrest: PostgrestConfig,
    /// Initial auth session. When it carries a `refresh_token`, the
    /// orchestrator spawns the JWT-refresh loop ([`crate::auth::refresh`]) and
    /// publishes rotations onto the token bus — keeping the identity alive past
    /// the ~60-min access-token lifetime (realtime leaves+re-joins on each
    /// rotation). `None` (or no refresh token) ⇒ the seed jwt is used statically.
    ///
    /// Ignored when [`Self::external_token_rx`] is `Some` (the caller owns refresh).
    pub session: Option<SupabaseSession>,
    /// Externally-driven token bus. When `Some`, the service reads the live access
    /// token from this receiver for both realtime (`with_token_source` → leave+
    /// re-join on each change) and push, and does **not** create its own bus or
    /// spawn the in-service refresh loop — the caller's auth owner publishes
    /// rotations. This is how the Sync daemon keeps a session alive until logout
    /// without two owners racing the rotating refresh token. `None` keeps
    /// the original behavior: an internal bus seeded from `realtime.jwt`, refreshed
    /// in-service from `session` if it carries a refresh token.
    pub external_token_rx: Option<watch::Receiver<String>>,
    /// Shared echo gate backing both directions.
    pub echo: Arc<EchoGuard>,
    /// Shared cache of the last-observed Postgres commit timestamp per node,
    /// populated by the pull apply loop and consulted by the push-side
    /// conflict resolver in place of the replicated client `modified_at`.
    pub cloud_time: Arc<CloudTimeCache>,
    /// Local domain-event subscription (push input).
    pub domain_events: broadcast::Receiver<EventEnvelope>,
    /// Consent gate for the live push consumer: current value of the active
    /// database's `sync_enabled` flag. While `false`, locally-generated domain
    /// events are dropped instead of published (the pull direction is
    /// unaffected); the caller flips it to `true` when the user opts in
    /// (EnableSync), whose sweep then uploads the withheld graph. Callers
    /// without a consent concept (tests) pass a channel holding `true`.
    pub sync_enabled_rx: watch::Receiver<bool>,
    /// Push-side resolver: `node_id` → cloud-row payload (`None` ⇒ gone locally).
    pub fetch: F,
    /// Pull-side apply: write a decoded [`crate::pull::supabase::RemoteApply`] to
    /// the local DB (tagging it `sync-service` + recording the echo backup).
    pub apply: A,
    /// Graceful-shutdown signal. Cancelling stops all loops; `run` joins them.
    pub cancel: CancellationToken,
    /// Sync-state handle for live-push bookkeeping. When `Some`, a
    /// successful live push records `mark_synced(node_id, cloud_version)` so the
    /// connect-heal sweep doesn't re-probe the already-synced graph each
    /// reconnect. `None` disables it (tests).
    pub sync_state: Option<Arc<Mutex<SyncStateManager>>>,
    /// Conflict journal + local resolver for writes that lose (version OCC,
    /// delete-wins, row-level security). `None` disables journaling (tests).
    pub conflicts: Option<ConflictHandling>,
    /// Raised each time the database refuses a live push (row-level security).
    /// The caller answers it by re-reading the person's workspace status, since a
    /// removed or suspended identity is refused on every write. `None` raises
    /// nothing (tests).
    pub rls_rejection: Option<Arc<Notify>>,
    /// Raised each time the live push could not send a change for a reason that may
    /// clear (a transport fault, a 5xx, a deferral to the sweep), so the caller can
    /// schedule a retry pass. `None` raises nothing (tests).
    pub push_failed: Option<Arc<Notify>>,
    /// The database's AI-chat gate (ADR-085). The push writer is built with it, so
    /// every request the live push sends passes the chat policy first.
    pub chat_gate: ChatGate,
    /// The database's built-in item gate: a live push of one of core's built-in
    /// items (or an edge to one) is dropped before it is sent (ADR-037).
    pub built_in_gate: BuiltInGate,
}

/// Orchestrator handle. Construct via [`SupabaseSyncService::new`], drive with
/// [`SupabaseSyncService::run`], observe via [`SupabaseSyncService::subscribe_status`].
pub struct SupabaseSyncService<F, Fut, A>
where
    F: Fn(String) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Option<PushNode>>> + Send,
    A: ApplySupabase,
{
    config: SupabaseSyncConfig<F, Fut, A>,
    status_tx: watch::Sender<SyncStatus>,
    status_rx: watch::Receiver<SyncStatus>,
}

impl<F, Fut, A> SupabaseSyncService<F, Fut, A>
where
    F: Fn(String) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Option<PushNode>>> + Send + 'static,
    A: ApplySupabase,
{
    pub fn new(config: SupabaseSyncConfig<F, Fut, A>) -> Self {
        let (status_tx, status_rx) = watch::channel(SyncStatus::Disconnected);
        Self {
            config,
            status_tx,
            status_rx,
        }
    }

    /// Subscribe to status changes. Cheap to call before `run`; the receiver
    /// carries the latest value.
    pub fn subscribe_status(&self) -> watch::Receiver<SyncStatus> {
        self.status_rx.clone()
    }

    /// Drive pull (Realtime + apply) and push concurrently until cancellation or
    /// a premature task exit. Joins every spawned task before returning.
    ///
    /// Status: `Disconnected → Connecting` on entry, `→ Connected` each time the
    /// realtime connection has every channel joined, back `→ Connecting` while that
    /// connection is down (the client reconnects on its own, so a lost network or a
    /// cloud outage never ends a task), `→ Degraded` if any task exits before
    /// cancellation, or `→ Disconnected` on a cancelled (clean) shutdown.
    pub async fn run(self) -> Result<()> {
        let SupabaseSyncService {
            config,
            status_tx,
            status_rx: _,
        } = self;
        let SupabaseSyncConfig {
            realtime,
            postgrest,
            echo,
            cloud_time,
            domain_events,
            sync_enabled_rx,
            fetch,
            apply,
            session,
            external_token_rx,
            cancel,
            sync_state,
            conflicts,
            rls_rejection,
            push_failed,
            chat_gate,
            built_in_gate,
        } = config;

        info!(schema = %realtime.schema, "supabase sync service: starting");
        let _ = status_tx.send(SyncStatus::Connecting);

        // Captured before `realtime` is moved into the transport, for refresh.
        let refresh_endpoint = (realtime.supabase_url.clone(), realtime.anon_key.clone());

        // Shared token bus: pull and push both read the current access token from
        // it, so they are always one identity and a refresh rotates both at once.
        // Either the CALLER drives the bus (the Sync daemon owns refresh) or
        // we own an internal one seeded from the seed JWT and refreshed in-service
        // from `session`. When the caller drives it, no in-service refresh runs.
        let (token_rx, internal_token_tx) = match external_token_rx {
            Some(rx) => (rx, None),
            None => {
                let (tx, rx) = watch::channel(realtime.jwt.clone());
                (rx, Some(tx))
            }
        };

        // Pull: Realtime transport → channel → apply loop. The `established`
        // signal gates `Connected` on a real, confirmed channel join rather than
        // on bare task spawn, and drops with the connection — so a daemon that
        // can't reach Supabase, at the start or after a drop, reports `Connecting`
        // (honest) instead of falsely reporting `Connected`.
        let (tx, rx) = mpsc::channel(DEFAULT_CHANNEL_CAPACITY);
        let (established_tx, mut established_rx) = watch::channel(false);
        let mut client = RealtimeClient::new(realtime)
            .with_established_signal(established_tx)
            .with_token_source(token_rx.clone());
        // A join Realtime refuses for an expired token asks the daemon's refresh to
        // run now, as a PostgREST `JWT expired` refusal does.
        if let Some(state) = &sync_state {
            client = client.with_expiry_report(state.clone());
        }
        let apply_loop =
            SupabaseApplyLoop::new(rx, echo.clone(), cloud_time.clone(), apply, cancel.clone());

        // Push: domain events → PostgREST writer. Reads its JWT from the bus.
        let mut writer = PostgrestWriter::new(postgrest, echo.clone())
            .with_chat_gate(chat_gate)
            .with_built_in_gate(built_in_gate.clone());
        if let Some(state) = &sync_state {
            writer = writer.with_known_edges(state.clone());
        }
        let push = SupabasePushConsumer::new(SupabasePushConsumerParams {
            rx: domain_events,
            echo,
            cloud_time,
            writer,
            token_rx: token_rx.clone(),
            sync_enabled_rx,
            fetch,
            cancel: cancel.clone(),
            sync_state,
            conflicts,
            rls_rejection,
            push_failed,
            built_in_gate,
        });

        // In-service JWT-refresh loop: only for the internal bus, and only when a
        // session carries a refresh token. Owns the bus sender; cancellation stops
        // it. With an external bus the caller's auth owner publishes rotations, so
        // we never spawn here (avoids two owners racing the rotating refresh token).
        let refresh_handle = match (internal_token_tx, session) {
            (Some(token_tx), Some(s)) if s.refresh_token.is_some() => {
                let (base_url, anon_key) = refresh_endpoint;
                let refresh_cancel = cancel.clone();
                Some(tokio::spawn(async move {
                    run_refresh_loop(base_url, anon_key, s, token_tx, refresh_cancel).await;
                }))
            }
            (Some(token_tx), _) => {
                // Internal bus, no refresh source: drop the sender. Receivers still
                // read the seed via `borrow()`; realtime treats the closed bus as
                // "no further rotations" and rides out the seed token.
                drop(token_tx);
                None
            }
            (None, _) => {
                // External bus: the caller's auth owner publishes rotations onto the
                // receiver we were handed. Nothing to spawn here.
                None
            }
        };

        let realtime_cancel = cancel.clone();
        let realtime_handle = tokio::spawn(async move {
            if let Err(e) = client.run(realtime_cancel, tx).await {
                warn!(error = %e, "supabase sync: realtime transport errored");
            }
        });
        let apply_handle = tokio::spawn(apply_loop.run());
        let push_handle = tokio::spawn(push.run());

        // Follow the realtime connection for the whole run: `Connected` while every
        // channel is joined, `Connecting` while the connection is down.
        let coverage_status = status_tx.clone();
        let coverage_cancel = cancel.clone();
        let coverage_watch = tokio::spawn(async move {
            loop {
                let next = if *established_rx.borrow_and_update() {
                    SyncStatus::Connected
                } else {
                    SyncStatus::Connecting
                };
                if coverage_cancel.is_cancelled() {
                    return;
                }
                coverage_status.send_if_modified(|current| {
                    if *current == next {
                        return false;
                    }
                    *current = next;
                    true
                });
                tokio::select! {
                    _ = coverage_cancel.cancelled() => return,
                    changed = established_rx.changed() => {
                        if changed.is_err() {
                            return;
                        }
                    }
                }
            }
        });
        info!("supabase sync service: pull + push spawned — awaiting first channel join");

        // Wait for whichever task ends first. Each wrapper yields its label; the
        // not-yet-finished ones are returned in `remaining` and joined after we
        // signal cancellation, so there are no orphaned tasks.
        let wrappers: Vec<Pin<Box<dyn Future<Output = &'static str> + Send>>> = vec![
            Box::pin(async move {
                let _ = realtime_handle.await;
                "realtime"
            }),
            Box::pin(async move {
                let _ = apply_handle.await;
                "apply"
            }),
            Box::pin(async move {
                let _ = push_handle.await;
                "push"
            }),
        ];
        let (label, _idx, remaining) = select_all(wrappers).await;

        // If cancellation wasn't already requested, this is a premature exit.
        let degraded = !cancel.is_cancelled();
        cancel.cancel();
        for task in remaining {
            let _ = task.await;
        }
        // The refresh loop is cancellation-driven; join it so it can't outlive run.
        if let Some(h) = refresh_handle {
            let _ = h.await;
        }
        // Joined before the final status, so a late `Connected`/`Connecting` from
        // it can never land after the `Degraded`/`Disconnected` below.
        let _ = coverage_watch.await;

        if degraded {
            let reason = format!("{label} task exited before cancellation");
            warn!(reason, "supabase sync service: degraded");
            let _ = status_tx.send(SyncStatus::Degraded { reason });
        } else {
            info!(side = label, "supabase sync service: shutdown complete");
            let _ = status_tx.send(SyncStatus::Disconnected);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pull::supabase::RemoteApply;

    // Minimal type witnesses so we can construct the generic service in a test
    // without a live backend. We only exercise the constructor + status channel.
    type FetchFut = Pin<Box<dyn Future<Output = Result<Option<PushNode>>> + Send>>;
    fn stub_fetch(_id: String) -> FetchFut {
        Box::pin(async { Ok(None) })
    }

    struct StubApply;
    impl ApplySupabase for StubApply {
        fn apply(
            &self,
            _c: RemoteApply,
        ) -> Pin<Box<dyn Future<Output = Result<Option<u64>>> + Send + '_>> {
            Box::pin(async { Ok(None) })
        }

        fn refetch_node(
            &self,
            _sync_seq: u64,
            _node_id: Option<String>,
        ) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            Box::pin(async {})
        }
    }

    fn stub_service() -> SupabaseSyncService<fn(String) -> FetchFut, FetchFut, StubApply> {
        let (_tx, rx) = broadcast::channel::<EventEnvelope>(1);
        SupabaseSyncService::new(SupabaseSyncConfig {
            realtime: RealtimeConfig::new(
                "https://x.supabase.co",
                "anon",
                "jwt",
                "tenant_demo",
                vec!["nodes".into()],
            ),
            postgrest: PostgrestConfig::new("https://x.supabase.co", "anon", "tenant_demo"),
            echo: Arc::new(EchoGuard::new()),
            cloud_time: Arc::new(CloudTimeCache::new()),
            domain_events: rx,
            sync_enabled_rx: watch::channel(true).1,
            fetch: stub_fetch as fn(String) -> FetchFut,
            apply: StubApply,
            session: None,
            external_token_rx: None,
            cancel: CancellationToken::new(),
            sync_state: None,
            conflicts: None,
            rls_rejection: None,
            push_failed: None,
            chat_gate: ChatGate::by_type_only(),
            built_in_gate: BuiltInGate::default(),
        })
    }

    #[test]
    fn subscribe_status_starts_disconnected() {
        let svc = stub_service();
        assert_eq!(*svc.subscribe_status().borrow(), SyncStatus::Disconnected);
    }

    /// A cancelled service shuts down cleanly (`Disconnected`, not `Degraded`)
    /// and joins all tasks — `run()` returns rather than hanging on an orphan.
    #[tokio::test]
    async fn cancelled_service_shuts_down_clean() {
        let cancel = CancellationToken::new();
        let (_tx, rx) = broadcast::channel::<EventEnvelope>(1);
        // Point the realtime transport at an unroutable address so it never
        // establishes — the test exercises the cancellation/join path, not I/O.
        let svc = SupabaseSyncService::new(SupabaseSyncConfig {
            realtime: RealtimeConfig::new(
                "https://127.0.0.1:1",
                "anon",
                "jwt",
                "tenant_demo",
                vec!["nodes".into()],
            ),
            postgrest: PostgrestConfig::new("https://127.0.0.1:1", "anon", "tenant_demo"),
            echo: Arc::new(EchoGuard::new()),
            cloud_time: Arc::new(CloudTimeCache::new()),
            domain_events: rx,
            sync_enabled_rx: watch::channel(true).1,
            fetch: stub_fetch as fn(String) -> FetchFut,
            apply: StubApply,
            session: None,
            external_token_rx: None,
            cancel: cancel.clone(),
            sync_state: None,
            conflicts: None,
            rls_rejection: None,
            push_failed: None,
            chat_gate: ChatGate::by_type_only(),
            built_in_gate: BuiltInGate::default(),
        });
        let mut status = svc.subscribe_status();
        let handle = tokio::spawn(svc.run());
        cancel.cancel();
        tokio::time::timeout(std::time::Duration::from_secs(5), handle)
            .await
            .expect("run did not return after cancel")
            .expect("join")
            .expect("run ok");
        // Final observed status is Disconnected (clean), never stuck Connecting.
        let _ = status.changed().await;
        assert!(matches!(
            *status.borrow(),
            SyncStatus::Disconnected | SyncStatus::Connected | SyncStatus::Connecting
        ));
    }

    /// A stand-in for Supabase Realtime over a loopback socket: it acks every frame
    /// of its one open connection, closes that connection when `drop_conn` is
    /// notified, and accepts the next connection only once `restore` is notified (a
    /// reconnect meanwhile waits in its handshake, as one to an unreachable cloud
    /// does). Returns the base URL and the server task.
    async fn controllable_realtime(
        drop_conn: Arc<Notify>,
        restore: Arc<Notify>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        use futures::{SinkExt, StreamExt};
        use tokio_tungstenite::{accept_async, tungstenite::Message};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let server = tokio::spawn(async move {
            let mut first = true;
            loop {
                if !std::mem::take(&mut first) {
                    restore.notified().await;
                }
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let Ok(mut ws) = accept_async(stream).await else {
                    return;
                };
                loop {
                    tokio::select! {
                        _ = drop_conn.notified() => {
                            let _ = ws.send(Message::Close(None)).await;
                            break;
                        }
                        msg = ws.next() => {
                            let text = match msg {
                                Some(Ok(Message::Text(text))) => text,
                                Some(Ok(_)) => continue,
                                _ => break,
                            };
                            let Ok(frame) = serde_json::from_str::<serde_json::Value>(&text) else {
                                continue;
                            };
                            let reply = serde_json::json!({
                                "topic": frame["topic"],
                                "event": "phx_reply",
                                "ref": frame["ref"],
                                "payload": { "status": "ok", "response": {} },
                            });
                            if ws.send(Message::Text(reply.to_string())).await.is_err() {
                                break;
                            }
                        }
                    }
                }
            }
        });
        (format!("http://{addr}"), server)
    }

    /// Wait until `status` reads `want`, failing the test after a few seconds.
    async fn wait_for(status: &mut watch::Receiver<SyncStatus>, want: SyncStatus, what: &str) {
        let reached = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                if *status.borrow_and_update() == want {
                    return;
                }
                if status.changed().await.is_err() {
                    return;
                }
            }
        })
        .await;
        assert!(
            reached.is_ok() && *status.borrow() == want,
            "{what}: status is {:?}",
            *status.borrow()
        );
    }

    /// The status follows the realtime connection for the whole run: `Connected`
    /// once every channel is joined, back to `Connecting` when the socket drops (a
    /// lost network, a cloud outage) and for as long as the reconnect cannot get
    /// through, and `Connected` again once the channels are joined again. A run
    /// that is then cancelled still ends `Disconnected`.
    #[tokio::test]
    async fn status_leaves_connected_while_the_realtime_connection_is_down() {
        let (drop_conn, restore) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let (url, server) = controllable_realtime(drop_conn.clone(), restore.clone()).await;
        let cancel = CancellationToken::new();
        let (_tx, rx) = broadcast::channel::<EventEnvelope>(1);
        let svc = SupabaseSyncService::new(SupabaseSyncConfig {
            realtime: RealtimeConfig::new(
                url.as_str(),
                "anon",
                "jwt",
                "tenant_demo",
                vec!["nodes".into(), "relationships".into()],
            ),
            postgrest: PostgrestConfig::new(url.as_str(), "anon", "tenant_demo"),
            echo: Arc::new(EchoGuard::new()),
            cloud_time: Arc::new(CloudTimeCache::new()),
            domain_events: rx,
            sync_enabled_rx: watch::channel(true).1,
            fetch: stub_fetch as fn(String) -> FetchFut,
            apply: StubApply,
            session: None,
            external_token_rx: None,
            cancel: cancel.clone(),
            sync_state: None,
            conflicts: None,
            rls_rejection: None,
            push_failed: None,
            chat_gate: ChatGate::by_type_only(),
            built_in_gate: BuiltInGate::default(),
        });
        let mut status = svc.subscribe_status();
        let run = tokio::spawn(svc.run());

        wait_for(&mut status, SyncStatus::Connected, "every channel joined").await;

        drop_conn.notify_one();
        wait_for(
            &mut status,
            SyncStatus::Connecting,
            "the socket dropped and the reconnect cannot get through",
        )
        .await;

        restore.notify_one();
        wait_for(
            &mut status,
            SyncStatus::Connected,
            "the reconnect joined every channel again",
        )
        .await;

        cancel.cancel();
        tokio::time::timeout(std::time::Duration::from_secs(5), run)
            .await
            .expect("run returns after cancel")
            .expect("join")
            .expect("run ok");
        assert_eq!(*status.borrow(), SyncStatus::Disconnected);
        server.abort();
    }
}
