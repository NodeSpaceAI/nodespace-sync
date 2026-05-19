//! [`CloudSyncService`] — the top-level Tokio task that orchestrates
//! the full sync pipeline.
//!
//! ## What it wires together
//!
//! - **Push side** ([`crate::push::EventConsumer`]) — subscribes to
//!   the local `nodespace_core::EventEnvelope` broadcast channel,
//!   filters echoes through [`EchoGuard`], and dispatches surviving
//!   events to [`crate::push::CloudWriter`] for cloud-side CREATE /
//!   UPDATE / DELETE / RELATE.
//! - **Pull side** ([`crate::pull::EventProcessor`]) — runs a
//!   `LIVE SELECT FROM node` stream, filters echoes (the cloud-write
//!   cache populated by the push side), and hands surviving events
//!   to the orchestrator-supplied apply closure (which writes them
//!   to the local DB via `NodeService` and records the
//!   `local_written` cache entry).
//! - **Shared state** ([`EchoGuard`]) — the two-layer echo gate that
//!   keeps push and pull from looping each other's writes.
//! - **Lifecycle** — push + pull run concurrently via `tokio::spawn`
//!   and both observe the same [`CancellationToken`]; `run()` joins
//!   them on shutdown.
//!
//! ## What it deliberately does NOT do
//!
//! - **Authentication.** Callers hand in a pre-authed
//!   [`surrealdb::Surreal<Any>`]. Path A worker-brokered signin is
//!   #11; until that lands, the demo harness uses
//!   [`crate::auth::dev::signup_or_signin`].
//! - **Reconnect / reconciliation.** Stream-end and broadcast-closed
//!   are surfaced via [`SyncStatus::Degraded`] so the supervising
//!   layer (#14) can drive recovery; this module just hands over.
//! - **NodeService coupling.** Both push (fetch_stamped) and pull
//!   (apply) take orchestrator-supplied closures so this crate stays
//!   independent of `NodeService` plumbing.
//!
//! ## Why a status `watch::channel`
//!
//! UI bits (e.g. a future status-bar widget) need a cheap way to
//! observe `SyncStatus` without polling. A `tokio::sync::watch`
//! channel is the right shape: multiple readers, only the latest
//! value matters, no buffering. The orchestrator owns the
//! `watch::Sender`; callers `subscribe_status()` the receiver out at
//! construction time.

use std::sync::Arc;

use anyhow::{Context, Result};
use nodespace_core::EventEnvelope;
use surrealdb::engine::any::Any;
use surrealdb::Surreal;
use tokio::sync::{broadcast, watch};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::echo::EchoGuard;
use crate::pull::{subscribe, subscribe_relationships, ApplyRemote, EventProcessor};
use crate::push::event_consumer::FetchedStamped;
use crate::push::{CloudWriter, EventConsumer};

/// High-level sync state surfaced to UI consumers via the status
/// `watch` channel.
///
/// Demo-scope states only — `AuthRequired` is wired but never
/// reached until #11; `Connecting` is similarly a placeholder until
/// the orchestrator drives the connection state machine (#14).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SyncStatus {
    /// No active session. Initial state and post-shutdown state.
    Disconnected,
    /// Subscribing LIVE — the LIVE SELECT subscribe call hasn't
    /// returned yet. Currently surfaced briefly at startup; #14 will
    /// use it during the 5-phase reconnect flow. Does NOT cover an
    /// initial-pull drain — there is no such drain today.
    Connecting,
    /// LIVE subscription is established and push + pull have been
    /// spawned. **Not a strong "healthy" signal**: it means the
    /// orchestrator finished its setup work, not that the spawned
    /// tasks have polled even once. A receiver that wants
    /// fire-and-forget readiness should wait for the first non-echo
    /// event instead of treating `Connected` as a liveness proof.
    Connected,
    /// One of push / pull surfaced a non-fatal degradation
    /// (broadcast lag, LIVE SELECT KILLED, stream end). The
    /// supervising layer (#14) is expected to drive recovery; this
    /// service has already stopped the affected loop.
    Degraded { reason: String },
    /// Token expired / signin failed. Reserved for #11; the demo
    /// harness pre-authenticates and never reaches this state.
    AuthRequired,
}

/// Inputs the orchestrator needs to build a [`CloudSyncService`].
///
/// Closures are kept opaque on purpose: callers wire in
/// `NodeService` calls without the sync crate having to depend on
/// nodespace-core's services.
pub struct CloudSyncConfig<F, Fut, A>
where
    F: Fn(String) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<Option<FetchedStamped>>> + Send,
    A: ApplyRemote,
{
    /// Pre-authed cloud handle. Owned — `CloudWriter` and the LIVE
    /// SELECT subscription both borrow it via the orchestrator. Per
    /// the #12 finding, cloning a `Surreal<Any>` loses the auth
    /// state in v3.0.5, so callers must NOT clone the handle they
    /// pass in.
    pub db: Surreal<Any>,
    /// Shared echo gate. The same `EchoGuard` instance backs both
    /// push (`record_cloud_write` on successful writes) and pull
    /// (`should_skip_live_select` filter on incoming LIVE events).
    pub echo: Arc<EchoGuard>,
    /// Local domain-event broadcast subscription. The orchestrator
    /// takes ownership of one receiver; additional subscribers are
    /// the caller's problem.
    pub domain_events: broadcast::Receiver<EventEnvelope>,
    /// Push-side fetcher: given a `node_id`, return the
    /// fully-stamped payload + the OCC `expected` cloud version
    /// (`None` for a brand-new node). See [`FetchedStamped`].
    pub fetch_stamped: F,
    /// Pull-side apply: given a `RemoteChange`, write it to the
    /// local DB. The closure is responsible for tagging the write
    /// with `source_client_id = "sync-service"` and recording
    /// `EchoGuard::record_local_write` so the resulting domain event
    /// echo is suppressed.
    pub apply: A,
    /// Graceful-shutdown signal. Cancelling stops both loops; `run`
    /// waits for them to finish before returning.
    pub cancel: CancellationToken,
}

/// Orchestrator handle.
///
/// Construct via [`CloudSyncService::new`] and drive with
/// [`CloudSyncService::run`]. Callers subscribe the status channel
/// out at construction time via [`CloudSyncService::subscribe_status`].
pub struct CloudSyncService<F, Fut, A>
where
    F: Fn(String) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<Option<FetchedStamped>>> + Send,
    A: ApplyRemote,
{
    config: CloudSyncConfig<F, Fut, A>,
    status_tx: watch::Sender<SyncStatus>,
    status_rx: watch::Receiver<SyncStatus>,
}

impl<F, Fut, A> CloudSyncService<F, Fut, A>
where
    F: Fn(String) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<Option<FetchedStamped>>> + Send + 'static,
    A: ApplyRemote,
{
    pub fn new(config: CloudSyncConfig<F, Fut, A>) -> Self {
        let (status_tx, status_rx) = watch::channel(SyncStatus::Disconnected);
        Self {
            config,
            status_tx,
            status_rx,
        }
    }

    /// Subscribe to status changes. Cheap to call before `run`; the
    /// returned receiver carries the latest value.
    pub fn subscribe_status(&self) -> watch::Receiver<SyncStatus> {
        self.status_rx.clone()
    }

    /// Drive both push and pull loops until cancellation. Joins both
    /// before returning so callers can rely on no orphaned tasks.
    ///
    /// Status transitions:
    /// - `Disconnected → Connecting` immediately on `run()` entry.
    /// - `Connecting → Connected` after the LIVE subscribe call
    ///   succeeds and both loops have been spawned (see the
    ///   `Connected` doc — this is a setup-finished signal, not a
    ///   liveness proof).
    /// - `Connected → Degraded { reason }` if either loop exits
    ///   before cancellation (broadcast closed, LIVE stream end,
    ///   panic). The supervisor (#14) is expected to drive recovery.
    /// - `* → Disconnected` after cancellation drains both loops.
    pub async fn run(self) -> Result<()> {
        let CloudSyncService {
            config,
            status_tx,
            status_rx: _,
        } = self;
        let CloudSyncConfig {
            db,
            echo,
            domain_events,
            fetch_stamped,
            apply,
            cancel,
        } = config;

        info!("cloud sync service: starting");
        let _ = status_tx.send(SyncStatus::Connecting);

        // Subscribe LIVE before spawning anything so a subscription
        // failure surfaces synchronously rather than as a Degraded
        // status from an exited task.
        let stream = subscribe(&db)
            .await
            .context("cloud sync service: failed to subscribe LIVE SELECT FROM node")?;

        // Sibling relationship-table subscription so the pull path
        // applies edges (parent/child, member_of, mentions) alongside
        // node mutations. Without this, a child node pulled from
        // cloud lands locally but its hierarchy edge is never
        // applied, and the frontend's outliner can't render the
        // cross-window change (issue #46).
        //
        // Failure here is non-fatal: relationships fall back to
        // out-of-band reconciliation, the node-side pull keeps
        // working, and the orchestrator stays Connected. This is
        // deliberately softer than the node-side subscribe because
        // the legacy code path didn't subscribe to relationships at
        // all — surfacing an outage here would regress availability
        // for cases where the relationship table isn't yet
        // populated.
        let rel_stream = match subscribe_relationships(&db).await {
            Ok(s) => Some(s),
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    "cloud sync: relationship LIVE SELECT failed — pull path will run node-only"
                );
                None
            }
        };

        // Push side: own the CloudWriter (consumes the db handle).
        let writer = CloudWriter::new(db, echo.clone());
        let push_consumer = EventConsumer::new(
            domain_events,
            echo.clone(),
            writer,
            fetch_stamped,
            cancel.clone(),
        );

        // Pull side.
        let mut pull_processor = EventProcessor::new(stream, echo.clone(), apply, cancel.clone());
        if let Some(rs) = rel_stream {
            pull_processor = pull_processor.with_relationship_stream(rs);
        }

        let mut push_handle = tokio::spawn(push_consumer.run());
        let mut pull_handle = tokio::spawn(pull_processor.run());

        // Spawn happened — now we're truly "set up". Sending
        // `Connected` after the spawn (not before) keeps the watch
        // channel honest: receivers observing `Connected` know the
        // tasks have at least been handed to the runtime.
        let _ = status_tx.send(SyncStatus::Connected);
        info!("cloud sync service: connected — push + pull spawned");

        // Wait for either loop to finish (cancellation or premature
        // exit). `&mut handle` lets `select!` observe both futures
        // without consuming either, so the surviving handle is still
        // owned afterwards.
        let (first, first_side) = tokio::select! {
            r = &mut push_handle => (r, Side::Push),
            r = &mut pull_handle => (r, Side::Pull),
        };
        cancel.cancel();
        let other = match first_side {
            Side::Push => pull_handle.await,
            Side::Pull => push_handle.await,
        };

        if cancel.is_cancelled() && first.is_ok() && other.is_ok() {
            info!(
                side = first_side.as_str(),
                "cloud sync service: shutdown complete"
            );
            let _ = status_tx.send(SyncStatus::Disconnected);
            return Ok(());
        }

        // Build the reason from *both* halves so a panic on the
        // surviving side isn't swallowed by a clean exit on the first
        // side.
        let mut fragments = Vec::new();
        match &first {
            Err(e) => fragments.push(format!("{} task panicked: {e}", first_side.as_str())),
            Ok(()) => fragments.push(format!(
                "{} loop exited before cancellation",
                first_side.as_str()
            )),
        }
        if let Err(e) = &other {
            fragments.push(format!(
                "{} task panicked: {e}",
                first_side.other().as_str()
            ));
        }
        let reason = fragments.join("; ");
        warn!(reason, "cloud sync service: degraded");
        let _ = status_tx.send(SyncStatus::Degraded { reason });
        Ok(())
    }
}

/// Internal tag for which side resolved first in the `select!`. Keeps
/// the follow-up `await` decision typed instead of relying on string
/// comparison.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Side {
    Push,
    Pull,
}

impl Side {
    fn as_str(self) -> &'static str {
        match self {
            Side::Push => "push",
            Side::Pull => "pull",
        }
    }
    fn other(self) -> Self {
        match self {
            Side::Push => Side::Pull,
            Side::Pull => Side::Push,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pull::RemoteChange;
    use anyhow::anyhow;
    use std::future::Future;

    /// `SyncStatus` is `PartialEq` so consumers can wait for an
    /// exact state without pattern-matching gymnastics.
    #[test]
    fn sync_status_equality() {
        assert_eq!(SyncStatus::Connected, SyncStatus::Connected);
        assert_ne!(SyncStatus::Connected, SyncStatus::Disconnected);
        assert_eq!(
            SyncStatus::Degraded { reason: "x".into() },
            SyncStatus::Degraded { reason: "x".into() }
        );
        assert_ne!(
            SyncStatus::Degraded { reason: "x".into() },
            SyncStatus::Degraded { reason: "y".into() }
        );
    }

    /// `subscribe_status` returns a receiver carrying the initial
    /// `Disconnected` snapshot — readers don't need to wait for the
    /// first `send` to learn the orchestrator's state. Exercises
    /// the real `CloudSyncService::subscribe_status` rather than a
    /// bare `watch::channel` so a future regression to the
    /// constructor surfaces here.
    #[tokio::test]
    async fn subscribe_status_returns_initial_disconnected() {
        let svc = stub_service();
        let rx = svc.subscribe_status();
        assert_eq!(*rx.borrow(), SyncStatus::Disconnected);
        // A second subscriber should also see the same initial value
        // — `watch::Receiver::clone` is the only path callers can
        // hold a non-mut reference, so verify the broadcast shape.
        let rx2 = svc.subscribe_status();
        assert_eq!(*rx2.borrow(), SyncStatus::Disconnected);
    }

    /// `Side::other()` toggles consistently and `as_str()` matches
    /// the labels the orchestrator emits in logs / Degraded reasons.
    #[test]
    fn side_helpers_round_trip() {
        assert_eq!(Side::Push.other(), Side::Pull);
        assert_eq!(Side::Pull.other(), Side::Push);
        assert_eq!(Side::Push.other().other(), Side::Push);
        assert_eq!(Side::Push.as_str(), "push");
        assert_eq!(Side::Pull.as_str(), "pull");
    }

    // Type aliases keep the `stub_service` return signature inside
    // clippy's `type-complexity` budget. The shape is:
    //   - `Fetch` → boxed-future fetcher closure
    //   - `FetchFut` → its return type
    //   - `Apply` → boxed-future apply closure
    type FetchFut = std::pin::Pin<Box<dyn Future<Output = Result<Option<FetchedStamped>>> + Send>>;
    type Fetch = fn(String) -> FetchFut;
    type ApplyFut = std::pin::Pin<Box<dyn Future<Output = Result<()>> + Send>>;
    type Apply = fn(RemoteChange) -> ApplyFut;

    fn stub_fetch(_id: String) -> FetchFut {
        Box::pin(async { Ok(None) })
    }
    fn stub_apply(_c: RemoteChange) -> ApplyFut {
        Box::pin(async { Ok(()) })
    }

    /// Build a `CloudSyncService` whose db handle and broadcast
    /// sender are never touched. We don't call `.run()` on it —
    /// only the constructor + `subscribe_status` are exercised.
    /// Used by [`subscribe_status_returns_initial_disconnected`].
    fn stub_service() -> CloudSyncService<Fetch, FetchFut, Apply> {
        // `Surreal::init` returns an unconnected handle. The
        // constructor only stores it; we don't drive `.run()` here.
        let db = surrealdb::Surreal::init();
        let (_tx, rx) = broadcast::channel::<EventEnvelope>(1);
        CloudSyncService::new(CloudSyncConfig {
            db,
            echo: Arc::new(EchoGuard::new()),
            domain_events: rx,
            fetch_stamped: stub_fetch as Fetch,
            apply: stub_apply as Apply,
            cancel: CancellationToken::new(),
        })
    }

    /// Exercise the `ApplyRemote` trait the orchestrator depends on —
    /// confirms a plain `Fn(RemoteChange) -> Fut` slots into the
    /// expected shape without driving the full service.
    #[tokio::test]
    async fn apply_remote_closure_typechecks() {
        fn type_assert<A: ApplyRemote>(_: &A) {}
        let apply = |_change: RemoteChange| async { Ok::<_, anyhow::Error>(()) };
        type_assert(&apply);
        let apply_err = |_change: RemoteChange| async { Err::<(), _>(anyhow!("boom")) };
        type_assert(&apply_err);
    }
}
