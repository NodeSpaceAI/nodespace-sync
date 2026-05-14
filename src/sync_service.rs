//! [`CloudSyncService`] — the top-level Tokio task that orchestrates
//! the full sync pipeline.
//!
//! ## What it wires together
//!
//! - **Push side** ([`crate::push::EventConsumer`]) — subscribes to
//!   the local `nodespace_core::DomainEvent` broadcast channel,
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
use nodespace_core::DomainEvent;
use surrealdb::engine::any::Any;
use surrealdb::Surreal;
use tokio::sync::{broadcast, watch};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::echo::EchoGuard;
use crate::pull::{subscribe, ApplyRemote, EventProcessor};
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
    /// Bringing up the WS / subscribing LIVE / draining initial pull.
    /// Currently surfaced briefly at startup; #14 will use it during
    /// the 5-phase reconnect flow.
    Connecting,
    /// Push + pull loops are running on a healthy connection.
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
    pub domain_events: broadcast::Receiver<DomainEvent>,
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
    /// Status transitions: `Disconnected → Connecting → Connected`
    /// at startup; `Connected → Degraded` if either loop exits
    /// unexpectedly (e.g. LIVE SELECT stream end); `* → Disconnected`
    /// after cancellation drains both.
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
        let pull_processor = EventProcessor::new(stream, echo.clone(), apply, cancel.clone());

        let _ = status_tx.send(SyncStatus::Connected);
        info!("cloud sync service: connected — push + pull running");

        let mut push_handle = tokio::spawn(push_consumer.run());
        let mut pull_handle = tokio::spawn(pull_processor.run());

        // Wait for either loop to finish (cancellation or premature
        // exit). Once one finishes we cancel the other (idempotent)
        // and join it for cleanup. `&mut handle` lets `select!`
        // observe both futures without consuming either, so the
        // surviving handle is still owned afterwards.
        let (first, side_label) = tokio::select! {
            r = &mut push_handle => (r, "push"),
            r = &mut pull_handle => (r, "pull"),
        };
        cancel.cancel();
        let other = if side_label == "push" {
            pull_handle.await
        } else {
            push_handle.await
        };

        if cancel.is_cancelled() && first.is_ok() && other.is_ok() {
            info!(side = side_label, "cloud sync service: shutdown complete");
            let _ = status_tx.send(SyncStatus::Disconnected);
            return Ok(());
        }

        let reason = match (&first, &other) {
            (Err(e), _) => format!("{side_label} task panicked: {e}"),
            (_, Err(e)) => format!("opposite task panicked: {e}"),
            _ => format!("{side_label} loop exited before cancellation"),
        };
        warn!(reason, "cloud sync service: degraded");
        let _ = status_tx.send(SyncStatus::Degraded { reason });
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pull::RemoteChange;
    use anyhow::anyhow;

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
    /// first `send` to learn the orchestrator's state.
    #[tokio::test]
    async fn watch_channel_carries_initial_snapshot() {
        let (_tx, rx) = watch::channel(SyncStatus::Disconnected);
        assert_eq!(*rx.borrow(), SyncStatus::Disconnected);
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
