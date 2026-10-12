//! The plugin's managed state: where the daemon's channel comes from.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use tauri::{AppHandle, Manager, Runtime};
use tokio::sync::watch;
use tonic::transport::Channel;

/// What a [`connect`] caller supplies: a future that resolves to core's CURRENT shared channel.
pub type ChannelFuture = Pin<Box<dyn Future<Output = Channel> + Send>>;

type ChannelSource = Arc<dyn Fn() -> ChannelFuture + Send + Sync>;

/// The link between the plugin's commands and the daemon.
///
/// It holds a SOURCE of the channel, not a channel: every command asks for the channel afresh,
/// so a channel core rebuilt is picked up without a cache to invalidate. Only the status
/// forwarder holds a stream open across a rebuild, and it is told through `generation`.
pub(crate) struct DaemonLink {
    source: ChannelSource,
    /// Bumped by [`channel_rebuilt`]; the forwarder drops its stream and re-subscribes.
    pub(crate) generation: watch::Sender<u64>,
    /// Whether the status forwarder task is already running (it runs once per process).
    pub(crate) forwarding: AtomicBool,
    /// Whether the conflict forwarder task is already running (it runs once per process).
    pub(crate) forwarding_conflicts: AtomicBool,
}

impl DaemonLink {
    pub(crate) fn new(source: ChannelSource) -> Self {
        Self {
            source,
            generation: watch::channel(0u64).0,
            forwarding: AtomicBool::new(false),
            forwarding_conflicts: AtomicBool::new(false),
        }
    }

    pub(crate) async fn channel(&self) -> Channel {
        (self.source)().await
    }
}

/// Gives the plugin its source of the daemon channel. Call it from core's daemon-ready task,
/// once per process; a second call is logged and ignored.
pub fn connect<R, F>(app: &AppHandle<R>, source: F)
where
    R: Runtime,
    F: Fn() -> ChannelFuture + Send + Sync + 'static,
{
    if !app.manage(DaemonLink::new(Arc::new(source))) {
        tracing::warn!("nodespace-sync: connect called twice; keeping the first channel source");
    }
    // The webview is up before core connects the plugin: subscriptions it asked for meanwhile
    // start now.
    crate::commands::start_requested_forwarders(app);
}

/// Tells the plugin core rebuilt the shared channel, so a stream held open on the old one is
/// dropped and opened again. Call it from core's channel-rebuilt hook. It does nothing before
/// [`connect`].
pub fn channel_rebuilt<R: Runtime>(app: &AppHandle<R>) {
    if let Some(link) = app.try_state::<DaemonLink>() {
        link.generation.send_modify(|g| *g = g.wrapping_add(1));
    }
}
