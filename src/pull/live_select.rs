//! LIVE SELECT subscription primitive.
//!
//! Wraps the SurrealDB SDK's `db.select(...).live()` to return a
//! typed stream of [`Notification<RemoteNode>`] values. The
//! [`event_processor`] module consumes the stream; this module is
//! intentionally thin so the subscribe / teardown / resubscribe
//! lifecycle remains easy to follow.
//!
//! [`event_processor`]: super::event_processor
//! [`Notification<RemoteNode>`]: surrealdb::Notification

use anyhow::{Context, Result};
use surrealdb::engine::any::Any;
use surrealdb::method::Stream;
use surrealdb::Surreal;
use tracing::info;

use crate::pull::remote_node::RemoteNode;

/// Subscribe to LIVE SELECT events for the cloud `node` table.
///
/// SurrealDB's RLS evaluates per event, so the authed session's
/// `held_tags` automatically filters the stream — we never see a
/// notification for a row whose `access_tags` we don't have a
/// matching tag for (validated #19 item 3, transcript
/// `03-live-select-*`).
///
/// Returns a typed `Stream<Notification<RemoteNode>>`. The caller
/// owns the stream; dropping it terminates the live query
/// server-side (the SDK issues `KILL <uuid>` on drop).
pub async fn subscribe(db: &Surreal<Any>) -> Result<Stream<Vec<RemoteNode>>> {
    info!("pull: subscribing to LIVE SELECT FROM node");
    db.select::<Vec<RemoteNode>>("node")
        .live()
        .await
        .context("LIVE SELECT FROM node")
}
