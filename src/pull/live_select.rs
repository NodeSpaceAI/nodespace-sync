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

use crate::pull::remote_embedding::RemoteEmbedding;
use crate::pull::remote_node::RemoteNode;
use crate::pull::remote_relationship::RemoteRelationship;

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

/// Subscribe to LIVE SELECT events for the cloud `relationship`
/// table. Needed so the pull path can apply edges (parent/child,
/// member_of, mentions) — without this, a pulled child node
/// arrives but its hierarchy edge never lands, so the frontend
/// outliner doesn't display it under its parent (issue #46).
///
/// RLS authorises by `out.access_tags` (see cloud-schema.surql) so
/// the stream is naturally filtered to edges the authed session
/// has rights to traverse.
pub async fn subscribe_relationships(db: &Surreal<Any>) -> Result<Stream<Vec<RemoteRelationship>>> {
    info!("pull: subscribing to LIVE SELECT FROM relationship");
    db.select::<Vec<RemoteRelationship>>("relationship")
        .live()
        .await
        .context("LIVE SELECT FROM relationship")
}

/// Subscribe to LIVE SELECT events for the cloud `embedding` table
/// (#18). Embeddings sync on their own boundary because text and
/// vectors propagate at different cadences (text immediate, vectors
/// after NLP completes). Failure here is non-fatal to the rest of
/// the pull path — orchestrator wraps the call in a `match` and
/// keeps the node + relationship subscriptions running on error.
pub async fn subscribe_embeddings(db: &Surreal<Any>) -> Result<Stream<Vec<RemoteEmbedding>>> {
    info!("pull: subscribing to LIVE SELECT FROM embedding");
    db.select::<Vec<RemoteEmbedding>>("embedding")
        .live()
        .await
        .context("LIVE SELECT FROM embedding")
}
