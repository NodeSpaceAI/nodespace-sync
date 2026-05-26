//! Phase 3 — pull replay since cursor (#66).
//!
//! After a Degraded → Resume transition (or daemon restart),
//! real-time LIVE SELECT alone misses any cloud-side events that
//! occurred while we were disconnected. [`replay_since_cursor`]
//! fills that gap: queries cloud for every row whose
//! `sync_seq > cursor` (server-assigned monotonic, defined in
//! `assets/cloud-schema.surql`) and returns the missed
//! [`RemoteChange`]s in cursor-ascending order so the caller can
//! dispatch them through the same apply path the steady-state pull
//! uses.
//!
//! ## Cursor mechanics
//!
//! - The cloud `node` table has `DEFINE FIELD sync_seq` valued by
//!   `sequence::nextval('node_sync_seq')` — monotonically increasing
//!   on every CREATE / UPDATE. Indexed via `node_sync_seq_idx` so
//!   the `WHERE sync_seq > $cursor` query is cheap even on large
//!   tables.
//! - `SyncStateManager::last_sync_cursor()` stores the highest
//!   `sync_seq` we've applied. Callers update it via
//!   `set_sync_cursor` after each successfully-applied batch.
//! - `cursor = None` (initial daemon state, no prior sync) replays
//!   everything from the start (server-side `sync_seq` starts at 1).
//!
//! ## What's not here yet
//!
//! - **Relationship-table replay.** The relationship schema has no
//!   `sync_seq` field today (see `assets/cloud-schema.surql`).
//!   Adding one requires a coordinated cloud-schema bump + sync
//!   crate read-side change; tracked separately to keep this PR
//!   focused on the node path. Relationships will partially recover
//!   via Phase 4's reconciliation sweep (the local push side
//!   re-emits them when their parent node moves).
//! - **DELETE replay.** SurrealDB v3.0.5's `SELECT * FROM node
//!   WHERE sync_seq > $cursor` returns only live rows — there's no
//!   tombstone with a `sync_seq`. Cross-disconnect deletes are
//!   tracked separately via the post-reconnect membership
//!   reconciliation (#58) and the steady-state LIVE SELECT, which
//!   does see DELETE actions for events that fire while subscribed.

use anyhow::{Context, Result};
use surrealdb::engine::any::Any;
use surrealdb::Surreal;
use tracing::{debug, info};

use crate::pull::event_processor::RemoteChange;
use crate::pull::remote_node::RemoteNode;

/// Result of a single replay pass.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ReplayReport {
    /// Number of [`RemoteChange::Upsert`] events produced.
    pub upserts: usize,
    /// Highest `sync_seq` observed across the returned changes.
    /// Callers feed this back into [`crate::state::SyncStateManager::set_sync_cursor`]
    /// after they've successfully applied every entry.
    pub max_cursor: Option<u64>,
}

/// Query cloud for every node row whose `sync_seq > cursor`, sorted
/// ascending. Returns the missed events as [`RemoteChange::Upsert`]
/// values plus a [`ReplayReport`] the caller uses to advance the
/// stored cursor.
///
/// `cursor = None` returns every node row (initial daemon state).
/// The query is bounded by the index, so the work scales with
/// `(latest_sync_seq - cursor)` not the full table size.
pub async fn replay_since_cursor(
    db: &Surreal<Any>,
    cursor: Option<u64>,
) -> Result<(Vec<RemoteChange>, ReplayReport)> {
    let cursor_value: i64 = cursor.map(|c| c as i64).unwrap_or(0);
    debug!(cursor = cursor_value, "pull replay: starting");

    let mut response = db
        .query("SELECT * FROM node WHERE sync_seq > $cursor ORDER BY sync_seq ASC;")
        .bind(("cursor", cursor_value))
        .await
        .context("replay: query cloud node table since cursor")?;

    let rows: Vec<RemoteNode> = response.take(0).context("replay: decode RemoteNode rows")?;

    let mut max_cursor: Option<u64> = cursor;
    let upserts: Vec<RemoteChange> = rows
        .into_iter()
        .map(|node| {
            let seen = node.sync_seq.max(0) as u64;
            max_cursor = Some(match max_cursor {
                Some(prev) => prev.max(seen),
                None => seen,
            });
            let cloud_version = node.version;
            RemoteChange::Upsert {
                node: Box::new(node),
                cloud_version,
            }
        })
        .collect();

    let report = ReplayReport {
        upserts: upserts.len(),
        max_cursor,
    };
    info!(
        cursor_from = cursor_value,
        cursor_to = ?report.max_cursor,
        upserts = report.upserts,
        "pull replay: pass complete"
    );
    Ok((upserts, report))
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn in_memory_db() -> Surreal<Any> {
        let db = surrealdb::engine::any::connect("mem://")
            .await
            .expect("connect mem");
        db.use_ns("test").use_db("test").await.expect("ns/db");
        db
    }

    async fn seed_schema(db: &Surreal<Any>) {
        // Minimal schemaless setup — production cloud-schema is heavier
        // (RLS, sequences, indexes) but the replay only needs the
        // `node` table to exist with `sync_seq` populated. We populate
        // sync_seq manually in the test rows.
        db.query("DEFINE TABLE IF NOT EXISTS node SCHEMALESS;")
            .await
            .unwrap();
    }

    async fn insert_node(db: &Surreal<Any>, id: &str, version: i64, sync_seq: i64) {
        db.query(
            "CREATE type::record('node', $id) SET \
             node_type = 'text', content = $content, properties = {}, \
             version = $version, sync_seq = $sync_seq, \
             created_at = time::now(), modified_at = time::now(), \
             lifecycle_status = 'active', access_tags = [];",
        )
        .bind(("id", id.to_string()))
        .bind(("content", format!("node {id}")))
        .bind(("version", version))
        .bind(("sync_seq", sync_seq))
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn replay_returns_rows_with_sync_seq_above_cursor() {
        let db = in_memory_db().await;
        seed_schema(&db).await;
        insert_node(&db, "a", 1, 1).await;
        insert_node(&db, "b", 1, 2).await;
        insert_node(&db, "c", 1, 3).await;

        let (changes, report) = replay_since_cursor(&db, Some(1)).await.expect("replay");
        // Cursor = 1 → returns b (seq 2) and c (seq 3), excludes a.
        assert_eq!(report.upserts, 2);
        assert_eq!(report.max_cursor, Some(3));
        assert_eq!(changes.len(), 2);
    }

    #[tokio::test]
    async fn replay_with_no_cursor_returns_everything() {
        let db = in_memory_db().await;
        seed_schema(&db).await;
        insert_node(&db, "a", 1, 5).await;
        insert_node(&db, "b", 1, 10).await;

        let (changes, report) = replay_since_cursor(&db, None).await.expect("replay");
        assert_eq!(report.upserts, 2);
        assert_eq!(report.max_cursor, Some(10));
        assert_eq!(changes.len(), 2);
    }

    #[tokio::test]
    async fn replay_returns_ascending_order() {
        let db = in_memory_db().await;
        seed_schema(&db).await;
        // Insert out-of-order to confirm ORDER BY in the query, not
        // insertion order, drives the result.
        insert_node(&db, "third", 1, 30).await;
        insert_node(&db, "first", 1, 10).await;
        insert_node(&db, "second", 1, 20).await;

        let (changes, _) = replay_since_cursor(&db, None).await.expect("replay");
        let seqs: Vec<i64> = changes
            .iter()
            .filter_map(|c| match c {
                RemoteChange::Upsert { node, .. } => Some(node.sync_seq),
                _ => None,
            })
            .collect();
        assert_eq!(seqs, vec![10, 20, 30]);
    }

    #[tokio::test]
    async fn replay_returns_empty_when_cursor_is_caught_up() {
        let db = in_memory_db().await;
        seed_schema(&db).await;
        insert_node(&db, "a", 1, 1).await;
        insert_node(&db, "b", 1, 2).await;

        let (changes, report) = replay_since_cursor(&db, Some(2)).await.expect("replay");
        assert_eq!(report.upserts, 0);
        // No new rows → max_cursor stays at the input cursor.
        assert_eq!(report.max_cursor, Some(2));
        assert!(changes.is_empty());
    }

    #[tokio::test]
    async fn replay_on_empty_table_is_noop() {
        let db = in_memory_db().await;
        seed_schema(&db).await;

        let (changes, report) = replay_since_cursor(&db, None).await.expect("replay");
        assert_eq!(report.upserts, 0);
        assert!(report.max_cursor.is_none());
        assert!(changes.is_empty());
    }
}
