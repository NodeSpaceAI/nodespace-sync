//! Bulk-stamp helpers — `UPDATE node SET access_tags += [$tag]` style
//! queries against the local SurrealDB handle.
//!
//! ## Idempotency
//!
//! Every helper uses an array-append with a `CONTAINSNOT` guard so
//! re-running against an already-stamped row is a no-op. The query
//! returns the touched-row count via the existence of a `RETURN
//! AFTER`-shaped row per affected record; rows that already carried
//! the tag drop out before the SET clause runs and are not returned.
//!
//! ## Why not a single `UPDATE … SET access_tags = [$tag]`?
//!
//! Two reasons:
//! 1. Idempotency — overwriting clobbers existing tags from prior
//!    migrations (the user could legitimately hold multiple
//!    collections).
//! 2. Re-runs after an interrupted migration would count *every* row
//!    again, making progress reporting wildly wrong.

use anyhow::{Context, Result};
use serde::Deserialize;
use surrealdb::engine::any::Any;
use surrealdb::types::SurrealValue;
use surrealdb::Surreal;
use tracing::{debug, info};

/// How many rows the stamp actually touched. `already_tagged` =
/// `total - touched`; surfaced separately so progress reporting can
/// distinguish a fresh migration from an idempotent re-run.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StampReport {
    pub total: usize,
    pub touched: usize,
}

impl StampReport {
    pub fn already_tagged(&self) -> usize {
        self.total.saturating_sub(self.touched)
    }
}

#[derive(Debug, Deserialize, SurrealValue)]
#[surreal(crate = "surrealdb::types")]
struct RowId {
    #[allow(dead_code)]
    id: surrealdb_types::RecordId,
}

/// Total rows in `table`. Used by the SCAN phase and as the
/// denominator of [`StampReport::already_tagged`].
async fn count_rows(db: &Surreal<Any>, table: &str) -> Result<usize> {
    let q = format!("SELECT count() FROM {table} GROUP ALL;");
    let res = db.query(&q).await;
    let mut res = match res {
        Ok(r) => r,
        Err(e) if is_missing_table_error(&e) => return Ok(0),
        Err(e) => return Err(anyhow::Error::new(e).context(format!("count {table}"))),
    };
    #[derive(Debug, Deserialize, SurrealValue)]
    #[surreal(crate = "surrealdb::types")]
    struct CountRow {
        count: i64,
    }
    match res.take::<Vec<CountRow>>(0) {
        Ok(rows) => Ok(rows.first().map(|r| r.count.max(0) as usize).unwrap_or(0)),
        Err(e) if is_missing_table_error(&e) => Ok(0),
        Err(e) => Err(anyhow::Error::new(e).context(format!("decode count({table})"))),
    }
}

/// Surreal's kv backends raise this when SELECT-ing from a table that
/// has never had a row inserted into it. Production sync paths can hit
/// this on a fresh local DB before any sync activity. Treat it as
/// "table is empty" rather than propagating an error — which matches
/// the semantics callers expect.
pub(crate) fn is_missing_table_error(e: &surrealdb::Error) -> bool {
    let msg = e.to_string();
    msg.contains("does not exist") || msg.contains("not found")
}

/// Stamp every node row that doesn't yet carry `tag` in its
/// `access_tags`. Returns counts.
pub async fn stamp_nodes(db: &Surreal<Any>, tag: &str) -> Result<StampReport> {
    stamp_table(db, "node", tag).await
}

/// Stamp every embedding row that doesn't yet carry `tag` in its
/// `access_tags`. Returns counts.
pub async fn stamp_embeddings(db: &Surreal<Any>, tag: &str) -> Result<StampReport> {
    stamp_table(db, "embedding", tag).await
}

async fn stamp_table(db: &Surreal<Any>, table: &str, tag: &str) -> Result<StampReport> {
    let total = count_rows(db, table).await?;
    debug!(table, total, "stamp: pre-update row count");

    if total == 0 {
        // Either the table truly is empty or it doesn't exist yet.
        // Either way: nothing to stamp, no need to issue the UPDATE
        // (which itself would raise "table does not exist" on the
        // missing-table case).
        return Ok(StampReport {
            total: 0,
            touched: 0,
        });
    }

    // `array::append` returns the *combined* array; the WHERE clause
    // makes the update a no-op for rows already carrying the tag.
    // `RETURN AFTER` gives us one row per touched record so we can
    // count them.
    let q = format!(
        "UPDATE {table} \
         SET access_tags = array::append(access_tags ?? [], $tag) \
         WHERE access_tags ?? [] CONTAINSNOT $tag \
         RETURN AFTER;"
    );
    let mut res = db
        .query(&q)
        .bind(("tag", tag.to_string()))
        .await
        .with_context(|| format!("stamp {table}"))?;
    let touched_rows: Vec<RowId> = res
        .take(0)
        .with_context(|| format!("decode stamp {table}"))?;

    let report = StampReport {
        total,
        touched: touched_rows.len(),
    };
    info!(
        table,
        total = report.total,
        touched = report.touched,
        already_tagged = report.already_tagged(),
        "stamp: pass complete"
    );
    Ok(report)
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

    #[tokio::test]
    async fn stamps_unstamped_nodes_only() {
        let db = in_memory_db().await;
        // Three rows: two without access_tags, one already stamped.
        db.query("CREATE node:a SET content = 'a';").await.unwrap();
        db.query("CREATE node:b SET content = 'b';").await.unwrap();
        db.query("CREATE node:c SET content = 'c', access_tags = ['user:alice'];")
            .await
            .unwrap();

        let report = stamp_nodes(&db, "user:alice").await.expect("stamp");
        assert_eq!(report.total, 3);
        assert_eq!(report.touched, 2);
        assert_eq!(report.already_tagged(), 1);

        // Re-run is a no-op.
        let report2 = stamp_nodes(&db, "user:alice").await.expect("stamp re-run");
        assert_eq!(report2.total, 3);
        assert_eq!(report2.touched, 0);
    }

    #[tokio::test]
    async fn stamps_embeddings_independently_from_nodes() {
        let db = in_memory_db().await;
        db.query("CREATE embedding:e1 SET vector = [0.1];")
            .await
            .unwrap();
        db.query("CREATE embedding:e2 SET vector = [0.2];")
            .await
            .unwrap();

        let nodes = stamp_nodes(&db, "user:alice").await.expect("stamp nodes");
        let embeds = stamp_embeddings(&db, "user:alice")
            .await
            .expect("stamp embeds");

        assert_eq!(nodes.total, 0);
        assert_eq!(embeds.total, 2);
        assert_eq!(embeds.touched, 2);
    }

    #[tokio::test]
    async fn empty_db_reports_zero_total_and_zero_touched() {
        let db = in_memory_db().await;
        let r = stamp_nodes(&db, "user:alice").await.expect("stamp empty");
        assert_eq!(r.total, 0);
        assert_eq!(r.touched, 0);
        assert_eq!(r.already_tagged(), 0);
    }

    #[tokio::test]
    async fn append_preserves_existing_tags() {
        let db = in_memory_db().await;
        db.query("CREATE node:shared SET content = 'shared', access_tags = ['col:projectx'];")
            .await
            .unwrap();

        stamp_nodes(&db, "user:alice")
            .await
            .expect("stamp shared row");

        #[derive(Debug, Deserialize, SurrealValue)]
        #[surreal(crate = "surrealdb::types")]
        struct TaggedRow {
            access_tags: Vec<String>,
        }
        let mut res = db
            .query("SELECT access_tags FROM node:shared;")
            .await
            .unwrap();
        let rows: Vec<TaggedRow> = res.take(0).unwrap();
        let tags = &rows.first().expect("row").access_tags;
        assert!(tags.contains(&"col:projectx".to_string()));
        assert!(tags.contains(&"user:alice".to_string()));
        assert_eq!(tags.len(), 2);
    }
}
