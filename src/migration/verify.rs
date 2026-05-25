//! Post-migration verification — confirm every row in `node` and
//! `embedding` carries the expected tag in `access_tags`.
//!
//! Two failure modes the verifier catches:
//! 1. A stamp pass that left rows unstamped (network blip mid-pass,
//!    schema rejection on a single row, etc.).
//! 2. A schema regression that wiped `access_tags` between stamp and
//!    verify.
//!
//! Counts are surfaced both as totals and as per-row offenders (up to
//! a cap) so the caller can log specifics for the first few without
//! flooding logs on a fully-broken DB.

use anyhow::{Context, Result};
use serde::Deserialize;
use surrealdb::engine::any::Any;
use surrealdb::types::SurrealValue;
use surrealdb::Surreal;
use tracing::{debug, info, warn};

const OFFENDER_SAMPLE_CAP: usize = 16;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VerifyReport {
    pub nodes_total: usize,
    pub nodes_missing_tag: usize,
    pub embeddings_total: usize,
    pub embeddings_missing_tag: usize,
    /// Up to [`OFFENDER_SAMPLE_CAP`] row ids whose `access_tags`
    /// don't contain the expected tag.
    pub offender_sample: Vec<String>,
}

impl VerifyReport {
    pub fn is_clean(&self) -> bool {
        self.nodes_missing_tag == 0 && self.embeddings_missing_tag == 0
    }
}

#[derive(Debug, Deserialize, SurrealValue)]
#[surreal(crate = "surrealdb::types")]
struct RowMissing {
    id: surrealdb_types::RecordId,
}

#[derive(Debug, Deserialize, SurrealValue)]
#[surreal(crate = "surrealdb::types")]
struct CountRow {
    count: i64,
}

async fn count_total(db: &Surreal<Any>, table: &str) -> Result<usize> {
    let q = format!("SELECT count() FROM {table} GROUP ALL;");
    let res = db.query(&q).await;
    let mut res = match res {
        Ok(r) => r,
        Err(e) if crate::migration::stamp::is_missing_table_error(&e) => return Ok(0),
        Err(e) => return Err(anyhow::Error::new(e).context(format!("verify: count {table}"))),
    };
    match res.take::<Vec<CountRow>>(0) {
        Ok(rows) => Ok(rows.first().map(|r| r.count.max(0) as usize).unwrap_or(0)),
        Err(e) if crate::migration::stamp::is_missing_table_error(&e) => Ok(0),
        Err(e) => Err(anyhow::Error::new(e).context(format!("verify: decode count({table})"))),
    }
}

async fn missing(
    db: &Surreal<Any>,
    table: &str,
    tag: &str,
    sample_cap: usize,
) -> Result<(usize, Vec<String>)> {
    if count_total(db, table).await? == 0 {
        return Ok((0, Vec::new()));
    }
    let q = format!("SELECT id FROM {table} WHERE access_tags ?? [] CONTAINSNOT $tag LIMIT $cap;");
    let mut res = db
        .query(&q)
        .bind(("tag", tag.to_string()))
        .bind(("cap", sample_cap as i64))
        .await
        .with_context(|| format!("verify: missing {table}"))?;
    let sample: Vec<RowMissing> = res
        .take(0)
        .with_context(|| format!("verify: decode missing {table}"))?;
    // Authoritative count via a second query — the LIMIT'd SELECT
    // above only feeds the sample, not the headline number.
    let count_q =
        format!("SELECT count() FROM {table} WHERE access_tags ?? [] CONTAINSNOT $tag GROUP ALL;");
    let mut count_res = db
        .query(&count_q)
        .bind(("tag", tag.to_string()))
        .await
        .with_context(|| format!("verify: count missing {table}"))?;
    let counts: Vec<CountRow> = count_res
        .take(0)
        .with_context(|| format!("verify: decode count missing {table}"))?;
    let total_missing = counts.first().map(|r| r.count.max(0) as usize).unwrap_or(0);
    let ids = sample.into_iter().map(|r| format!("{:?}", r.id)).collect();
    Ok((total_missing, ids))
}

/// Verify a freshly-completed migration: every node + embedding row
/// must carry `tag` in its `access_tags`. Combines the offenders from
/// both tables in the sample, capping at [`OFFENDER_SAMPLE_CAP`].
pub async fn verify_stamping(db: &Surreal<Any>, tag: &str) -> Result<VerifyReport> {
    let nodes_total = count_total(db, "node").await?;
    let embeddings_total = count_total(db, "embedding").await?;
    let (nodes_missing, mut node_sample) = missing(db, "node", tag, OFFENDER_SAMPLE_CAP).await?;
    let remaining_cap = OFFENDER_SAMPLE_CAP.saturating_sub(node_sample.len());
    let (embeddings_missing, embedding_sample) =
        missing(db, "embedding", tag, remaining_cap).await?;
    node_sample.extend(embedding_sample);

    let report = VerifyReport {
        nodes_total,
        nodes_missing_tag: nodes_missing,
        embeddings_total,
        embeddings_missing_tag: embeddings_missing,
        offender_sample: node_sample,
    };

    if report.is_clean() {
        info!(
            nodes = report.nodes_total,
            embeddings = report.embeddings_total,
            "verify: clean — every row carries expected tag"
        );
    } else {
        warn!(
            nodes_missing = report.nodes_missing_tag,
            embeddings_missing = report.embeddings_missing_tag,
            sample = ?report.offender_sample,
            "verify: rows missing expected tag"
        );
    }
    debug!(?report, "verify: report");
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::migration::stamp::{stamp_embeddings, stamp_nodes};

    async fn in_memory_db() -> Surreal<Any> {
        let db = surrealdb::engine::any::connect("mem://")
            .await
            .expect("connect mem");
        db.use_ns("test").use_db("test").await.expect("ns/db");
        db
    }

    #[tokio::test]
    async fn clean_after_full_stamp() {
        let db = in_memory_db().await;
        db.query("CREATE node:a SET content = 'a';").await.unwrap();
        db.query("CREATE node:b SET content = 'b';").await.unwrap();
        db.query("CREATE embedding:e1 SET vector = [0.1];")
            .await
            .unwrap();

        stamp_nodes(&db, "user:alice").await.expect("stamp nodes");
        stamp_embeddings(&db, "user:alice")
            .await
            .expect("stamp embeds");

        let report = verify_stamping(&db, "user:alice").await.expect("verify");
        assert!(report.is_clean());
        assert_eq!(report.nodes_total, 2);
        assert_eq!(report.embeddings_total, 1);
        assert_eq!(report.nodes_missing_tag, 0);
        assert_eq!(report.embeddings_missing_tag, 0);
    }

    #[tokio::test]
    async fn detects_unstamped_rows_with_sample() {
        let db = in_memory_db().await;
        db.query("CREATE node:stamped SET content = 'x', access_tags = ['user:alice'];")
            .await
            .unwrap();
        db.query("CREATE node:bare SET content = 'y';")
            .await
            .unwrap();

        let report = verify_stamping(&db, "user:alice").await.expect("verify");
        assert!(!report.is_clean());
        assert_eq!(report.nodes_missing_tag, 1);
        assert_eq!(report.offender_sample.len(), 1);
        assert!(report.offender_sample[0].contains("bare"));
    }

    #[tokio::test]
    async fn empty_db_is_trivially_clean() {
        let db = in_memory_db().await;
        let report = verify_stamping(&db, "user:alice").await.expect("verify");
        assert!(report.is_clean());
        assert_eq!(report.nodes_total, 0);
        assert_eq!(report.embeddings_total, 0);
    }
}
