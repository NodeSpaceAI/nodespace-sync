//! Apply `cloud-schema.surql` to a SurrealDB instance, then upsert the
//! `_schema_meta:current` row to mark the namespace as bootstrapped.

use anyhow::{Context, Result};
use surrealdb::engine::any::Any;
use surrealdb::Surreal;
use tracing::{debug, info};

/// Bundled DDL — committed under `assets/cloud-schema.surql`.
pub const SCHEMA_SURQL: &str = include_str!("../../assets/cloud-schema.surql");

/// Bumped whenever `cloud-schema.surql` adds or removes a DDL form that
/// downstream code depends on.
pub const SCHEMA_VERSION: i64 = 1;

/// Identifier for this migration's `_schema_meta` row. Constant so the
/// upsert is idempotent across re-runs.
pub const MIGRATION_ID: &str = "bootstrap/v1-path-a";

/// Approximate number of SurrealQL statements in the bundled schema.
/// Used only for operator-facing logging; computed by stripping line
/// comments and counting unquoted terminators. Off-by-one-ish on
/// statements that embed `;` inside string literals — which the
/// bundled DDL does not.
fn count_statements(source: &str) -> usize {
    source
        .lines()
        .map(|l| {
            let trimmed = l.trim_start();
            if trimmed.starts_with("--") {
                ""
            } else {
                l
            }
        })
        .map(|l| l.matches(';').count())
        .sum()
}

/// Apply the bundled cloud schema to `db`, then record the apply in
/// `_schema_meta:current`. Caller must already have selected the target
/// namespace and database (`db.use_ns(...).use_db(...)`).
pub async fn apply_schema(db: &Surreal<Any>) -> Result<()> {
    let statement_count = count_statements(SCHEMA_SURQL);
    info!(
        version = SCHEMA_VERSION,
        migration_id = MIGRATION_ID,
        bytes = SCHEMA_SURQL.len(),
        statement_count,
        "applying cloud schema"
    );

    let response = db
        .query(SCHEMA_SURQL)
        .await
        .context("execute cloud-schema.surql")?
        .check()
        .context("cloud-schema.surql returned a per-statement error")?;

    debug!(
        statements_returned = response.num_statements(),
        "DDL applied; writing _schema_meta:current"
    );

    let upsert = "
        UPSERT _schema_meta:current SET
            version = $version,
            migration_id = $migration_id,
            applied_at = time::now()
    ";
    db.query(upsert)
        .bind(("version", SCHEMA_VERSION))
        .bind(("migration_id", MIGRATION_ID.to_owned()))
        .await
        .context("upsert _schema_meta:current")?
        .check()
        .context("_schema_meta upsert returned an error")?;

    info!("cloud schema applied and _schema_meta recorded");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bundled_schema_is_non_empty() {
        assert!(SCHEMA_SURQL.len() > 1024, "schema asset looks too small");
    }

    #[test]
    fn bundled_schema_uses_if_not_exists_for_idempotency() {
        // Every DEFINE statement should be guarded with IF NOT EXISTS so
        // re-running the bootstrap is a no-op (acceptance criterion).
        for (line_no, line) in SCHEMA_SURQL.lines().enumerate() {
            let trimmed = line.trim();
            if trimmed.starts_with("DEFINE ") {
                assert!(
                    trimmed.contains(" IF NOT EXISTS "),
                    "line {} missing IF NOT EXISTS: {}",
                    line_no + 1,
                    trimmed
                );
            }
        }
    }

    /// Strip `--` comment lines so substring checks only see real DDL.
    fn strip_comments(source: &str) -> String {
        source
            .lines()
            .map(|l| l.trim_start())
            .filter(|l| !l.starts_with("--"))
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn bundled_schema_declares_path_a_access() {
        let ddl = strip_comments(SCHEMA_SURQL);
        // TYPE RECORD with SIGNUP/SIGNIN clauses — Path A invariant.
        assert!(
            ddl.contains("DEFINE ACCESS IF NOT EXISTS user_access ON DATABASE TYPE RECORD"),
            "user_access must be TYPE RECORD under Path A"
        );
        assert!(
            ddl.contains("SIGNUP"),
            "user_access must have a SIGNUP clause"
        );
        assert!(
            ddl.contains("SIGNIN"),
            "user_access must have a SIGNIN clause"
        );
        // Path A explicitly does NOT use TYPE JWT (silently coerced in v3).
        assert!(
            !ddl.contains("TYPE JWT"),
            "TYPE JWT is forbidden under Path A — use TYPE RECORD"
        );
    }

    #[test]
    fn bundled_schema_uses_string_quoted_sequence_name() {
        // Bareword `sequence::nextval(node_sync_seq)` fails on v3.
        assert!(
            SCHEMA_SURQL.contains("sequence::nextval('node_sync_seq')"),
            "sequence name must be string-quoted"
        );
    }

    #[test]
    fn count_statements_strips_comments_and_counts_semicolons() {
        let src = "\
            -- DEFINE TABLE skip_me;\n\
            DEFINE TABLE a;\n\
            DEFINE TABLE b; DEFINE TABLE c;\n\
        ";
        assert_eq!(count_statements(src), 3);
    }

    #[test]
    fn bundled_schema_has_a_reasonable_statement_count() {
        let n = count_statements(SCHEMA_SURQL);
        assert!(
            n >= 25,
            "bundled schema should produce 25+ statements (got {n})"
        );
    }

    #[test]
    fn bundled_schema_grants_person_self_select() {
        // Without this, $auth.held_tags resolves to NONE in node/embedding RLS.
        assert!(
            SCHEMA_SURQL.contains("FOR select WHERE id = $auth"),
            "person SELECT permission must allow self-row dereferencing"
        );
    }
}
