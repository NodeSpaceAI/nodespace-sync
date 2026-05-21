//! `RemoteRelationship` — the cloud `relationship` row, deserialised
//! over LIVE SELECT.
//!
//! The cloud `relationship` table is a SurrealDB RELATION FROM node TO
//! node, so the row carries `in` and `out` record-id fields plus a
//! `rel_type` string. This struct is the typed shape the pull-path
//! processor hands to the orchestrator's apply closure.

use serde::Deserialize;
use surrealdb::types::SurrealValue;
use tracing::warn;

#[derive(Debug, Clone, Deserialize, SurrealValue)]
#[surreal(crate = "surrealdb::types")]
pub struct RemoteRelationship {
    /// Full SurrealDB record id of the edge itself (e.g.
    /// `relationship:<key>`).
    pub id: surrealdb_types::RecordId,
    /// The `from` (parent / source) node id (e.g. `node:<key>`).
    /// The `surreal(rename = "in")` attribute is required because
    /// the LIVE SELECT pipeline goes through `SurrealValue`
    /// deserialization, which honors only the `surreal(...)`
    /// attribute. `serde(rename)` is kept alongside for any
    /// hypothetical JSON-side codepath the SDK may add — harmless
    /// when unused.
    #[serde(rename = "in")]
    #[surreal(rename = "in")]
    pub from: surrealdb_types::RecordId,
    /// The `to` (child / target) node id (e.g. `node:<key>`).
    pub out: surrealdb_types::RecordId,
    pub rel_type: String,
}

impl RemoteRelationship {
    /// Bare key of the relationship row (e.g.
    /// `"<from>:<to>"` for the `has_child` edge id format the writer
    /// produces, or the SurrealDB-assigned key for others).
    pub fn id_key(&self) -> String {
        record_key(&self.id, "relationship.id")
    }

    /// Bare key of the `from` node (drops the `node:` table prefix).
    pub fn from_key(&self) -> String {
        record_key(&self.from, "relationship.from")
    }

    /// Bare key of the `to` node (drops the `node:` table prefix).
    pub fn to_key(&self) -> String {
        record_key(&self.out, "relationship.to")
    }
}

/// Extract the bare string key from a SurrealDB `RecordId`. Both the
/// cloud `node` and `relationship` tables use `String`-typed keys
/// throughout, so this is the only variant we expect in practice.
/// Non-string keys (`Number`, `Object`, `Array`, …) would arise only
/// from a schema drift; surface that as a `warn!` so a silent
/// downstream `NotFound` (the bogus Debug-formatted id passed to
/// `NodeService` would mismatch every lookup) is at least observable.
/// `field` is the logical field name (e.g. `"relationship.from"`)
/// used only for the warning message.
fn record_key(r: &surrealdb_types::RecordId, field: &str) -> String {
    match &r.key {
        surrealdb_types::RecordIdKey::String(s) => s.clone(),
        other => {
            let coerced = format!("{other:?}");
            warn!(
                field,
                key = %coerced,
                "RemoteRelationship key is not a String variant — \
                 cloud schema drift? Downstream NodeService lookups \
                 will likely NotFound."
            );
            coerced
        }
    }
}
