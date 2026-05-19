//! `RemoteRelationship` — the cloud `relationship` row, deserialised
//! over LIVE SELECT.
//!
//! The cloud `relationship` table is a SurrealDB RELATION FROM node TO
//! node, so the row carries `in` and `out` record-id fields plus a
//! `rel_type` string. This struct is the typed shape the pull-path
//! processor hands to the orchestrator's apply closure.

use serde::Deserialize;
use surrealdb::types::SurrealValue;

#[derive(Debug, Clone, Deserialize, SurrealValue)]
#[surreal(crate = "surrealdb::types")]
pub struct RemoteRelationship {
    /// Full SurrealDB record id of the edge itself (e.g.
    /// `relationship:<key>`).
    pub id: surrealdb_types::RecordId,
    /// The `from` (parent / source) node id (e.g. `node:<key>`).
    /// Both `serde(rename)` and `surreal(rename)` because the LIVE
    /// SELECT pipeline goes through `SurrealValue` deserialization
    /// (which honors only the `surreal(...)` attribute), while any
    /// JSON-side codepath in tests uses serde.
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
        record_key(&self.id)
    }

    /// Bare key of the `from` node (drops the `node:` table prefix).
    pub fn from_key(&self) -> String {
        record_key(&self.from)
    }

    /// Bare key of the `to` node (drops the `node:` table prefix).
    pub fn to_key(&self) -> String {
        record_key(&self.out)
    }
}

fn record_key(r: &surrealdb_types::RecordId) -> String {
    match &r.key {
        surrealdb_types::RecordIdKey::String(s) => s.clone(),
        other => format!("{other:?}"),
    }
}
