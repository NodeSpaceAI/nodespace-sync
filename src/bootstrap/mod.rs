//! Cloud-side schema bootstrap.
//!
//! Applies the Path A DDL bundled in `assets/cloud-schema.surql` to a
//! target SurrealDB namespace. Idempotent — re-running on an already
//! bootstrapped namespace is a no-op.
//!
//! See `decisions/025-cloud-sync-architecture.md` § Amendment 2026-05-11
//! and `experiments/19-cloud-validation/findings.md`.

pub mod schema;

pub use schema::{apply_schema, SCHEMA_VERSION};
