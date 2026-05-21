//! Strongly-typed CREATE / UPDATE / DELETE primitives against the
//! cloud `node` table.
//!
//! Every write classifies its outcome into a [`WriteOutcome`] using the
//! row-count semantics that `nodespace-sync` #31 validated on
//! SurrealDB Cloud v3.0.5: an RLS-blocked write returns `status: OK`
//! with `result: []`, **not** an HTTP error. The same shape comes back
//! when an OCC `WHERE version = $expected` clause doesn't match. The
//! writer therefore returns [`WriteOutcome::NotApplied`] for any
//! verb that came back row-less; the caller (orchestrator #15) probes
//! the cloud to disambiguate RLS-rejection from OCC-conflict from
//! row-absence.
//!
//! After a successful write, the writer records the new cloud version
//! into the shared [`EchoGuard`] so the LIVE SELECT echo of the same
//! write can be filtered out on the pull path.

use std::sync::Arc;

use anyhow::{anyhow, Context, Result};
use serde::Deserialize;
use surrealdb::engine::any::Any;
use surrealdb::types::SurrealValue;
use surrealdb::Surreal;
use tracing::{debug, info, warn};

use crate::echo::{cloud_version_for_echo, EchoGuard};
use crate::push::stamped_node::StampedNode;

/// Outcome of a single cloud write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteOutcome {
    /// CREATE / UPDATE succeeded. `cloud_version` is what the cloud
    /// row now holds — typically equal to the locally-stamped
    /// `Node.version` but the writer reads it back from the
    /// `RETURN AFTER` row to stay honest.
    Applied { cloud_version: i64 },

    /// The verb returned `OK` with an empty result array. Cause is
    /// one of:
    ///   - **RLS rejection** (silent — #31): the authed session lacks
    ///     `:modify` / `:owner` for at least one tag in `access_tags`.
    ///   - **OCC conflict**: `WHERE version = $expected` didn't match
    ///     because cloud has moved on.
    ///   - **Row absent**: UPDATE / DELETE on an id that doesn't exist
    ///     in cloud.
    ///
    /// The orchestrator disambiguates with a follow-up probe; this
    /// type intentionally does not.
    NotApplied,
}

/// Parse a `<table>:<key>` Thing into a `RecordId`, asserting the
/// table prefix matches `expected_table`. The DomainEvent payloads
/// from nodespace-core give us already-prefixed strings for
/// relationship endpoints (e.g. `from_id = "node:abc123"`).
fn parse_thing(thing: &str, expected_table: &str) -> Result<surrealdb_types::RecordId> {
    let Some((table, key)) = thing.split_once(':') else {
        return Err(anyhow!("missing ':' in record thing: {thing}"));
    };
    if table != expected_table {
        return Err(anyhow!("expected {expected_table}:<id>, got {thing}"));
    }
    Ok(surrealdb_types::RecordId::new(table, key))
}

fn parse_node_thing(thing: &str) -> Result<surrealdb_types::RecordId> {
    parse_thing(thing, "node")
}

fn parse_relationship_thing(thing: &str) -> Result<surrealdb_types::RecordId> {
    parse_thing(thing, "relationship")
}

/// OCC invariant: the stamped (new) version on UPDATE must be strictly
/// greater than the expected (pre-write) version. Extracted as a free
/// function so the invariant is unit-testable without an SDK handle.
fn validate_update_versions(
    stamped_version: i64,
    expected_version: i64,
    node_id: &str,
) -> Result<()> {
    if stamped_version <= expected_version {
        return Err(anyhow!(
            "refusing to UPDATE node:{node_id}: stamped version {stamped_version} not greater than expected {expected_version}",
        ));
    }
    Ok(())
}

/// Minimal shape we deserialize out of `RETURN AFTER` to extract the
/// post-write `version`. The cloud row has many more fields; the
/// SurrealValue derive ignores them.
#[derive(Debug, Deserialize, SurrealValue)]
#[surreal(crate = "surrealdb::types")]
struct CloudVersionRow {
    version: i64,
}

/// Cloud-side write surface for the push path.
pub struct CloudWriter {
    db: Surreal<Any>,
    echo: Arc<EchoGuard>,
}

impl CloudWriter {
    pub fn new(db: Surreal<Any>, echo: Arc<EchoGuard>) -> Self {
        Self { db, echo }
    }

    /// Reference to the underlying authed database handle. Mostly for
    /// orchestrator-side probes (e.g. resolving a relationship id from
    /// an `(in, out, rel_type)` triple before deleting). The writer
    /// itself does not depend on outside callers holding their own
    /// handle.
    pub fn db(&self) -> &Surreal<Any> {
        &self.db
    }

    /// Apply an **UPSERT** (write-or-overwrite) to the cloud `node`
    /// table. The caller picks this path when the local sync state
    /// has no record of this id ever syncing
    /// (`expected_cloud_version == None`). Despite the
    /// caller-side framing of "create vs update", this method
    /// **does not enforce OCC**: it has no `WHERE version = $expected`
    /// clause, so on collision it silently overwrites the row with
    /// the new stamped state. The OCC-aware path is
    /// [`Self::update_node`] (`WHERE version = $expected`); callers
    /// that strictly require create semantics must probe-and-update
    /// via that method instead.
    ///
    /// ## Why UPSERT, not CREATE
    ///
    /// Each user write produces one `NodeCreated` followed by N
    /// `NodeUpdated` broadcast events (each keystroke). The local
    /// sync_state on the apply side only learns about cloud-side
    /// versions via LIVE pulls, so a follow-up `NodeUpdated`
    /// arriving before our own CREATE's LIVE echo has been
    /// consumed routes back through this method with
    /// `expected_cloud_version = None`. A plain CREATE would fail
    /// with "Database record already exists"; the intended action
    /// is "write the new state". UPSERT collapses both cases.
    /// Single-writer-per-id (the orchestrator's invariant) makes
    /// the loss of OCC harmless here. See the upstream domain-event
    /// duplication finding documented in the PR description for the
    /// root-cause context.
    ///
    /// ## `access_tags` caveat
    ///
    /// The `SET access_tags = $access_tags` clause overwrites the
    /// cloud row's tags on every call. The
    /// [`StampedNode`](crate::push::StampedNode) caller must produce
    /// the **current authoritative** set at the moment this method
    /// runs, not a value cached from the event payload — otherwise
    /// an out-of-band tag change (admin grant, share addition) made
    /// between events on the same id will be silently reverted to
    /// the at-event-time set. Switching the SET clause to
    /// `array::union(access_tags, $access_tags)` would make this
    /// additive but is out of scope here.
    ///
    /// RLS still applies: if the authed session lacks
    /// `:modify` / `:owner` for any of `stamped.access_tags`, cloud
    /// silently rejects and this returns
    /// [`WriteOutcome::NotApplied`]. The stamping pass (#28) is the
    /// right place to pre-validate; the writer just surfaces the
    /// outcome.
    pub async fn upsert_node(&self, stamped: &StampedNode) -> Result<WriteOutcome> {
        let id = stamped.id().to_string();
        debug!(node_id = %id, "cloud upsert");
        let n = &stamped.node;

        // Record the (id, version) we're about to push into the
        // cloud-echo cache BEFORE issuing the query. The LIVE
        // notification of our own write can arrive at the pull
        // stream before this method's `.await` returns (the same
        // WebSocket multiplexes the CREATE response and the LIVE
        // event); if we recorded only on the success branch below,
        // there's a race window where the pull-side gate misses and
        // our own write round-trips through apply. Pre-recording is
        // safe: a write that ultimately fails (RLS rejection, OCC
        // mismatch) produces no LIVE event, so the cache entry just
        // sits idle until the TTL evicts it.
        self.echo
            .record_cloud_write(&id, cloud_version_for_echo(n.version, &id));

        // UPSERT, not CREATE: the local sync_state doesn't yet know
        // the cloud_version after our own successful CREATE round-trip
        // (the apply-side fetch_state only learns about cloud-side
        // writes via LIVE pulls). So a follow-up NodeUpdated event for
        // a node we just CREATEd routes back through this path with
        // `expected_cloud_version = None`, and a plain CREATE blows
        // up with "Database record already exists" even though the
        // intended action is "write the new state". UPSERT is correct
        // for the single-writer-per-id case: a subsequent UPDATE
        // simply replaces the row with the new stamped state. Cloud
        // OCC still applies to legitimate cross-writer races via the
        // explicit UPDATE-with-version path in `update_node`.
        let mut resp = self
            .db
            .query(
                "UPSERT type::record('node', $id) SET \
                    node_type = $node_type, \
                    content = $content, \
                    properties = $properties, \
                    title = $title, \
                    lifecycle_status = $lifecycle_status, \
                    access_tags = $access_tags, \
                    version = $version, \
                    created_at = $created_at, \
                    modified_at = $modified_at \
                 RETURN AFTER",
            )
            .bind(("id", id.clone()))
            .bind(("node_type", n.node_type.clone()))
            .bind(("content", n.content.clone()))
            .bind(("properties", n.properties.clone()))
            .bind(("title", n.title.clone()))
            .bind(("lifecycle_status", n.lifecycle_status.clone()))
            .bind(("access_tags", stamped.access_tags.clone()))
            .bind(("version", n.version))
            .bind(("created_at", surrealdb_types::Datetime::from(n.created_at)))
            .bind((
                "modified_at",
                surrealdb_types::Datetime::from(n.modified_at),
            ))
            .await
            .with_context(|| format!("cloud UPSERT node:{id}"))?
            .check()
            .with_context(|| format!("cloud UPSERT node:{id} returned an error"))?;

        let rows: Vec<CloudVersionRow> = resp.take(0)?;
        match rows.into_iter().next() {
            Some(row) => {
                // Reconcile pre-recorded version with what cloud
                // returned. Should match exactly, but defensively
                // re-record so the cache reflects what cloud holds.
                self.echo
                    .record_cloud_write(&id, cloud_version_for_echo(row.version, &id));
                info!(
                    node_id = id,
                    cloud_version = row.version,
                    "cloud upsert applied"
                );
                Ok(WriteOutcome::Applied {
                    cloud_version: row.version,
                })
            }
            None => {
                warn!(
                    node_id = id,
                    "cloud upsert returned 0 rows — likely RLS rejection (#31 silent-rejection)"
                );
                Ok(WriteOutcome::NotApplied)
            }
        }
    }

    /// Apply an OCC UPDATE to the cloud `node:<id>`. The
    /// `WHERE version = $expected_version` clause is the optimistic
    /// concurrency check; if cloud has moved on, the result is empty
    /// and [`WriteOutcome::NotApplied`] surfaces — the orchestrator
    /// drives the resulting OCC-conflict resolution via
    /// [`crate::conflict::ConflictResolver`].
    ///
    /// `stamped.version()` is the **new** (post-bump) version the
    /// local DB now holds and the cloud row should end up with after
    /// this UPDATE.
    pub async fn update_node(
        &self,
        stamped: &StampedNode,
        expected_version: i64,
    ) -> Result<WriteOutcome> {
        validate_update_versions(stamped.version(), expected_version, stamped.id())?;

        let id = stamped.id().to_string();
        debug!(
            node_id = %id,
            expected_version,
            new_version = stamped.version(),
            "cloud update (OCC)"
        );
        let n = &stamped.node;

        // Pre-record the cloud-echo entry; see `upsert_node` for the
        // race window this closes. Safe under OCC mismatch (no LIVE
        // event will fire for the un-written version).
        self.echo
            .record_cloud_write(&id, cloud_version_for_echo(n.version, &id));

        let mut resp = self
            .db
            .query(
                "UPDATE type::record('node', $id) SET \
                    node_type = $node_type, \
                    content = $content, \
                    properties = $properties, \
                    title = $title, \
                    lifecycle_status = $lifecycle_status, \
                    access_tags = $access_tags, \
                    version = $version, \
                    modified_at = $modified_at \
                 WHERE version = $expected RETURN AFTER",
            )
            .bind(("id", id.clone()))
            .bind(("node_type", n.node_type.clone()))
            .bind(("content", n.content.clone()))
            .bind(("properties", n.properties.clone()))
            .bind(("title", n.title.clone()))
            .bind(("lifecycle_status", n.lifecycle_status.clone()))
            .bind(("access_tags", stamped.access_tags.clone()))
            .bind(("version", n.version))
            .bind((
                "modified_at",
                surrealdb_types::Datetime::from(n.modified_at),
            ))
            .bind(("expected", expected_version))
            .await
            .with_context(|| format!("cloud UPDATE node:{id}"))?
            .check()
            .with_context(|| format!("cloud UPDATE node:{id} returned an error"))?;

        let rows: Vec<CloudVersionRow> = resp.take(0)?;
        match rows.into_iter().next() {
            Some(row) => {
                self.echo
                    .record_cloud_write(&id, cloud_version_for_echo(row.version, &id));
                info!(
                    node_id = id,
                    cloud_version = row.version,
                    "cloud update applied (OCC ok)"
                );
                Ok(WriteOutcome::Applied {
                    cloud_version: row.version,
                })
            }
            None => {
                debug!(
                    node_id = id,
                    expected_version,
                    "cloud update returned 0 rows (OCC conflict, RLS rejection, or absent)"
                );
                Ok(WriteOutcome::NotApplied)
            }
        }
    }

    /// Apply (or re-apply, idempotently) a `relationship` edge.
    ///
    /// Push-path ordering invariant: both endpoint nodes must already
    /// be in cloud — the orchestrator (#15) enforces "nodes before
    /// edges" by sequencing.
    ///
    /// `from_thing` / `to_thing` are full SurrealDB Things in the
    /// `"node:<id>"` form (which is exactly how
    /// `nodespace_core::RelationshipEvent::from_id` / `to_id` already
    /// present them).
    ///
    /// Idempotency: RELATE in SurrealDB does not naturally dedupe by
    /// `(in, out, rel_type)`, so on retry we'd create a duplicate row.
    /// The writer first probes for an equivalent edge under the
    /// authed session; if found, the call is a no-op. The probe runs
    /// under RLS so a duplicate the user can't see (mismatched
    /// `out.access_tags`) will be re-created rather than silently
    /// elided.
    ///
    /// The relationship-table RLS form was validated in
    /// `nodespace-sync` issue #31.
    ///
    /// **Concurrency caveat.** Idempotency is probe-then-write, which
    /// is TOCTOU: two concurrent retries of the same edge can both
    /// observe "no existing row" and both create one. The orchestrator
    /// (#15) serialises events per-edge, so this is safe in practice;
    /// callers reaching for `relate_nodes` directly are responsible
    /// for the same serialisation, or for tolerating the duplicate
    /// downstream. Adding a unique index on `(in, out, rel_type)` in
    /// `assets/cloud-schema.surql` would close the window structurally
    /// — flagged for a follow-up if duplicate edges ever surface.
    ///
    /// **Returned `cloud_version`.** The `relationship` table has no
    /// `version` column — the value reported here is a placeholder
    /// (`1`) and is not meaningful for OCC or echo-guard purposes.
    /// Callers should ignore it for relationship verbs.
    pub async fn relate_nodes(
        &self,
        from_thing: &str,
        to_thing: &str,
        rel_type: &str,
    ) -> Result<WriteOutcome> {
        debug!(
            from = from_thing,
            to = to_thing,
            rel_type,
            "cloud relate (idempotent)"
        );

        let from_rec = parse_node_thing(from_thing)
            .with_context(|| format!("relate: invalid from-thing {from_thing}"))?;
        let to_rec = parse_node_thing(to_thing)
            .with_context(|| format!("relate: invalid to-thing {to_thing}"))?;

        // Probe — under RLS. Bind RecordId values directly so cloud
        // compares record-link-to-record-link, not string-to-record.
        let mut probe = self
            .db
            .query(
                "SELECT VALUE id FROM relationship \
                 WHERE in = $from AND out = $to AND rel_type = $rt LIMIT 1",
            )
            .bind(("from", from_rec.clone()))
            .bind(("to", to_rec.clone()))
            .bind(("rt", rel_type.to_string()))
            .await
            .with_context(|| format!("relationship probe {from_thing}->{to_thing}"))?
            .check()
            .with_context(|| format!("relationship probe {from_thing}->{to_thing} errored"))?;
        let existing: Vec<surrealdb_types::RecordId> = probe.take(0)?;
        if !existing.is_empty() {
            debug!(
                from = from_thing,
                to = to_thing,
                rel_type,
                existing = existing.len(),
                "relationship already exists; no-op"
            );
            return Ok(WriteOutcome::Applied { cloud_version: 1 });
        }

        let mut resp = self
            .db
            .query("RELATE $from->relationship->$to SET rel_type = $rt RETURN AFTER")
            .bind(("from", from_rec))
            .bind(("to", to_rec))
            .bind(("rt", rel_type.to_string()))
            .await
            .with_context(|| format!("cloud RELATE {from_thing}->{to_thing}"))?
            .check()
            .with_context(|| format!("cloud RELATE {from_thing}->{to_thing} errored"))?;

        let created: Vec<surrealdb_types::RecordId> = resp.take(0)?;
        if created.is_empty() {
            warn!(
                from = from_thing,
                to = to_thing,
                rel_type,
                "cloud relate returned 0 rows — likely RLS rejection on `out` node (#31)"
            );
            return Ok(WriteOutcome::NotApplied);
        }
        info!(
            from = from_thing,
            to = to_thing,
            rel_type,
            "cloud relate applied"
        );
        Ok(WriteOutcome::Applied { cloud_version: 1 })
    }

    /// Delete a relationship by its full record id (e.g.
    /// `relationship:abc123` — which is exactly how
    /// `RelationshipDeleted.id` presents it).
    ///
    /// As with [`Self::relate_nodes`], the `cloud_version` field of
    /// the returned [`WriteOutcome::Applied`] is a placeholder (`1`)
    /// — `relationship` rows have no `version` column.
    pub async fn delete_relationship(&self, relationship_thing: &str) -> Result<WriteOutcome> {
        debug!(rel_id = relationship_thing, "cloud delete relationship");
        let rec = parse_relationship_thing(relationship_thing)
            .with_context(|| format!("invalid relationship thing {relationship_thing}"))?;
        let mut resp = self
            .db
            .query("DELETE $thing RETURN BEFORE")
            .bind(("thing", rec))
            .await
            .with_context(|| format!("cloud DELETE {relationship_thing}"))?
            .check()
            .with_context(|| format!("cloud DELETE {relationship_thing} errored"))?;
        let deleted: Vec<surrealdb_types::RecordId> = resp.take(0)?;
        if deleted.is_empty() {
            debug!(
                rel_id = relationship_thing,
                "cloud relationship delete: absent or RLS-rejected"
            );
            return Ok(WriteOutcome::NotApplied);
        }
        Ok(WriteOutcome::Applied { cloud_version: 1 })
    }

    /// Delete `node:<id>` from cloud. Returns [`WriteOutcome::Applied`]
    /// with the pre-delete version on success; `NotApplied` if the
    /// row was absent or RLS-rejected.
    ///
    /// DELETE on cloud also evaluates the Stamped-ACL RLS — the authed
    /// session must hold `:owner` for at least one of the row's
    /// `access_tags` (see `assets/cloud-schema.surql`).
    pub async fn delete_node(&self, node_id: &str) -> Result<WriteOutcome> {
        debug!(node_id, "cloud delete");

        let mut resp = self
            .db
            .query("DELETE type::record('node', $id) RETURN BEFORE")
            .bind(("id", node_id.to_string()))
            .await
            .with_context(|| format!("cloud DELETE node:{node_id}"))?
            .check()
            .with_context(|| format!("cloud DELETE node:{node_id} returned an error"))?;

        let rows: Vec<CloudVersionRow> = resp.take(0)?;
        match rows.into_iter().next() {
            Some(row) => {
                // record_cloud_write on DELETE — the pull-side echo
                // guard needs to see this version too, so an inbound
                // LIVE SELECT delete event for the same id+version
                // can be classified as our own.
                self.echo
                    .record_cloud_write(node_id, cloud_version_for_echo(row.version, node_id));
                info!(node_id, cloud_version = row.version, "cloud delete applied");
                Ok(WriteOutcome::Applied {
                    cloud_version: row.version,
                })
            }
            None => {
                debug!(
                    node_id,
                    "cloud delete returned 0 rows (absent or RLS-rejected)"
                );
                Ok(WriteOutcome::NotApplied)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::push::stamped_node::StampedNode;
    use chrono::Utc;
    use nodespace_core::Node;

    fn fake_stamped(id: &str, version: i64) -> StampedNode {
        StampedNode::new(
            Node {
                id: id.into(),
                node_type: "text".into(),
                content: "x".into(),
                version,
                created_at: Utc::now(),
                modified_at: Utc::now(),
                properties: serde_json::json!({}),
                mentions: vec![],
                mentioned_in: vec![],
                title: None,
                lifecycle_status: "active".into(),
            },
            vec!["col:demo".into()],
        )
    }

    /// `validate_update_versions` is the OCC invariant the public
    /// `update_node` early-returns on. Testing the free fn directly
    /// (rather than driving the writer with an SDK double) keeps the
    /// invariant covered without a live cloud.
    #[test]
    fn validate_update_versions_rejects_non_increasing() {
        // stamped == expected → reject
        assert!(validate_update_versions(3, 3, "n1").is_err());
        // stamped < expected → reject
        assert!(validate_update_versions(2, 3, "n1").is_err());
        // stamped > expected → accept
        assert!(validate_update_versions(4, 3, "n1").is_ok());
    }

    /// The error message must surface the node id and both versions so
    /// the orchestrator's logs identify which event went wrong without
    /// a separate lookup.
    #[test]
    fn validate_update_versions_error_carries_context() {
        let err = validate_update_versions(2, 5, "abc-123").unwrap_err();
        let msg = format!("{err}");
        assert!(msg.contains("abc-123"), "{msg}");
        assert!(msg.contains('2'), "{msg}");
        assert!(msg.contains('5'), "{msg}");
    }

    /// `parse_thing` checks both the table prefix and the colon
    /// separator. Both `parse_node_thing` and `parse_relationship_thing`
    /// share this body — the shared form keeps them honest.
    #[test]
    fn parse_thing_validates_table_prefix() {
        assert!(parse_node_thing("node:abc").is_ok());
        assert!(parse_node_thing("relationship:abc").is_err());
        assert!(parse_node_thing("no-colon").is_err());
        assert!(parse_relationship_thing("relationship:xyz").is_ok());
        assert!(parse_relationship_thing("node:xyz").is_err());
    }

    /// Keep `fake_stamped` exercised so a future drift in the
    /// [`StampedNode`] shape surfaces in this module's tests too.
    #[test]
    fn fake_stamped_preserves_id_and_version() {
        let s = fake_stamped("n1", 7);
        assert_eq!(s.id(), "n1");
        assert_eq!(s.version(), 7);
    }

    #[test]
    fn write_outcome_equality() {
        assert_eq!(
            WriteOutcome::Applied { cloud_version: 4 },
            WriteOutcome::Applied { cloud_version: 4 }
        );
        assert_ne!(
            WriteOutcome::Applied { cloud_version: 4 },
            WriteOutcome::Applied { cloud_version: 5 }
        );
        assert_ne!(
            WriteOutcome::Applied { cloud_version: 4 },
            WriteOutcome::NotApplied
        );
    }

    /// Boot an in-memory SurrealDB and switch into a throwaway
    /// namespace + database. Test-only — uses the `kv-mem`
    /// dev-dependency feature so the production `surrealdb` build
    /// (`protocol-ws` only) isn't affected.
    async fn in_memory_db() -> surrealdb::Surreal<surrealdb::engine::any::Any> {
        let db = surrealdb::engine::any::connect("mem://")
            .await
            .expect("connect in-memory surreal");
        db.use_ns("test")
            .use_db("test")
            .await
            .expect("use test ns/db");
        db
    }

    /// Regression test for the duplicate-CREATE bug (issue #48) that
    /// `upsert_node` exists to fix.
    ///
    /// The bug: one user write produces a `NodeCreated` followed by
    /// N `NodeUpdated` events. The local sync_state on the apply
    /// side only learns about cloud-side versions via LIVE pulls,
    /// so the follow-up `NodeUpdated` arrives at
    /// `handle_node_upsert` with `expected_cloud_version = None`
    /// (same as the original create). With CREATE semantics that
    /// follow-up failed with "Database record already exists".
    /// UPSERT collapses both cases.
    ///
    /// This test exercises the actual query path against an
    /// in-memory SurrealDB: two consecutive `upsert_node` calls
    /// with the same id, simulating the
    /// `(NodeCreated, NodeUpdated)` race. A regression that swaps
    /// UPSERT back to CREATE fails this test on the second call.
    #[tokio::test]
    async fn upsert_node_overwrites_existing_row() {
        let db = in_memory_db().await;
        let echo = Arc::new(EchoGuard::new());
        let writer = CloudWriter::new(db.clone(), echo);

        // First write: simulates the `NodeCreated` event.
        let first = fake_stamped("regress-1", 1);
        let outcome = writer
            .upsert_node(&first)
            .await
            .expect("first upsert returns Ok");
        assert_eq!(outcome, WriteOutcome::Applied { cloud_version: 1 });

        // Second write: simulates the follow-up `NodeUpdated` event
        // routed through the same `expected_cloud_version = None`
        // branch the consumer takes when the local sync_state
        // hasn't yet caught up. Content differs to verify the row
        // actually got overwritten (not silently no-op'd).
        let mut second_node = first.node.clone();
        second_node.content = "updated".into();
        second_node.version = 2;
        let second = StampedNode::new(second_node, first.access_tags.clone());

        let outcome = writer
            .upsert_node(&second)
            .await
            .expect("second upsert does NOT fail with `already exists`");
        assert_eq!(outcome, WriteOutcome::Applied { cloud_version: 2 });

        // Verify the row was actually overwritten with the second
        // payload — UPSERT shouldn't silently keep the first.
        let mut resp = db
            .query("SELECT version, content FROM type::record('node', $id)")
            .bind(("id", "regress-1".to_string()))
            .await
            .expect("post-write read query")
            .check()
            .expect("post-write read check");
        #[derive(Debug, serde::Deserialize, surrealdb::types::SurrealValue)]
        #[surreal(crate = "surrealdb::types")]
        struct Row {
            version: i64,
            content: String,
        }
        let rows: Vec<Row> = resp.take(0).expect("post-write row");
        let row = rows.into_iter().next().expect("row exists");
        assert_eq!(row.version, 2);
        assert_eq!(row.content, "updated");
    }
}
