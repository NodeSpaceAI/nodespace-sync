//! PostgREST push-path writer for the Supabase backend.
//!
//! Replaces the SurrealDB-SDK [`super::cloud_writer`] for the Supabase migration
//! (epic NodeSpaceAI/nodespace-sync#88, ADR-036). All cloud writes go through
//! Supabase's PostgREST endpoint (`/rest/v1`), authenticated as the end user
//! (JWT) so Postgres RLS gates every write server-side.
//!
//! ## Rejection semantics (validated in experiment 22)
//! - **INSERT** rejected by RLS → HTTP error carrying SQLSTATE **`42501`**.
//! - **UPDATE / DELETE** rejected by RLS, or an **OCC** miss (`version` moved on),
//!   or an absent row → **silent**: HTTP 2xx with **zero** affected rows.
//!
//! Both collapse to [`WriteOutcome::NotApplied`]; the orchestrator disambiguates
//! with a follow-up probe (same contract as the SurrealDB writer).
//!
//! ## Schema targeting
//! Tenant tables live in a non-`public` schema, so every request carries
//! `Accept-Profile` / `Content-Profile: {schema}`.
//!
//! ## No read-after-INSERT
//! A freshly-inserted node is an orphan (no `member_of` edge yet) and therefore
//! invisible to the RLS `SELECT` policy — a `return=representation` INSERT would
//! 42501 on the implicit read-back. So INSERTs use `Prefer: return=minimal` and
//! we trust the version we wrote. New node + `member_of` are written atomically
//! through the `insert_node_with_member_of` RPC.

use std::sync::Arc;

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Utc};
use serde_json::Value;

use crate::echo::{cloud_version_for_echo, EchoGuard};

/// SQLSTATE PostgreSQL raises when an INSERT violates an RLS `WITH CHECK` policy.
pub const SQLSTATE_RLS_VIOLATION: &str = "42501";

/// Outcome of a single cloud write.
///
/// Both an RLS rejection and an OCC/absent-row miss can surface as zero affected
/// rows (the silent-rejection finding, experiment 22), so they collapse into
/// [`WriteOutcome::NotApplied`]; the orchestrator disambiguates with a follow-up
/// probe (T8). Lives here — the PostgREST writer is the only producer now that
/// the SurrealDB `CloudWriter` is gone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteOutcome {
    /// INSERT/UPDATE landed. `cloud_version` is the version the cloud row now
    /// holds (read back from `return=representation`, or the written version for
    /// `return=minimal` inserts).
    Applied { cloud_version: i64 },
    /// Zero rows affected: RLS rejection (`42501`), OCC miss (`version` moved on),
    /// or an absent row. The writer does not distinguish them.
    NotApplied,
}

/// Per-request timeout. A sync daemon must bound every network call — the error
/// taxonomy treats a slow/dead endpoint as transient-retryable, which only works
/// if the call actually returns rather than hanging the push pipeline behind it.
const REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
const CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Connection + schema parameters for the PostgREST writer.
#[derive(Clone)]
pub struct PostgrestConfig {
    /// Project URL, e.g. `https://abc.supabase.co`.
    pub base_url: String,
    /// Project anon/publishable key (the `apikey` header).
    pub anon_key: String,
    /// Tenant schema, e.g. `tenant_demo`.
    pub schema: String,
}

// Manual Debug: never print key material, so the pattern isn't copied onto
// something secret later. (The per-call user `jwt` is never stored at all.)
impl std::fmt::Debug for PostgrestConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgrestConfig")
            .field("base_url", &self.base_url)
            .field("anon_key", &"<redacted>")
            .field("schema", &self.schema)
            .finish()
    }
}

impl PostgrestConfig {
    pub fn new(
        base_url: impl Into<String>,
        anon_key: impl Into<String>,
        schema: impl Into<String>,
    ) -> Self {
        Self {
            base_url: base_url.into(),
            anon_key: anon_key.into(),
            schema: schema.into(),
        }
    }
}

/// URL of a table resource: `{base}/rest/v1/{table}`.
pub fn table_url(base_url: &str, table: &str) -> String {
    format!("{}/rest/v1/{}", base_url.trim_end_matches('/'), table)
}

/// Format a vector in pgvector's text input form `[f1,f2,…]` (#97). PostgREST
/// casts the string to the `vector` column type server-side.
pub fn pgvector_text(vector: &[f32]) -> String {
    let mut s = String::with_capacity(vector.len() * 8 + 2);
    s.push('[');
    for (i, v) in vector.iter().enumerate() {
        if i > 0 {
            s.push(',');
        }
        s.push_str(&v.to_string());
    }
    s.push(']');
    s
}

/// URL of a stored-procedure resource: `{base}/rest/v1/rpc/{fn}`.
pub fn rpc_url(base_url: &str, function: &str) -> String {
    format!(
        "{}/rest/v1/rpc/{}",
        base_url.trim_end_matches('/'),
        function
    )
}

/// Optimistic-concurrency filter as PostgREST query params: the row must still
/// match `id`, the `expected_version`, AND be live (`is_deleted=false`) for the
/// write to land.
///
/// The `is_deleted=false` term makes resurrection protection *enforced* rather
/// than implicit: a soft delete (#193) does not bump `version`, so an OCC keyed
/// on `id`+`version` alone would still match a tombstoned row and write live
/// content + a bumped version into it. Excluding tombstones means an update onto
/// a deleted row affects zero rows → `NotApplied` → the caller routes to the
/// conflict probe and resolves it as a `DeleteConflict` (delete-wins, ADR-026).
pub fn occ_query(id: &str, expected_version: i64) -> Vec<(String, String)> {
    vec![
        ("id".to_string(), format!("eq.{id}")),
        ("version".to_string(), format!("eq.{expected_version}")),
        ("is_deleted".to_string(), "eq.false".to_string()),
    ]
}

/// Does an HTTP error body / status indicate an RLS `42501` INSERT rejection?
/// PostgREST surfaces it as 401/403 with the SQLSTATE in the JSON `code` field
/// (and usually in the message text).
pub fn is_rls_rejection(status: u16, body: &str) -> bool {
    if status != 401 && status != 403 {
        return false;
    }
    if let Ok(v) = serde_json::from_str::<Value>(body) {
        if v.get("code").and_then(Value::as_str) == Some(SQLSTATE_RLS_VIOLATION) {
            return true;
        }
    }
    body.contains(SQLSTATE_RLS_VIOLATION)
}

/// Classify an INSERT response. Success (2xx) → `Applied` at the version we
/// wrote (no read-back); `42501` → `NotApplied`; anything else is an error.
pub fn classify_insert(status: u16, body: &str, written_version: i64) -> Result<WriteOutcome> {
    if (200..300).contains(&status) {
        return Ok(WriteOutcome::Applied {
            cloud_version: written_version,
        });
    }
    if is_rls_rejection(status, body) {
        return Ok(WriteOutcome::NotApplied);
    }
    bail!("PostgREST INSERT failed: HTTP {status}: {body}")
}

/// SQLSTATE PostgreSQL raises when an INSERT violates a unique / primary-key
/// constraint.
pub const SQLSTATE_UNIQUE_VIOLATION: &str = "23505";

/// Namespace for deriving a deterministic `member_of` edge id (UUIDv5) so
/// re-ensuring membership is idempotent. Stable forever.
const MEMBER_OF_ID_NAMESPACE: uuid::Uuid =
    uuid::Uuid::from_u128(0x6d65_6d62_6572_5f6f_665f_6e73_5f76_3501);

/// Does the response indicate a unique / primary-key violation (`23505`)?
/// PostgREST surfaces it as HTTP 409 with the SQLSTATE in the JSON `code`.
pub fn is_unique_violation(status: u16, body: &str) -> bool {
    if status != 409 {
        return false;
    }
    serde_json::from_str::<Value>(body)
        .ok()
        .and_then(|v| v.get("code").and_then(Value::as_str).map(str::to_string))
        .is_some_and(|c| c == SQLSTATE_UNIQUE_VIOLATION)
}

/// Classify a relationship-edge INSERT. Like [`classify_insert`], but a unique /
/// PK violation (`23505`) is **idempotent success**: the edge has a deterministic
/// id (#105), so a duplicate insert means the edge already exists — `Applied`,
/// not an error.
pub fn classify_edge_insert(status: u16, body: &str) -> Result<WriteOutcome> {
    if is_unique_violation(status, body) {
        return Ok(WriteOutcome::Applied { cloud_version: 1 });
    }
    classify_insert(status, body, 1)
}

/// Classify an UPDATE/DELETE response sent with `Prefer: return=representation`.
/// The body is the array of affected rows: empty → `NotApplied` (RLS reject /
/// OCC miss / absent); non-empty → `Applied` at the returned row's `version`
/// (falling back to `written_version` if absent, e.g. DELETE).
pub fn classify_mutation(status: u16, body: &str, written_version: i64) -> Result<WriteOutcome> {
    if !(200..300).contains(&status) {
        // A mutation that errors (rather than affecting 0 rows) is a real fault.
        if is_rls_rejection(status, body) {
            return Ok(WriteOutcome::NotApplied);
        }
        bail!("PostgREST mutation failed: HTTP {status}: {body}");
    }
    let rows: Vec<Value> = serde_json::from_str(body).unwrap_or_default();
    match rows.first() {
        None => Ok(WriteOutcome::NotApplied),
        Some(row) => {
            let cloud_version = row
                .get("version")
                .and_then(Value::as_i64)
                .unwrap_or(written_version);
            Ok(WriteOutcome::Applied { cloud_version })
        }
    }
}

/// PostgREST writer. Holds a shared HTTP client + the echo guard; each call
/// takes the acting user's JWT so RLS is evaluated as that user.
pub struct PostgrestWriter {
    http: reqwest::Client,
    config: PostgrestConfig,
    echo: Arc<EchoGuard>,
}

impl PostgrestWriter {
    pub fn new(config: PostgrestConfig, echo: Arc<EchoGuard>) -> Self {
        let http = reqwest::Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .connect_timeout(CONNECT_TIMEOUT)
            .build()
            .expect("reqwest client builds with rustls (compile-time backend)");
        Self { http, config, echo }
    }

    fn auth(&self, req: reqwest::RequestBuilder, jwt: &str) -> reqwest::RequestBuilder {
        req.header("apikey", &self.config.anon_key)
            .header("Authorization", format!("Bearer {jwt}"))
    }

    /// INSERT a node row. Uses `Prefer: return=minimal` (no read-after-insert).
    /// `42501` → `NotApplied`. On success records the echo `cloud_written` entry.
    ///
    /// Requires a client-supplied `id`: with `return=minimal` we never see a
    /// server-generated id, and echo prevention (ADR-027) must key on it — a
    /// write whose own change can't be echo-filtered would loop back through the
    /// pull stream as a foreign change, so we refuse it rather than risk that.
    pub async fn insert_node(&self, jwt: &str, node: &Value, version: i64) -> Result<WriteOutcome> {
        let id = require_id(node)?;
        let resp = self
            .auth(
                self.http.post(table_url(&self.config.base_url, "nodes")),
                jwt,
            )
            .header("Content-Profile", &self.config.schema)
            .header("Prefer", "return=minimal")
            .json(node)
            .send()
            .await
            .context("INSERT nodes request")?;
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        let outcome = classify_insert(status, &body, version)?;
        if matches!(outcome, WriteOutcome::Applied { .. }) {
            self.echo
                .record_cloud_write(id, cloud_version_for_echo(version, id));
        }
        Ok(outcome)
    }

    /// UPDATE a node under OCC: only lands if the cloud row still holds
    /// `expected_version`. Zero affected rows → `NotApplied`.
    ///
    /// `new_version` is the single source of truth for the row's next version: it
    /// is injected into the patch here (overriding any `version` the caller put
    /// there) so the written version and the echo entry can't disagree.
    pub async fn update_node(
        &self,
        jwt: &str,
        id: &str,
        patch: &Value,
        expected_version: i64,
        new_version: i64,
    ) -> Result<WriteOutcome> {
        let mut body_obj = patch.clone();
        if let Some(map) = body_obj.as_object_mut() {
            map.insert("version".to_string(), serde_json::json!(new_version));
        }
        let resp = self
            .auth(
                self.http.patch(table_url(&self.config.base_url, "nodes")),
                jwt,
            )
            .query(&occ_query(id, expected_version))
            .header("Content-Profile", &self.config.schema)
            .header("Accept-Profile", &self.config.schema)
            .header("Prefer", "return=representation")
            .json(&body_obj)
            .send()
            .await
            .context("UPDATE nodes request")?;
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        let outcome = classify_mutation(status, &body, new_version)?;
        if let WriteOutcome::Applied { cloud_version } = &outcome {
            self.echo
                .record_cloud_write(id, cloud_version_for_echo(*cloud_version, id));
        }
        Ok(outcome)
    }

    /// DELETE a node by id. Zero affected rows → `NotApplied`. Intentionally has
    /// no OCC/version guard — delete-wins is the ADR-026 LWW tie-break, so a
    /// delete deliberately beats a racing concurrent update.
    pub async fn delete_node(&self, jwt: &str, id: &str) -> Result<WriteOutcome> {
        // Delete-wins via SOFT delete (ADR-042 / #193): set the tombstone instead
        // of removing the row, so the delete replicates through Realtime AND the
        // upsert-only reconnect catch-up (a hard DELETE is invisible to a
        // `sync_seq > cursor` select, so an offline/concurrently-editing peer would
        // never learn of it). No OCC — a delete always wins; the `sync_seq` trigger
        // bumps the cursor on this UPDATE.
        let patch = serde_json::json!({ "is_deleted": true, "deleted_at": Utc::now() });
        let resp = self
            .auth(
                self.http.patch(table_url(&self.config.base_url, "nodes")),
                jwt,
            )
            .query(&[("id", format!("eq.{id}"))])
            .header("Content-Profile", &self.config.schema)
            .header("Accept-Profile", &self.config.schema)
            .header("Prefer", "return=representation")
            .json(&patch)
            .send()
            .await
            .context("soft-delete nodes request")?;
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        classify_mutation(status, &body, 0)
    }

    /// Replace a node's vectors in the cloud `embeddings` table (#97).
    ///
    /// There is no unique `(node_id, chunk_index)` to upsert on, and core's
    /// `upsert_embeddings` replaces a node's vectors wholesale, so this mirrors
    /// it: DELETE the node's rows, then INSERT the new set. Both writes are
    /// RLS-gated by the caller's *write* access to the node (`embeddings_delete`
    /// / `embeddings_insert` follow `user_can_write_node`), so a `readOnly`
    /// member's push is silently rejected → `NotApplied`. Vectors are sent in
    /// pgvector's text form (`"[f1,f2,…]"`); `id` is server-generated.
    ///
    /// `rows` are `(chunk_index, content, vector)`. Empty `rows` just clears the
    /// node's cloud embeddings (the DELETE) — e.g. when a node is re-indexed to
    /// fewer chunks. Embeddings ride their own path; a rejection here never
    /// blocks node/edge sync.
    pub async fn replace_node_embeddings(
        &self,
        jwt: &str,
        node_id: &str,
        rows: &[(i32, String, Vec<f32>)],
    ) -> Result<WriteOutcome> {
        let del = self
            .auth(
                self.http
                    .delete(table_url(&self.config.base_url, "embeddings")),
                jwt,
            )
            .query(&[("node_id", format!("eq.{node_id}"))])
            .header("Content-Profile", &self.config.schema)
            .header("Accept-Profile", &self.config.schema)
            .header("Prefer", "return=minimal")
            .send()
            .await
            .context("DELETE embeddings request")?;
        let del_status = del.status().as_u16();
        let del_body = del.text().await.unwrap_or_default();
        // A `readOnly` member can't write embeddings: the DELETE is RLS-rejected,
        // nothing was removed, so it's safe to report NotApplied and let the cursor
        // advance (embeddings ride their own path; the read-only push just re-rejects).
        if is_rls_rejection(del_status, &del_body) {
            return Ok(WriteOutcome::NotApplied);
        }
        // Any other non-success DELETE is a real error — bail so the cursor holds.
        // We must know the DELETE's outcome before the INSERT half (#203).
        if !(200..300).contains(&del_status) {
            bail!("DELETE embeddings failed: HTTP {del_status}: {del_body}");
        }
        // Past this point the DELETE SUCCEEDED — the node's cloud vectors are gone.

        if rows.is_empty() {
            return Ok(WriteOutcome::Applied { cloud_version: 0 });
        }

        let payload: Vec<Value> = rows
            .iter()
            .map(|(chunk_index, content, vector)| {
                serde_json::json!({
                    "node_id": node_id,
                    "chunk_index": chunk_index,
                    "content": content,
                    "vector": pgvector_text(vector),
                })
            })
            .collect();

        let resp = self
            .auth(
                self.http
                    .post(table_url(&self.config.base_url, "embeddings")),
                jwt,
            )
            .header("Content-Profile", &self.config.schema)
            .header("Prefer", "return=minimal")
            .json(&payload)
            .send()
            .await
            .context("INSERT embeddings request")?;
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        // #203: the replace is a non-atomic DELETE-then-INSERT and the DELETE above
        // already succeeded (a readOnly member returned NotApplied before any
        // deletion). If the INSERT half is `NotApplied` now, the cloud is left with
        // NO vectors for this node while `Ok(NotApplied)` would let the sweep advance
        // its cursor past the node — the vectors are silently lost until a local
        // recompute. Surface it as an error so the embedding cursor HOLDS and the
        // replace is retried next sweep (the embedding cursor is independent of
        // node/edge sync, so this never blocks them).
        match classify_insert(status, &body, 0)? {
            WriteOutcome::NotApplied => bail!(
                "replace_node_embeddings: INSERT not applied after the DELETE succeeded — \
                 holding cursor to avoid losing node {node_id}'s cloud vectors"
            ),
            applied => Ok(applied),
        }
    }

    /// Atomically INSERT a new node together with its `member_of` edge, via the
    /// `insert_node_with_member_of` RPC (a single transaction — avoids the
    /// orphan window). The RPC lives in the tenant schema (T1).
    pub async fn insert_node_with_member_of(
        &self,
        jwt: &str,
        node: &Value,
        collection_id: &str,
        version: i64,
    ) -> Result<WriteOutcome> {
        let id = require_id(node)?;
        let args = serde_json::json!({ "p_node": node, "p_collection_id": collection_id });
        let resp = self
            .auth(
                self.http
                    .post(rpc_url(&self.config.base_url, "insert_node_with_member_of")),
                jwt,
            )
            .header("Content-Profile", &self.config.schema)
            .header("Prefer", "return=minimal")
            .json(&args)
            .send()
            .await
            .context("rpc insert_node_with_member_of")?;
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        // The node already exists in cloud (a re-push, or a leftover row from an
        // earlier run — e.g. today's date page). The atomic RPC is all-or-nothing,
        // so its member_of edge may be MISSING for such a row, which makes every
        // has_child edge onto it RLS-reject and its children never nest. Ensure the
        // membership edge idempotently and report success — the node IS present.
        if is_unique_violation(status, &body) {
            self.ensure_member_of(jwt, id, collection_id).await?;
            self.echo
                .record_cloud_write(id, cloud_version_for_echo(version, id));
            return Ok(WriteOutcome::Applied {
                cloud_version: version,
            });
        }
        let outcome = classify_insert(status, &body, version)?;
        if matches!(outcome, WriteOutcome::Applied { .. }) {
            self.echo
                .record_cloud_write(id, cloud_version_for_echo(version, id));
        }
        Ok(outcome)
    }

    /// Idempotently ensure a `member_of(collection → node)` edge exists. Uses a
    /// deterministic edge id so a re-run collides on the PK (a benign 23505 the
    /// edge classifier treats as success). Needed when a node already exists in
    /// cloud without its membership edge — otherwise its children's has_child
    /// edges RLS-reject.
    pub async fn ensure_member_of(
        &self,
        jwt: &str,
        node_id: &str,
        collection_id: &str,
    ) -> Result<WriteOutcome> {
        let id = uuid::Uuid::new_v5(
            &MEMBER_OF_ID_NAMESPACE,
            format!("{collection_id}:{node_id}:member_of").as_bytes(),
        )
        .to_string();
        let edge = serde_json::json!({
            "id": id,
            "in_node": collection_id,
            "out_node": node_id,
            "relationship_type": "member_of",
        });
        self.insert_relationship(jwt, &edge).await
    }

    /// UPSERT a relationship edge (`has_child` / `member_of`). `42501` →
    /// `NotApplied`. Uses `return=minimal` + `resolution=merge-duplicates`.
    ///
    /// The edge `id` is a deterministic UUIDv5 of its endpoints, so a re-pushed edge
    /// hits the same PK row. A plain INSERT then 23505-conflicts and the existing
    /// row is left untouched — which silently drops a **reorder** (a has_child whose
    /// only change is `properties.order`), since the row already exists (epic #162 /
    /// S2). `merge-duplicates` turns the conflict into an UPDATE so the new order
    /// lands. INSERT of a brand-new edge is unaffected.
    pub async fn insert_relationship(&self, jwt: &str, edge: &Value) -> Result<WriteOutcome> {
        let resp = self
            .auth(
                self.http
                    .post(table_url(&self.config.base_url, "relationships")),
                jwt,
            )
            .header("Content-Profile", &self.config.schema)
            .header("Prefer", "return=minimal, resolution=merge-duplicates")
            .json(edge)
            .send()
            .await
            .context("UPSERT relationships request")?;
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        // merge-duplicates updates on PK conflict; a stray 23505 is still idempotent.
        classify_edge_insert(status, &body)
    }

    /// DELETE a relationship edge by id. Zero affected rows → `NotApplied`.
    pub async fn delete_relationship(&self, jwt: &str, id: &str) -> Result<WriteOutcome> {
        let resp = self
            .auth(
                self.http
                    .delete(table_url(&self.config.base_url, "relationships")),
                jwt,
            )
            .query(&[("id", format!("eq.{id}"))])
            .header("Content-Profile", &self.config.schema)
            .header("Accept-Profile", &self.config.schema)
            .header("Prefer", "return=representation")
            .send()
            .await
            .context("DELETE relationships request")?;
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        classify_mutation(status, &body, 0)
    }

    /// Probe the live cloud state of a node for OCC conflict resolution (RLS-gated,
    /// as the acting user): its `version` + `modified_at` (the true-LWW tie-break,
    /// #114) and its parent — the `in_node` of its incoming `has_child` edge — for
    /// structural-conflict detection. `Ok(None)` ⇒ the row is absent (hard-deleted
    /// on cloud, or RLS-hidden — the `nodes` table has no soft-delete column). Used
    /// to disambiguate a `NotApplied` UPDATE (T8).
    ///
    /// NOTE: this is two sequential RLS GETs (`nodes` then `relationships`) read at
    /// different instants — not a consistent snapshot. Fine for a best-effort
    /// conflict path; if it ever matters, a single embedded-resource select would
    /// fold both into one round-trip.
    pub async fn probe_node(&self, jwt: &str, id: &str) -> Result<Option<CloudNodeProbe>> {
        let resp = self
            .auth(
                self.http.get(table_url(&self.config.base_url, "nodes")),
                jwt,
            )
            .query(&[
                ("id".to_string(), format!("eq.{id}")),
                (
                    "select".to_string(),
                    "version,modified_at,is_deleted".to_string(),
                ),
            ])
            .header("Accept-Profile", &self.config.schema)
            .send()
            .await
            .context("probe nodes request")?;
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        if !(200..300).contains(&status) {
            bail!("PostgREST probe failed: HTTP {status}: {body}");
        }
        let rows: Vec<Value> = serde_json::from_str(&body).unwrap_or_default();
        let Some(row) = rows.first() else {
            return Ok(None);
        };
        let version = row
            .get("version")
            .and_then(Value::as_i64)
            .context("probe row missing version")?;
        // Fall back to the epoch (oldest) on a missing/unparseable timestamp, so
        // an unreadable cloud time degrades to local-wins rather than surprising
        // the user by routing their edit to Recovered Items.
        let modified_at = row
            .get("modified_at")
            .and_then(Value::as_str)
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|d| d.with_timezone(&Utc))
            .unwrap_or_else(|| DateTime::<Utc>::from_timestamp(0, 0).expect("epoch"));
        // Soft-delete tombstone (ADR-042). A `true` here routes the push conflict
        // to `DeleteConflict` (cloud-delete wins) so a concurrent local edit does
        // NOT resurrect the node by re-pushing onto the tombstone row.
        let is_deleted = row
            .get("is_deleted")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let parent_id = self.probe_parent(jwt, id).await?;
        Ok(Some(CloudNodeProbe {
            version,
            modified_at,
            is_deleted,
            parent_id,
        }))
    }

    /// The node's parent id: the `in_node` of its incoming `has_child` edge, if
    /// any. RLS-gated as the acting user.
    async fn probe_parent(&self, jwt: &str, id: &str) -> Result<Option<String>> {
        let resp = self
            .auth(
                self.http
                    .get(table_url(&self.config.base_url, "relationships")),
                jwt,
            )
            .query(&[
                ("out_node".to_string(), format!("eq.{id}")),
                ("relationship_type".to_string(), "eq.has_child".to_string()),
                ("select".to_string(), "in_node".to_string()),
                ("limit".to_string(), "1".to_string()),
            ])
            .header("Accept-Profile", &self.config.schema)
            .send()
            .await
            .context("probe parent request")?;
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        if !(200..300).contains(&status) {
            bail!("PostgREST parent probe failed: HTTP {status}: {body}");
        }
        let rows: Vec<Value> = serde_json::from_str(&body).unwrap_or_default();
        Ok(rows
            .first()
            .and_then(|r| r.get("in_node"))
            .and_then(Value::as_str)
            .map(str::to_owned))
    }

    /// Count how many of `ids` exist in the cloud `nodes` table (RLS-gated). Used
    /// by the Core→Pro migration (T16) to verify the **migrated set** specifically
    /// landed — scoped to the pushed ids so unrelated pre-existing rows can't mask
    /// a dropped node (a plain `count(*)` would). Queries in batches (PostgREST
    /// `id=in.(…)` + `select=count`) to bound URL length.
    pub async fn count_present(&self, jwt: &str, ids: &[String]) -> Result<usize> {
        const BATCH: usize = 100;
        let mut found = 0usize;
        for chunk in ids.chunks(BATCH) {
            let in_list = format!("in.({})", chunk.join(","));
            let resp = self
                .auth(
                    self.http.get(table_url(&self.config.base_url, "nodes")),
                    jwt,
                )
                .query(&[
                    ("id".to_string(), in_list),
                    ("select".to_string(), "count".to_string()),
                ])
                .header("Accept-Profile", &self.config.schema)
                .send()
                .await
                .context("count_present request")?;
            let status = resp.status().as_u16();
            let body = resp.text().await.unwrap_or_default();
            if !(200..300).contains(&status) {
                bail!("PostgREST count_present failed: HTTP {status}: {body}");
            }
            let rows: Vec<Value> = serde_json::from_str(&body).unwrap_or_default();
            found += rows
                .first()
                .and_then(|r| r.get("count"))
                .and_then(Value::as_u64)
                .unwrap_or(0) as usize;
        }
        Ok(found)
    }
}

/// The cloud-side fields the [`ConflictResolver`](crate::conflict::ConflictResolver)
/// needs to resolve an OCC miss: version + `modified_at` (LWW) + parent (structural).
#[derive(Debug, Clone)]
pub struct CloudNodeProbe {
    pub version: i64,
    pub modified_at: DateTime<Utc>,
    /// `true` when the cloud row is a soft-delete tombstone (ADR-042). Drives the
    /// `DeleteConflict` classification so a concurrent local edit loses to the
    /// delete instead of re-creating the node.
    pub is_deleted: bool,
    pub parent_id: Option<String>,
}

/// A node write must carry a non-empty client-supplied `id` so echo prevention
/// can key on it (ADR-027). See `insert_node`.
fn require_id(node: &Value) -> Result<&str> {
    match node.get("id").and_then(Value::as_str) {
        Some(id) if !id.is_empty() => Ok(id),
        _ => bail!("node write requires a non-empty client-supplied `id`"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn require_id_rejects_missing_or_empty() {
        assert_eq!(require_id(&json!({"id": "abc", "x": 1})).unwrap(), "abc");
        assert!(require_id(&json!({"x": 1})).is_err());
        assert!(require_id(&json!({"id": ""})).is_err());
    }

    #[test]
    fn pgvector_text_formats_bracketed_csv() {
        assert_eq!(pgvector_text(&[]), "[]");
        assert_eq!(pgvector_text(&[1.0]), "[1]");
        assert_eq!(pgvector_text(&[0.5, -1.25, 2.0]), "[0.5,-1.25,2]");
    }

    #[test]
    fn urls_are_rest_v1_scoped() {
        assert_eq!(
            table_url("https://x.supabase.co", "nodes"),
            "https://x.supabase.co/rest/v1/nodes"
        );
        assert_eq!(
            table_url("https://x.supabase.co/", "nodes"),
            "https://x.supabase.co/rest/v1/nodes"
        );
        assert_eq!(
            rpc_url("https://x.supabase.co", "insert_node_with_member_of"),
            "https://x.supabase.co/rest/v1/rpc/insert_node_with_member_of"
        );
    }

    #[test]
    fn occ_query_matches_id_version_and_excludes_tombstones() {
        let q = occ_query("abc", 4);
        assert_eq!(
            q,
            vec![
                ("id".into(), "eq.abc".into()),
                ("version".into(), "eq.4".into()),
                // Guards against resurrecting a soft-deleted row: an OCC update
                // onto a tombstone must miss (zero rows) so it routes to the
                // conflict probe instead of writing live content into a delete.
                ("is_deleted".into(), "eq.false".into()),
            ]
        );
    }

    #[test]
    fn detects_rls_rejection_from_code_or_text() {
        assert!(is_rls_rejection(
            403,
            r#"{"code":"42501","message":"new row violates row-level security policy"}"#
        ));
        assert!(is_rls_rejection(401, "ERROR: 42501 permission denied"));
        assert!(!is_rls_rejection(200, "{}"));
        assert!(!is_rls_rejection(409, r#"{"code":"23505"}"#)); // unique violation, not RLS
        assert!(!is_rls_rejection(403, r#"{"code":"23505"}"#));
    }

    #[test]
    fn insert_success_applies_written_version() {
        let o = classify_insert(201, "", 3).unwrap();
        assert!(matches!(o, WriteOutcome::Applied { cloud_version: 3 }));
    }

    #[test]
    fn insert_42501_is_not_applied() {
        let o = classify_insert(403, r#"{"code":"42501"}"#, 3).unwrap();
        assert!(matches!(o, WriteOutcome::NotApplied));
    }

    #[test]
    fn insert_other_error_is_fault() {
        assert!(classify_insert(500, "boom", 3).is_err());
        // A node id clash stays a fault on the generic insert path.
        assert!(classify_insert(409, r#"{"code":"23505","message":"dup"}"#, 3).is_err());
    }

    #[test]
    fn detects_unique_violation_only_on_409_23505() {
        assert!(is_unique_violation(
            409,
            r#"{"code":"23505","message":"dup key"}"#
        ));
        assert!(!is_unique_violation(409, r#"{"code":"42501"}"#)); // RLS, not unique
        assert!(!is_unique_violation(403, r#"{"code":"23505"}"#)); // wrong status
        assert!(!is_unique_violation(201, ""));
    }

    #[test]
    fn edge_insert_treats_unique_violation_as_idempotent() {
        // #105: a deterministic-id edge re-insert (23505) is idempotent success,
        // unlike the node path which faults.
        assert!(matches!(
            classify_edge_insert(409, r#"{"code":"23505","message":"dup key"}"#).unwrap(),
            WriteOutcome::Applied { .. }
        ));
        assert!(matches!(
            classify_edge_insert(201, "").unwrap(),
            WriteOutcome::Applied { .. }
        ));
        assert!(matches!(
            classify_edge_insert(403, r#"{"code":"42501"}"#).unwrap(),
            WriteOutcome::NotApplied
        ));
        assert!(classify_edge_insert(500, "boom").is_err());
    }

    #[test]
    fn mutation_zero_rows_is_not_applied() {
        // Empty representation → RLS reject / OCC miss / absent row.
        let o = classify_mutation(200, "[]", 5).unwrap();
        assert!(matches!(o, WriteOutcome::NotApplied));
    }

    #[test]
    fn mutation_with_row_applies_returned_version() {
        let body = json!([{ "id": "abc", "version": 7 }]).to_string();
        let o = classify_mutation(200, &body, 5).unwrap();
        assert!(matches!(o, WriteOutcome::Applied { cloud_version: 7 }));
    }

    #[test]
    fn mutation_row_without_version_falls_back_to_written() {
        // DELETE representation may not carry version in all shapes.
        let body = json!([{ "id": "abc" }]).to_string();
        let o = classify_mutation(200, &body, 9).unwrap();
        assert!(matches!(o, WriteOutcome::Applied { cloud_version: 9 }));
    }

    #[test]
    fn mutation_42501_is_not_applied_and_other_errors_fault() {
        assert!(matches!(
            classify_mutation(403, r#"{"code":"42501"}"#, 1).unwrap(),
            WriteOutcome::NotApplied
        ));
        assert!(classify_mutation(500, "boom", 1).is_err());
    }

    /// End-to-end write-path check against a live project. Ignored by default —
    /// run with env from a seeded tenant (an owner of `SUPABASE_TEST_COLLECTION`
    /// and an unprivileged "stranger"):
    ///
    /// ```bash
    /// SUPABASE_URL=… SUPABASE_ANON_KEY=… SUPABASE_TEST_SCHEMA=tenant_demo \
    /// SUPABASE_TEST_COLLECTION=<uuid> SUPABASE_OWNER_JWT=… SUPABASE_STRANGER_JWT=… \
    /// cargo test -p nodespace-sync postgrest::tests::live_write_path -- --ignored --nocapture
    /// ```
    ///
    /// Exercises: atomic node+member_of insert (owner) → Applied; OCC update
    /// happy-path → Applied; stale OCC → NotApplied; unprivileged INSERT → 42501
    /// → NotApplied; delete (owner) → Applied.
    #[tokio::test]
    #[ignore = "requires a live, seeded Supabase tenant + user JWTs in env"]
    async fn live_write_path() {
        use std::sync::Arc;
        let url = std::env::var("SUPABASE_URL").expect("SUPABASE_URL");
        let anon = std::env::var("SUPABASE_ANON_KEY").expect("SUPABASE_ANON_KEY");
        let schema = std::env::var("SUPABASE_TEST_SCHEMA").unwrap_or_else(|_| "tenant_demo".into());
        let collection =
            std::env::var("SUPABASE_TEST_COLLECTION").expect("SUPABASE_TEST_COLLECTION");
        let owner = std::env::var("SUPABASE_OWNER_JWT").expect("SUPABASE_OWNER_JWT");
        let stranger = std::env::var("SUPABASE_STRANGER_JWT").expect("SUPABASE_STRANGER_JWT");

        let writer = PostgrestWriter::new(
            PostgrestConfig::new(url, anon, schema),
            Arc::new(EchoGuard::new()),
        );
        let id = uuid::Uuid::new_v4().to_string();
        let node = json!({ "id": id, "node_type": "text", "content": "t4 live", "version": 1 });

        // Atomic insert as owner → Applied.
        let o = writer
            .insert_node_with_member_of(&owner, &node, &collection, 1)
            .await
            .unwrap();
        assert!(
            matches!(o, WriteOutcome::Applied { .. }),
            "atomic insert: {o:?}"
        );

        // OCC happy: version 1 → 2.
        let patch = json!({ "content": "t4 live v2", "version": 2 });
        let o = writer.update_node(&owner, &id, &patch, 1, 2).await.unwrap();
        assert!(
            matches!(o, WriteOutcome::Applied { cloud_version: 2 }),
            "occ update: {o:?}"
        );

        // OCC stale: expected version 1 no longer matches (now 2) → NotApplied.
        let patch = json!({ "content": "stale", "version": 9 });
        let o = writer.update_node(&owner, &id, &patch, 1, 9).await.unwrap();
        assert!(matches!(o, WriteOutcome::NotApplied), "stale occ: {o:?}");

        // Unprivileged INSERT → 42501 → NotApplied (id required by the writer).
        let orphan = json!({ "id": uuid::Uuid::new_v4().to_string(), "node_type": "text", "content": "hack", "version": 1 });
        let o = writer.insert_node(&stranger, &orphan, 1).await.unwrap();
        assert!(
            matches!(o, WriteOutcome::NotApplied),
            "stranger insert: {o:?}"
        );

        // Delete as owner → Applied.
        let o = writer.delete_node(&owner, &id).await.unwrap();
        assert!(matches!(o, WriteOutcome::Applied { .. }), "delete: {o:?}");
    }
}
