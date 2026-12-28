//! PostgREST push-path writer for the Supabase backend.
//!
//! Replaces the SurrealDB-SDK [`super::cloud_writer`] for the Supabase migration
//! (ADR-036). All cloud writes go through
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
//! INSERTs use `Prefer: return=minimal` and trust the version we wrote, rather
//! than `return=representation` — this avoids the implicit read-back round-trip.
//! It is NOT an RLS workaround: under ADR-037 open-by-default a freshly-inserted
//! orphan (no restricted ancestor) is SELECT-able by every tenant user, so a
//! read-back would in fact succeed. The older rationale that an orphan is
//! "invisible to the SELECT policy" no longer holds and must not drive sync
//! decisions. New node + `member_of` are written atomically through the
//! `insert_node_with_member_of` RPC.

use std::collections::HashSet;
use std::sync::Arc;
use tokio::sync::Mutex;

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Utc};
use serde_json::Value;
use tracing::{debug, warn};

use crate::built_in_policy::{BuiltInGate, Verdict as BuiltInVerdict};
use crate::chat_policy::{ChatGate, Judgement, Subject};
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

/// Outcome of the atomic node + `member_of` INSERT
/// ([`PostgrestWriter::insert_node_with_member_of`]).
///
/// Deliberately **not** [`WriteOutcome`]: "a row with this id was already there"
/// is not a write, and reporting it as `Applied { cloud_version }` claims a
/// version the cloud never received. Callers acted on that claim — marking the
/// node synced at a local version the cloud row does not hold — so an edit made
/// while offline was hidden from every later sweep without ever being uploaded
/// or conflict-resolved. Keeping the three cases distinct forces each caller to
/// say what it does about a pre-existing row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InsertNodeOutcome {
    /// The INSERT landed; the cloud row now holds `cloud_version`.
    Inserted { cloud_version: i64 },
    /// A row with this id was already in cloud (`23505`). Its `member_of` edge has
    /// been ensured idempotently, but the `nodes` row itself carries whatever
    /// content, version and `modified_at` the cloud already held — this call did
    /// not write it, and recorded no echo entry for it. The caller must reconcile
    /// the local row against the cloud one (probe + LWW) rather than treat this as
    /// a push.
    ///
    AlreadyPresent,
    /// RLS rejected the INSERT (zero rows) — the node did not land.
    RlsRejected,
    /// `42501` that is not a row-level-security policy refusal ("permission denied
    /// for function/schema/table": a missed GRANT, a schema not exposed yet). A
    /// deployment fault, not a statement about this person's access.
    PermissionDenied,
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
    /// What the workspace accepts on the wire. Shared by every writer of
    /// a session; closed (the pre-subtype names only) until a probe opens it.
    pub typed_wire: crate::typed_wire::TypedWire,
}

// Manual Debug: never print key material, so the pattern isn't copied onto
// something secret later. (The per-call user `jwt` is never stored at all.)
impl std::fmt::Debug for PostgrestConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgrestConfig")
            .field("base_url", &self.base_url)
            .field("anon_key", &"<redacted>")
            .field("schema", &self.schema)
            .field("typed_wire_level", &self.typed_wire.level())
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
            typed_wire: Default::default(),
        }
    }

    /// Use `typed_wire` as this config's capability handle.
    pub fn with_typed_wire(mut self, typed_wire: crate::typed_wire::TypedWire) -> Self {
        self.typed_wire = typed_wire;
        self
    }
}

/// URL of a table resource: `{base}/rest/v1/{table}`.
pub fn table_url(base_url: &str, table: &str) -> String {
    format!("{}/rest/v1/{}", base_url.trim_end_matches('/'), table)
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
/// than implicit: a soft delete does not bump `version`, so an OCC keyed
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

/// The `hint` the tenant database attaches to every refusal of a caller's standing (a removed,
/// suspended or otherwise unauthorized caller) next to SQLSTATE `42501`. PostgREST returns it as
/// the `hint` field of the error body. A stable value, so rewording a message in a later
/// tenant migration cannot change how a refusal is read.
pub const ACCESS_REFUSED_HINT: &str = "access_refused";

/// The `hint` of the refusal of a private collection's owner rule: the owner field of a
/// private collection must be its creator's own bound person. A PostgreSQL error carries one
/// hint, so this refusal is told by its own value; it is a refusal of the caller's standing
/// exactly like [`ACCESS_REFUSED_HINT`] (see [`is_standing_refusal_hint`]).
pub const PRIVATE_COLLECTION_OWNER_HINT: &str = "private_collection_owner";

/// Is this hint the stable mark of a refusal of the caller's standing? True for the access
/// marker ([`ACCESS_REFUSED_HINT`]) and for the owner rule's own hint
/// ([`PRIVATE_COLLECTION_OWNER_HINT`]); every other hint (`last_member`,
/// `root_only_membership`, free text) is not, and the comparison is exact.
pub fn is_standing_refusal_hint(hint: &str) -> bool {
    hint == ACCESS_REFUSED_HINT || hint == PRIVATE_COLLECTION_OWNER_HINT
}

/// Does this PostgREST error body carry a hint that marks a refusal of the caller's standing
/// ([`is_standing_refusal_hint`])? A hint that is not a string does not.
pub fn has_standing_refusal_hint(body: &str) -> bool {
    serde_json::from_str::<Value>(body)
        .ok()
        .and_then(|v| {
            v.get("hint")
                .and_then(Value::as_str)
                .map(is_standing_refusal_hint)
        })
        .unwrap_or(false)
}

/// Is this `42501` body a refusal of THIS PERSON's access rather than a plain privilege
/// error ("permission denied for ...", a missed GRANT)? Two things say it: a hint that marks
/// a refusal of the caller's standing ([`is_standing_refusal_hint`]: the access marker, which
/// the refusals of `insert_node_with_member_of` carry to turn away a removed or suspended
/// member's insert, and the owner rule's own hint), and the row-level-security policy
/// refusal, which Postgres raises itself without a hint ("new row violates row-level security
/// policy ..."; that text is Postgres', stable across versions, and the only text still
/// read). The SQLSTATE test in [`is_rls_rejection`] stays the first gate.
pub fn is_policy_refusal(body: &str) -> bool {
    has_standing_refusal_hint(body) || body.to_ascii_lowercase().contains("row-level security")
}

/// Classify an INSERT response. Success (2xx) → `Applied` at the version we
/// wrote (no read-back); `42501` → `NotApplied`; a foreign-key violation
/// (`23503`) is a typed [`FkViolation`] error so callers can materialize the
/// missing referenced row and retry; anything else is an opaque error.
pub fn classify_insert(status: u16, body: &str, written_version: i64) -> Result<WriteOutcome> {
    if (200..300).contains(&status) {
        return Ok(WriteOutcome::Applied {
            cloud_version: written_version,
        });
    }
    if is_rls_rejection(status, body) {
        return Ok(WriteOutcome::NotApplied);
    }
    if is_fk_violation(status, body) {
        return Err(FkViolation {
            status,
            body: body.to_string(),
        }
        .into());
    }
    if is_check_violation(status, body) {
        return Err(CheckViolation {
            status,
            body: body.to_string(),
        }
        .into());
    }
    bail!("PostgREST INSERT failed: HTTP {status}: {body}")
}

/// SQLSTATE PostgreSQL raises when an INSERT violates a unique / primary-key
/// constraint.
pub const SQLSTATE_UNIQUE_VIOLATION: &str = "23505";

/// Namespace for deriving a deterministic `member_of` edge id (UUIDv5) so
/// re-ensuring membership is idempotent. Stable forever.
/// The deterministic cloud id of the `member_of(collection -> member)` edge, the same
/// one the tenant schema's `member_of_edge_id` computes, so a push, a delete and a
/// presence check all name one row.
pub fn member_of_edge_id(collection_id: &str, member_id: &str) -> String {
    uuid::Uuid::new_v5(
        &MEMBER_OF_ID_NAMESPACE,
        format!("{collection_id}:{member_id}:member_of").as_bytes(),
    )
    .to_string()
}

const MEMBER_OF_ID_NAMESPACE: uuid::Uuid =
    uuid::Uuid::from_u128(0x6d65_6d62_6572_5f6f_665f_6e73_5f76_3501);

/// A collection membership tier (ADR-037 §3), carried in a person `member_of`
/// edge's `properties.sync.permission` (and, during the compatibility window, also at
/// the top-level `properties.permission`). Exactly the values the tenant schema accepts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemberPermission {
    ReadOnly,
    Modify,
    Admin,
}

impl MemberPermission {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ReadOnly => "readOnly",
            Self::Modify => "modify",
            Self::Admin => "admin",
        }
    }

    /// The tier a local `member_of` edge's properties carry: `None` when there is
    /// no `permission` key at either path (a content membership). The Sync path
    /// (`properties.sync.permission`) is read first, then the top-level key, as the
    /// cloud's `edge_permission` does; a `sync` entry that is not an object counts as
    /// absent. A key that is present with any other value — JSON `null` included — is
    /// an error, not `None`: pushed without its tier the edge would land at the cloud
    /// default `modify`, so an unreadable tier must stop the push instead. An
    /// unreadable Sync-path tier is not skipped for a readable top-level one.
    pub fn from_edge_properties(properties: &Value) -> Result<Option<Self>> {
        let Some(raw) = properties
            .get("sync")
            .and_then(|sync| sync.get("permission"))
            .or_else(|| properties.get("permission"))
        else {
            return Ok(None);
        };
        match raw.as_str() {
            Some("readOnly") => Ok(Some(Self::ReadOnly)),
            Some("modify") => Ok(Some(Self::Modify)),
            Some("admin") => Ok(Some(Self::Admin)),
            _ => bail!("unknown member_of permission {raw}; expected admin|modify|readOnly"),
        }
    }
}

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

/// SQLSTATE PostgreSQL raises when a write violates a foreign-key constraint.
pub const SQLSTATE_FK_VIOLATION: &str = "23503";

/// Does the response indicate a foreign-key violation (`23503`)? PostgREST
/// surfaces it as HTTP 409 with the SQLSTATE in the JSON `code` — the same
/// status a unique violation uses; only the SQLSTATE tells them apart.
pub fn is_fk_violation(status: u16, body: &str) -> bool {
    if status != 409 {
        return false;
    }
    serde_json::from_str::<Value>(body)
        .ok()
        .and_then(|v| v.get("code").and_then(Value::as_str).map(str::to_string))
        .is_some_and(|c| c == SQLSTATE_FK_VIOLATION)
}

/// SQLSTATE PostgreSQL raises when a NOT NULL column gets a null.
pub const SQLSTATE_NOT_NULL_VIOLATION: &str = "23502";

/// Does the response indicate a NOT NULL violation (`23502`)? PostgREST answers 400.
pub fn is_not_null_violation(status: u16, body: &str) -> bool {
    if status != 400 && status != 409 {
        return false;
    }
    serde_json::from_str::<Value>(body)
        .ok()
        .and_then(|v| v.get("code").and_then(Value::as_str).map(str::to_string))
        .is_some_and(|c| c == SQLSTATE_NOT_NULL_VIOLATION)
}

/// The cloud workspace refused a node filed in no collection (`23502`): it has not applied
/// the migration that lets `insert_node_with_member_of` take a null collection. The
/// node is not lost and not marked pushed; the push is offered again once the cloud is
/// upgraded.
#[derive(Debug)]
pub struct CloudNeedsUnfiledInsert {
    pub body: String,
}

impl std::fmt::Display for CloudNeedsUnfiledInsert {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the cloud workspace is too old for this version of sync: it cannot take a note \
             filed in no collection (cloud migration 25, 'no default collection', is not \
             applied). Nothing was dropped; the note stays queued and is sent once the \
             workspace is upgraded. Cloud said: {}",
            self.body
        )
    }
}

impl std::error::Error for CloudNeedsUnfiledInsert {}

/// What a refused `mentions` edge write means for the mention sweep.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MentionRefusal {
    /// A final answer: nothing is sent for this edge and it is settled (an AI chat's
    /// edge, a built-in item's edge, or a cloud that does not take `mentions` yet).
    Settled,
    /// Not final and not a fault: an endpoint is not in the cloud yet, or the local
    /// store could not classify an endpoint yet. The edge stays unsettled and is
    /// offered on a later pass, without asking for a retry timer.
    Held,
}

/// Classify the error of a `mentions` edge write. `None` is a fault (offline, a 5xx)
/// that the retry timer should hear about.
pub fn mention_refusal(err: &anyhow::Error) -> Option<MentionRefusal> {
    if err.downcast_ref::<ChatWithheld>().is_some()
        || err.downcast_ref::<BuiltInWithheld>().is_some()
        || err.downcast_ref::<CheckViolation>().is_some()
    {
        Some(MentionRefusal::Settled)
    } else if err.downcast_ref::<FkViolation>().is_some()
        || err.downcast_ref::<ChatNotClassified>().is_some()
        || err.downcast_ref::<ChatAwaitingTypedWorkspace>().is_some()
        || err.downcast_ref::<BuiltInNotClassified>().is_some()
    {
        Some(MentionRefusal::Held)
    } else {
        None
    }
}

/// What a refused write of a typed edge means (see [`typed_edge_answer`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EdgeAnswer {
    /// Never sent, on purpose (an AI chat's or a built-in item's edge): nothing is owed and
    /// nothing is shown.
    Withheld,
    /// The workspace's final refusal: recorded and shown to the person, not retried.
    Refused(String),
    /// Not final and not a fault: an endpoint is not in the workspace yet, or the local
    /// store could not classify an endpoint yet. Stays owed; offered on a later pass.
    Held,
    /// The workspace is not at the level that takes the edge (or cannot be asked): stays
    /// owed until it is.
    NotUpgraded,
}

/// Classify the error of a typed edge write. `None` is a fault (offline, a 5xx) that the
/// retry timer should hear about.
pub fn typed_edge_answer(err: &anyhow::Error) -> Option<EdgeAnswer> {
    if err.downcast_ref::<ChatWithheld>().is_some()
        || err.downcast_ref::<BuiltInWithheld>().is_some()
    {
        Some(EdgeAnswer::Withheld)
    } else if err.downcast_ref::<CheckViolation>().is_some() {
        Some(EdgeAnswer::Refused(
            "the workspace does not accept this kind of relationship".to_string(),
        ))
    } else if err.downcast_ref::<WorkspaceNotUpgraded>().is_some() {
        Some(EdgeAnswer::NotUpgraded)
    } else if err.downcast_ref::<FkViolation>().is_some()
        || err.downcast_ref::<ChatNotClassified>().is_some()
        || err.downcast_ref::<ChatAwaitingTypedWorkspace>().is_some()
        || err.downcast_ref::<BuiltInNotClassified>().is_some()
    {
        Some(EdgeAnswer::Held)
    } else {
        None
    }
}

/// A foreign-key violation (`23503`) on a cloud write, carried as a typed error
/// so callers can recognize it (via `anyhow` downcast), materialize the missing
/// referenced row, and retry — e.g. a relationship edge racing ahead of its
/// endpoint node's insert.
/// A node under a parent was not inserted because its parent is not in the workspace
/// yet (`insert_node_with_parent` answered `23503` on the parent link). Nothing was
/// written: the node is never sent without its parent, so it waits until the parent
/// has landed (the sweep pushes it again once the parent is there).
#[derive(Debug, thiserror::Error)]
#[error("node {node} not inserted: its parent {parent} is not in the workspace yet")]
pub struct ParentNotInCloud {
    pub node: String,
    pub parent: String,
}

/// How long a workspace that answered that it has no `insert_node_with_parent` (its
/// migration is not applied yet) is taken at its word. Within it a node under a parent
/// is sent as before, a plain row and then its parent link; after it the function is
/// tried again, so the atomic insert starts within a minute of the owner applying it.
pub const CHILD_INSERT_RECHECK: std::time::Duration = std::time::Duration::from_secs(60);

/// Does this answer say the workspace has no such function (its migration is not
/// applied)? PostgREST answers an unknown function with `PGRST202`; Postgres itself
/// with `42883` (undefined_function). Only the JSON `code` is read, exactly: the
/// message and details of other answers carry ids, and an id may contain those digits.
pub fn is_function_absent(status: u16, body: &str) -> bool {
    if (200..300).contains(&status) {
        return false;
    }
    serde_json::from_str::<Value>(body)
        .ok()
        .and_then(|v| v.get("code").and_then(Value::as_str).map(str::to_string))
        .is_some_and(|c| c == "PGRST202" || c == "42883")
}

#[derive(Debug, thiserror::Error)]
#[error("PostgREST write violated a foreign key: HTTP {status}: {body}")]
pub struct FkViolation {
    pub status: u16,
    pub body: String,
}

/// SQLSTATE PostgreSQL raises when a write violates a CHECK constraint — or when
/// a trigger raises `check_violation` itself, as the tenant schema's commit-time
/// ai-chat classification trigger does for a chat committed without a
/// `member_of` edge into a live restricted collection.
pub const SQLSTATE_CHECK_VIOLATION: &str = "23514";

/// Does the response indicate a CHECK violation (`23514`)? PostgREST reports it
/// as a client error (HTTP 400) with the SQLSTATE in the JSON `code`. Matched on
/// the parsed `code` field only — never on the SQLSTATE appearing somewhere in
/// the message text — so an unrelated error that merely mentions the digits is
/// not mistaken for one.
pub fn is_check_violation(status: u16, body: &str) -> bool {
    if !(400..500).contains(&status) {
        return false;
    }
    serde_json::from_str::<Value>(body)
        .ok()
        .and_then(|v| v.get("code").and_then(Value::as_str).map(str::to_string))
        .is_some_and(|c| c == SQLSTATE_CHECK_VIOLATION)
}

/// A CHECK violation (`23514`) on a cloud INSERT, carried as a typed error so a
/// caller can recognize it by `anyhow` downcast instead of string-matching. The
/// message is identical to the untyped INSERT failure it replaces, so anything
/// that logs or inspects the text sees no change.
#[derive(Debug, thiserror::Error)]
#[error("PostgREST INSERT failed: HTTP {status}: {body}")]
pub struct CheckViolation {
    pub status: u16,
    pub body: String,
}

/// The hint the cloud's membership trigger carries when it refuses a NEW `member_of`
/// edge for a node that has a parent: only a root is filed into a collection
/// (ADR-059 section 2). The refusal is the database's final answer.
pub const ROOT_ONLY_MEMBERSHIP_HINT: &str = "root_only_membership";

/// Did the cloud refuse a membership edge because its member is not a root
/// (`23514`, hint `root_only_membership`)? Retrying cannot change that: callers settle
/// the edge instead of offering it again on every sweep.
pub fn is_root_only_membership_refusal(err: &anyhow::Error) -> bool {
    err.downcast_ref::<CheckViolation>()
        .is_some_and(|c| c.body.contains(ROOT_ONLY_MEMBERSHIP_HINT))
}

/// The relationship endpoint column names Postgres reports in a `23503` detail
/// (`Key (in_node)=(…)` / `Key (out_node)=(…)`) — and, as substrings, inside the
/// `relationships_{in,out}_node_fkey` constraint names too. The heal matches on
/// these to decide which endpoint a FK body implicates, so they are single-sourced
/// here rather than typed as literals at every match site (the endpoint detection
/// in the edge-heal path).
pub(crate) const COL_IN_NODE: &str = "in_node";
pub(crate) const COL_OUT_NODE: &str = "out_node";

/// Classify a relationship-edge INSERT. Like [`classify_insert`], but a unique /
/// PK violation (`23505`) is **idempotent success**: the edge has a deterministic
/// id, so a duplicate insert means the edge already exists — `Applied`,
/// not an error.
pub fn classify_edge_insert(status: u16, body: &str) -> Result<WriteOutcome> {
    if is_unique_violation(status, body) {
        return Ok(WriteOutcome::Applied { cloud_version: 1 });
    }
    classify_insert(status, body, 1)
}

/// Most edges one typed presence read names. Well below
/// [`crate::postgrest_filter::MAX_ROWS_FLOOR`], so a read's answer is never clamped.
const EDGES_PER_READ: usize = 50;
/// Most characters of `or` filter one presence read carries before it is percent-encoded. Fifty
/// edges between uuid ids fit (about 5,300 characters, about 6,100 encoded); the request line
/// stays well under 8 KiB, the smallest limit of a gateway in front of PostgREST, however long
/// the ids are.
const EDGE_FILTER_BUDGET: usize = 5600;

/// The edge terms ([`crate::postgrest_filter::edge_term`]) split into reads of at most
/// [`EDGES_PER_READ`] terms and [`EDGE_FILTER_BUDGET`] characters, in order. A term longer
/// than the budget on its own still gets a read of its own.
fn edge_read_batches(terms: &[String]) -> Vec<&[String]> {
    let mut batches = Vec::new();
    let mut start = 0;
    let mut chars = 0;
    for (i, term) in terms.iter().enumerate() {
        let len = term.len() + 1;
        if i > start && (i - start == EDGES_PER_READ || chars + len > EDGE_FILTER_BUDGET) {
            batches.push(&terms[start..i]);
            start = i;
            chars = 0;
        }
        chars += len;
    }
    if start < terms.len() {
        batches.push(&terms[start..]);
    }
    batches
}

/// What a relationship write does when the workspace already holds a row with the edge's id
/// (the INSERT answered `23505`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExistingEdge {
    /// Leave the row as it is: the edge is already there (`Applied`), and nothing is written.
    Keep,
    /// Write the edge's columns over the row, so a change to its properties lands.
    Overwrite,
}

/// The primary key of `relationships`: the key a `23505` on the edge's id names.
const RELATIONSHIPS_PKEY: &str = "relationships_pkey";

/// Did this `23505` come from the edge's id (its primary key)? Under row-level security
/// Postgres leaves the key values out, so PostgREST's body carries `details: null` and names
/// the constraint only in `message` (`duplicate key value violates unique constraint
/// "relationships_pkey"`). A message that names another constraint (`relationships_typed_unique`)
/// is not the id; one that names none is read as the id, the only unique key the old kinds of
/// edge have.
fn unique_violation_on_id(body: &str) -> bool {
    let message = serde_json::from_str::<Value>(body)
        .ok()
        .and_then(|v| v.get("message").and_then(Value::as_str).map(str::to_string))
        .unwrap_or_default();
    match message
        .split_once("unique constraint \"")
        .and_then(|(_, rest)| rest.split_once('"'))
    {
        Some((constraint, _)) => constraint == RELATIONSHIPS_PKEY,
        None => true,
    }
}

/// Is this answer to a write the database's final refusal, one a retry cannot change?
/// Any client error except a 401 (the token expired or was not accepted, so the
/// database never judged the request: a refreshed token can change the answer), a 408
/// (timeout) or a 429 (rate limit). The rest goes to [`classify_mutation`], which
/// turns a 401 without SQLSTATE `42501` (an expired token: PostgREST's `PGRST303`)
/// into an error, so the caller keeps the write owed.
fn is_final_client_error(status: u16) -> bool {
    (400..500).contains(&status) && !matches!(status, 401 | 408 | 429)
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
        // A CHECK refusal is typed (as on the insert path) so the sweep can tell a
        // permanent refusal from a transient fault by the parsed SQLSTATE; the text
        // is the plain mutation failure.
        if is_check_violation(status, body) {
            return Err(anyhow::Error::new(CheckViolation {
                status,
                body: body.to_string(),
            })
            .context(format!("PostgREST mutation failed: HTTP {status}: {body}")));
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
///
/// `Clone` is cheap — `reqwest::Client` and `Arc<EchoGuard>` are both Arc-backed, so
/// a clone shares the same connection pool and echo cache. This lets each task in a
/// concurrent push sweep own a handle (avoiding a borrow across `buffer_unordered`).
#[derive(Clone)]
pub struct PostgrestWriter {
    http: reqwest::Client,
    config: PostgrestConfig,
    echo: Arc<EchoGuard>,
    /// The AI-chat policy every request passes before it is sent (ADR-085 §3). A
    /// writer starts with a gate that judges by node type alone; the daemon attaches
    /// the database's own gate with [`Self::with_chat_gate`].
    chat_gate: ChatGate,
    /// Core's built-in items never leave the device (ADR-037). The live push and the
    /// batch passes filter them out first; this is the last check, so a path that
    /// reaches the writer directly cannot send one either. A writer starts with a gate
    /// that classifies nothing; the daemon attaches the database's own with
    /// [`Self::with_built_in_gate`].
    built_in_gate: BuiltInGate,
    /// The device's durable record of the cloud parent edges it has seen (applied from
    /// the cloud, or its own that came back). An edge missing from it exists on this
    /// device only: the evidence that the device itself moved the note, which the
    /// stale-edge backstop needs before it retires another device's parent edge. `None`
    /// (tests, tools) answers "unknown".
    known_edges: Option<Arc<Mutex<crate::state::SyncStateManager>>>,
    /// When the workspace last answered that it has no `insert_node_with_parent` (see
    /// [`CHILD_INSERT_RECHECK`]). Shared by the clones of this writer.
    child_insert_absent_at: Arc<std::sync::Mutex<Option<std::time::Instant>>>,
}

/// A request was not sent because it names an AI chat (or something under one) while
/// chat sync is off. Carries the id only, never content. Callers filter chats out
/// before they reach the writer; this error is the backstop that holds when one did not.
/// Final: a retry gives the same answer. A subject the local store could not classify is
/// [`ChatNotClassified`] instead, which is retried.
#[derive(Debug)]
pub struct ChatWithheld {
    pub id: String,
}

impl std::fmt::Display for ChatWithheld {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "request withheld: {} is an AI chat or under one that may not leave this device \
             (chat sync is off, the chat is not one this device created, or the request \
             would put it outside the private collection)",
            self.id
        )
    }
}

impl std::error::Error for ChatWithheld {}

/// A request for an admitted chat (chat sync is on) was not sent because the workspace has
/// not reported the type family yet in this session. Not final: the probe settles it, so a
/// caller that owes the request a retry (a queued delete) keeps it.
#[derive(Debug)]
pub struct ChatAwaitingTypedWorkspace {
    pub id: String,
}

impl std::fmt::Display for ChatAwaitingTypedWorkspace {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "request postponed: {} is an AI chat and the workspace has not reported that it \
             restricts private collections yet",
            self.id
        )
    }
}

impl std::error::Error for ChatAwaitingTypedWorkspace {}

/// A row or an edge was not sent because the workspace is not known to read the shape this
/// build writes: it answered a `typed_wire_level()` below the one required (or has no such
/// function), or it cannot be asked and the last answer is older than the time it is
/// trusted. Nothing is sent in another shape. Not final: the workspace may be upgraded, or
/// reachable again, so the caller keeps the write owed and retries it later.
#[derive(Debug)]
pub struct WorkspaceNotUpgraded {
    /// The level the workspace last answered; `None` when it could not be asked.
    pub level: Option<i64>,
    /// It could not be asked because the cloud refused the access token as expired.
    pub sign_in_expired: bool,
}

impl std::fmt::Display for WorkspaceNotUpgraded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.level {
            Some(_) => write!(
                f,
                "This workspace has not been upgraded for this version of Sync"
            ),
            // The wording carries the status and code so the expiry is recognised from the
            // rendered error wherever it is logged (see `auth::says_jwt_expired`).
            None if self.sign_in_expired => write!(
                f,
                "This device's sign-in has expired (HTTP 401, JWT expired), so this workspace's \
                 version could not be checked and nothing is written to it for now"
            ),
            None => write!(
                f,
                "This workspace's version could not be checked, so nothing is written to it for now"
            ),
        }
    }
}

impl std::error::Error for WorkspaceNotUpgraded {}

/// A row about to be sent is in a shape Sync no longer writes (a retired `sync-*` type or
/// bucket, or a `plugin:`-prefixed state key). It is refused rather than sent.
#[derive(Debug)]
pub struct RetiredRowShape {
    pub id: String,
    pub why: &'static str,
}

impl std::fmt::Display for RetiredRowShape {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "row {} is not sent: it holds {}", self.id, self.why)
    }
}

impl std::error::Error for RetiredRowShape {}

/// A request was not sent because the local store could not say whether it names an AI
/// chat (or something under one) while chat sync is off. Withheld like a chat, but not
/// final: the question can be answered later, so a caller that owes the request a retry
/// (a queued delete) keeps it.
#[derive(Debug)]
pub struct ChatNotClassified {
    pub id: String,
}

impl std::fmt::Display for ChatNotClassified {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "request withheld: could not tell whether {} is an AI chat or under one",
            self.id
        )
    }
}

impl std::error::Error for ChatNotClassified {}

/// A request was not sent because it names one of core's built-in items (or an edge to
/// one, or something filed under one). Final, like [`ChatWithheld`]. Carries the id only.
#[derive(Debug)]
pub struct BuiltInWithheld {
    pub id: String,
}

impl std::fmt::Display for BuiltInWithheld {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "request withheld: {} is a built-in item (or an edge to one) and stays on the device",
            self.id
        )
    }
}

impl std::error::Error for BuiltInWithheld {}

/// A request was not sent because the local store could not say whether it names a
/// built-in item. Withheld, but not final: a caller that owes the request a retry (a
/// queued delete) keeps it for the next drain.
#[derive(Debug)]
pub struct BuiltInNotClassified {
    pub id: String,
}

impl std::fmt::Display for BuiltInNotClassified {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "request withheld: could not tell whether {} is a built-in item",
            self.id
        )
    }
}

impl std::error::Error for BuiltInNotClassified {}

impl PostgrestWriter {
    pub fn new(config: PostgrestConfig, echo: Arc<EchoGuard>) -> Self {
        let http = crate::device_registry::workspace_client_builder()
            .timeout(REQUEST_TIMEOUT)
            .connect_timeout(CONNECT_TIMEOUT)
            .build()
            .expect("reqwest client builds with rustls (compile-time backend)");
        Self {
            http,
            config,
            echo,
            chat_gate: ChatGate::by_type_only(),
            built_in_gate: BuiltInGate::default(),
            known_edges: None,
            child_insert_absent_at: Arc::new(std::sync::Mutex::new(None)),
        }
    }

    /// Attach the device's record of the cloud parent edges it knows (see
    /// [`Self::known_edges`]). The daemon's sweep writer is built with one.
    pub fn with_known_edges(mut self, state: Arc<Mutex<crate::state::SyncStateManager>>) -> Self {
        self.known_edges = Some(state);
        self
    }

    /// The device's record of the cloud parent edges it knows, for the callers that
    /// decide whether a local parent edge is a move made here (see
    /// `crate::push::supabase::local_parent_edge_is_local_only`). `None`: none kept.
    pub fn known_edges(&self) -> Option<&Arc<Mutex<crate::state::SyncStateManager>>> {
        self.known_edges.as_ref()
    }

    /// What the workspace this writer talks to accepts on the wire.
    pub fn typed_wire(&self) -> &crate::typed_wire::TypedWire {
        &self.config.typed_wire
    }

    /// Attach the database's chat gate (its setting and local store). Every
    /// production writer is built with one.
    pub fn with_chat_gate(mut self, gate: ChatGate) -> Self {
        self.chat_gate = gate;
        self
    }

    /// Attach the database's built-in item gate (its local store). Every production
    /// writer is built with one.
    pub fn with_built_in_gate(mut self, gate: BuiltInGate) -> Self {
        self.built_in_gate = gate;
        self
    }

    /// The built-in gate this writer consults, for the callers that filter before they write.
    pub fn built_in_gate(&self) -> &BuiltInGate {
        &self.built_in_gate
    }

    /// The gate this writer consults, for the callers that filter before they write.
    pub fn chat_gate(&self) -> &ChatGate {
        &self.chat_gate
    }

    /// Refuse a request that names a chat. `what` is the id reported in the error.
    /// Returns whether the subject is an admitted chat (or under one), which belongs in
    /// the member's private collection.
    async fn permit(&self, subject: Subject<'_>, what: &str) -> Result<bool> {
        match self.chat_gate.judge_detail(subject).await {
            // An admitted chat is filed into the member's private collection, which the
            // workspace restricts only once it has reported the typed level (the owner
            // field is read from then on). The recorded collection id outlives the
            // session while the probe starts again at level 0, so an admitted chat waits
            // for the probe here instead of relying on the collection having been made
            // at a typed level in an earlier session.
            (Judgement::Permitted, true) if !self.config.typed_wire.is_upgraded() => {
                Err(anyhow::Error::new(ChatAwaitingTypedWorkspace {
                    id: what.to_string(),
                }))
            }
            (Judgement::Permitted, in_private) => match match subject {
                Subject::Node { id, .. } | Subject::Id(id) => {
                    self.built_in_gate.judge_node(id).await
                }
                Subject::Edge { from, to } => self.built_in_gate.judge_edge(from, to).await,
            } {
                BuiltInVerdict::Clear => Ok(in_private),
                BuiltInVerdict::BuiltIn => Err(anyhow::Error::new(BuiltInWithheld {
                    id: what.to_string(),
                })),
                BuiltInVerdict::Unknown => Err(anyhow::Error::new(BuiltInNotClassified {
                    id: what.to_string(),
                })),
            },
            (Judgement::Chat, _) => Err(anyhow::Error::new(ChatWithheld {
                id: what.to_string(),
            })),
            (Judgement::CouldNotClassify, _) => Err(anyhow::Error::new(ChatNotClassified {
                id: what.to_string(),
            })),
        }
    }

    /// Gate for a request carrying a node row (its `id` and `node_type`). Returns the
    /// collection the row must be filed into when it is an admitted chat.
    async fn permit_node_row(&self, row: &Value) -> Result<Option<String>> {
        let id = row.get("id").and_then(Value::as_str).unwrap_or_default();
        let node_type = row.get("node_type").and_then(Value::as_str);
        if self.permit(Subject::Node { id, node_type }, id).await? {
            // The gate admits a chat only while the private collection is known; a
            // collection that vanished in between withholds the chat.
            return match self.chat_gate.private_collection() {
                Some(c) => Ok(Some(c)),
                None => Err(anyhow::Error::new(ChatWithheld { id: id.to_string() })),
            };
        }
        Ok(None)
    }

    /// Is the note `id` in the local store? `None` when the writer has no store to ask or
    /// the store could not answer. The pending-delete drain uses it to leave an owed
    /// delete unsent for a note that exists again under the same id.
    pub(crate) async fn exists_locally(&self, id: &str) -> Option<bool> {
        self.built_in_gate.exists_locally(id).await
    }

    /// Gate for a request that names one id.
    async fn permit_id(&self, id: &str) -> Result<()> {
        self.permit(Subject::Id(id), id).await.map(|_| ())
    }

    /// Gate for a request that names an edge by its endpoints.
    async fn permit_edge(&self, from: &str, to: &str) -> Result<()> {
        self.permit(Subject::Edge { from, to }, from)
            .await
            .map(|_| ())
    }

    fn auth(&self, req: reqwest::RequestBuilder, jwt: &str) -> reqwest::RequestBuilder {
        req.header("apikey", &self.config.anon_key)
            .header("Authorization", format!("Bearer {jwt}"))
    }

    /// Refuse to send a row or an edge unless the workspace is known to read the one shape
    /// this build writes (`typed_wire_level() >= REQUIRED_LEVEL`). A fresh answer decides; when
    /// there is none (or it is older than [`crate::typed_wire::ANSWER_TTL`]) the workspace is
    /// asked again first. A level below the requirement, an absent function and a workspace that
    /// cannot be asked all refuse with [`WorkspaceNotUpgraded`]: nothing is sent in another
    /// shape, and the caller retries later like any other failed write.
    async fn require_upgraded(&self, jwt: &str) -> Result<()> {
        self.require_level(jwt, crate::typed_wire::REQUIRED_LEVEL)
            .await
    }

    /// [`Self::require_upgraded`] against `required` (the kinds of edge that need
    /// [`crate::typed_wire::EDGE_LEVEL`]).
    async fn require_level(&self, jwt: &str, required: i64) -> Result<()> {
        use crate::typed_wire::Standing;
        let wire = &self.config.typed_wire;
        let decide = |standing: Standing| match standing {
            Standing::Upgraded => Some(Ok(())),
            Standing::Behind(level) => Some(Err(anyhow::Error::new(WorkspaceNotUpgraded {
                level: Some(level),
                sign_in_expired: false,
            }))),
            Standing::Unknown => None,
        };
        if let Some(decided) = decide(wire.standing_at(required)) {
            return decided;
        }
        // Writers that find the answer stale together take turns: the one in front asks, the
        // others find its answer.
        let _turn = wire.probe_turn().await;
        if let Some(decided) = decide(wire.standing_at(required)) {
            return decided;
        }
        if !wire.claim_reprobe() {
            return Err(anyhow::Error::new(WorkspaceNotUpgraded {
                level: None,
                sign_in_expired: wire.sign_in_expired(),
            }));
        }
        let probe = crate::typed_wire::probe(
            &self.config.base_url,
            &self.config.anon_key,
            &self.config.schema,
            jwt,
        )
        .await;
        wire.record(&probe, &self.config.schema);
        decide(wire.standing_at(required)).unwrap_or_else(|| {
            Err(anyhow::Error::new(WorkspaceNotUpgraded {
                level: None,
                sign_in_expired: wire.sign_in_expired(),
            }))
        })
    }

    /// `row` with the definitions its custom values depend on (see [`crate::declarations`])
    /// under `properties._declares`; the row itself when there are none or this writer has no
    /// local store. A schema that cannot be read fails the write, which is retried later: the
    /// row is never sent without a definition it needs.
    async fn declared<'a>(&self, row: &'a Value) -> Result<std::borrow::Cow<'a, Value>> {
        let Some(ns) = self.built_in_gate.store() else {
            return Ok(std::borrow::Cow::Borrowed(row));
        };
        let (Some(node_type), Some(props)) = (
            row.get("node_type").and_then(Value::as_str),
            row.get("properties"),
        ) else {
            return Ok(std::borrow::Cow::Borrowed(row));
        };
        let declarations = crate::declarations::collect(&ns, node_type, props)
            .await
            .map_err(|e| anyhow::anyhow!("could not read the type of a row to send: {e}"))?;
        Ok(match declarations {
            Some(d) => {
                let mut owned = row.clone();
                crate::declarations::attach(&mut owned, &d);
                std::borrow::Cow::Owned(owned)
            }
            None => std::borrow::Cow::Borrowed(row),
        })
    }

    /// Refuse a row in a shape this build no longer sends (a retired subtype name or bucket,
    /// a prefixed state key): the writer is the last place a legacy row could leave the device.
    fn refuse_retired_row(row: &Value) -> Result<()> {
        let node_type = row.get("node_type").and_then(Value::as_str);
        let props = row.get("properties").unwrap_or(&Value::Null);
        if let Some(why) = crate::node_kinds::retired_shape(node_type.unwrap_or_default(), props) {
            return Err(anyhow::Error::new(RetiredRowShape {
                id: row
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string(),
                why,
            }));
        }
        // Which fields of a user-defined type stay on the device is known only once its chain
        // is resolved: until then the row is not sent (the push is retried).
        match node_type {
            Some(node_type) => crate::local_only::require_chain_known(node_type)?,
            // Properties of a node of no named type cannot be scrubbed: never sent.
            None if row.get("properties").is_some_and(Value::is_object) => {
                return Err(anyhow::Error::new(crate::local_only::ChainUnresolved {
                    node_type: String::new(),
                }))
            }
            None => {}
        }
        Ok(())
    }

    /// INSERT a node row. Uses `Prefer: return=minimal` (no read-after-insert).
    /// `42501` → `NotApplied`. On success records the echo `cloud_written` entry.
    ///
    /// Requires a client-supplied `id`: with `return=minimal` we never see a
    /// server-generated id, and echo prevention (ADR-027) must key on it — a
    /// write whose own change can't be echo-filtered would loop back through the
    /// pull stream as a foreign change, so we refuse it rather than risk that.
    pub async fn insert_node(&self, jwt: &str, node: &Value, version: i64) -> Result<WriteOutcome> {
        Self::refuse_retired_row(node)?;
        let id = require_id(node)?;
        self.permit_node_row(node).await?;
        self.require_upgraded(jwt).await?;
        let node = &*self.declared(node).await?;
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
        Self::refuse_retired_row(patch)?;
        let local_type = patch.get("node_type").and_then(Value::as_str);
        // Only a collection carries Sync state (its owner); a person's patch is sent as it is.
        let carries_bucket = local_type.is_some_and(crate::node_kinds::is_collection)
            && patch.get("properties").is_some_and(Value::is_object);
        self.permit(
            Subject::Node {
                id,
                node_type: patch.get("node_type").and_then(Value::as_str),
            },
            id,
        )
        .await?;
        self.require_upgraded(jwt).await?;
        let mut body_obj = self.declared(patch).await?.into_owned();
        if carries_bucket {
            self.keep_cloud_state_keys(
                jwt,
                id,
                expected_version,
                &mut body_obj,
                crate::node_kinds::COLLECTION,
            )
            .await?;
        }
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

    /// A PATCH replaces `properties` wholesale, and a collection or person held here may be
    /// missing Sync's state field that the cloud row has. Sync's state is a declared `system`
    /// custom field of the type's own `bucket`, next to the core fields, so only the cloud
    /// row's value of that field (`auth_status`, `owner_person_id`) is put back (a core field
    /// this device removed stays removed). Our value wins, except that a usable owner of the
    /// cloud's is never replaced by an absent, null or unusable one of ours: the cloud refuses
    /// to clear or change the owner of a private collection. The patch only applies at
    /// `expected_version` (the OCC filter), so a row that has moved on is not merged and the
    /// write misses as usual. A cloud that cannot be read fails the write: it is tried again
    /// later.
    async fn keep_cloud_state_keys(
        &self,
        jwt: &str,
        id: &str,
        expected_version: i64,
        patch: &mut Value,
        bucket: &str,
    ) -> Result<()> {
        let Some(cloud) = self
            .probe_node_selecting(jwt, id, "content,properties,node_type,lifecycle_status,")
            .await?
        else {
            return Ok(());
        };
        if cloud.version != expected_version || cloud.is_deleted {
            return Ok(());
        }
        let Some(Value::Object(theirs)) = cloud
            .body
            .as_ref()
            .and_then(|b| b.properties.get(bucket).cloned())
        else {
            return Ok(());
        };
        let Some(props) = patch.get_mut("properties").and_then(Value::as_object_mut) else {
            return Ok(());
        };
        let their_state: Vec<(String, Value)> = theirs
            .into_iter()
            .filter(|(k, _)| crate::node_kinds::is_sync_state_key(bucket, k))
            .collect();
        if their_state.is_empty() {
            return Ok(());
        }
        let ours = props
            .entry(bucket.to_string())
            .or_insert_with(|| Value::Object(serde_json::Map::new()));
        if !ours.is_object() {
            *ours = Value::Object(serde_json::Map::new());
        }
        let Some(ours) = ours.as_object_mut() else {
            return Ok(());
        };
        let owner_usable = |v: Option<&Value>| v.is_some_and(crate::node_kinds::is_owner_person_id);
        for (key, value) in their_state {
            let keep_theirs = if key == crate::node_kinds::OWNER_PERSON_ID {
                !owner_usable(ours.get(&key)) && owner_usable(Some(&value))
            } else {
                !ours.contains_key(&key)
            };
            if keep_theirs {
                ours.insert(key, value);
            }
        }
        Ok(())
    }

    /// DELETE a node by id. Zero affected rows → `NotApplied`. Intentionally has
    /// no OCC/version guard — delete-wins is the ADR-026 LWW tie-break, so a
    /// delete deliberately beats a racing concurrent update.
    ///
    /// On success the echo guard's **delete** namespace is stamped, not its
    /// version namespace: the tombstone does not bump `version`, so recording it
    /// as a cloud write would be indistinguishable from the content write already
    /// recorded at that version (see `EchoGuard::record_cloud_delete`).
    pub async fn delete_node(&self, jwt: &str, id: &str) -> Result<WriteOutcome> {
        self.permit_id(id).await?;
        Ok(self.soft_delete_node(jwt, id).await?.0)
    }

    /// [`Self::delete_node`] that also hands back the tombstoned row as the database
    /// returned it (`None` when nothing matched). The row is the cloud's text at the
    /// moment of the delete, which the caller can compare with what this device last
    /// synced: a delete does not bump the row's version, so the row still holds an edit
    /// another device pushed that this device never saw.
    pub async fn delete_node_returning(
        &self,
        jwt: &str,
        id: &str,
    ) -> Result<(WriteOutcome, Option<Value>)> {
        self.permit_id(id).await?;
        self.soft_delete_node(jwt, id).await
    }

    /// The tombstone PATCH itself; the callers have already consulted the gates.
    async fn soft_delete_node(&self, jwt: &str, id: &str) -> Result<(WriteOutcome, Option<Value>)> {
        // Delete-wins via SOFT delete (ADR-042): set the tombstone instead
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
        let outcome = classify_mutation(status, &body, 0)?;
        let mut row = None;
        if matches!(outcome, WriteOutcome::Applied { .. }) {
            row = serde_json::from_str::<Vec<Value>>(&body)
                .ok()
                .and_then(|rows| rows.into_iter().next());
            let version = row
                .as_ref()
                .and_then(|r| r.get("version"))
                // A missing or non-integer version records None, which skips nothing (deliberate).
                .and_then(Value::as_u64);
            self.echo.record_cloud_delete(id, version);
        }
        Ok((outcome, row))
    }

    /// Atomically INSERT a new node, with its `member_of` edge when it is filed into a
    /// collection, via the `insert_node_with_member_of` RPC (a single transaction: no
    /// orphan window). The RPC lives in the tenant schema (T1).
    ///
    /// An empty `collection_id` (or the retired [`super::LEGACY_DEFAULT_COLLECTION_ID`])
    /// is an UNFILED root: the RPC is sent `p_collection_id: null` (the key must be
    /// present) and inserts a plain `nodes` row with no edge, open to every active
    /// member by the no-restricted-ancestor rule. A named collection is filed into as
    /// before. A missing collection row is never seeded: a placeholder would be an open
    /// collection the user never made.
    ///
    /// A cloud that has not applied the migration that accepts a null collection fails
    /// the call with `23502`; that is returned as [`CloudNeedsUnfiledInsert`] and
    /// nothing is dropped (the node stays unpushed and is offered again).
    ///
    /// A `23505` is **not** a write: see [`InsertNodeOutcome::AlreadyPresent`].
    pub async fn insert_node_with_member_of(
        &self,
        jwt: &str,
        node: &Value,
        collection_id: &str,
        version: i64,
    ) -> Result<InsertNodeOutcome> {
        Self::refuse_retired_row(node)?;
        let id = require_id(node)?;
        // An admitted AI chat (or something under one) is filed into its creator's
        // private collection whatever collection the caller named (ADR-085 §2): no other
        // collection may hold its first copy.
        let private = self.permit_node_row(node).await?;
        self.require_upgraded(jwt).await?;
        let collection: Option<&str> = match private.as_deref() {
            Some(private) => Some(private),
            None => super::named_collection(Some(collection_id)),
        };
        let node = &*self.declared(node).await?;
        let args = serde_json::json!({ "p_node": node, "p_collection_id": collection });
        let (status, body) = self.call_insert_node_with_member_of(jwt, &args).await?;
        // Only the edge column of the old RPC means "cloud too old"; a NOT NULL on a node column
        // is a different fault and stays an ordinary error.
        if collection.is_none()
            && is_not_null_violation(status, &body)
            && body.contains("relationships")
        {
            return Err(CloudNeedsUnfiledInsert { body: body.clone() }.into());
        }
        // The node already exists in cloud (a re-push, or a leftover row from an
        // earlier run — e.g. today's date page). The atomic RPC is all-or-nothing,
        // so its member_of edge may be MISSING for such a row, which makes every
        // has_child edge onto it RLS-reject and its children never nest. Ensure the
        // membership edge idempotently and report that the row is PRESENT but
        // UNWRITTEN — the caller reconciles the two sides.
        if is_unique_violation(status, &body) {
            // An unfiled node has no edge to ensure. A node filed into a named
            // collection gets its edge ensured; a missing collection row is never
            // seeded (a placeholder would be a collection nobody made).
            if let Some(collection) = collection {
                match self.ensure_member_of(jwt, id, collection, None).await {
                    Ok(_) => {}
                    // The row is in the cloud under a parent by now: the database files only
                    // a root, and that answer is final. The row is present and unwritten.
                    Err(e) if is_root_only_membership_refusal(&e) => {
                        debug!(
                            node = id,
                            "re-push: the node is nested in the cloud, so it takes no membership edge"
                        );
                    }
                    Err(e) => return Err(e),
                }
            }
            // No echo entry: the `nodes` row was NOT written, so there is no
            // Realtime round-trip of ours to suppress. Recording `version` here
            // would claim a cloud write that never happened, which both swallows a
            // genuine remote event at that version and makes the push conflict
            // path's `is_own_cloud_write` mistake a foreign edit for our own.
            return Ok(InsertNodeOutcome::AlreadyPresent);
        }
        match classify_insert(status, &body, version)? {
            WriteOutcome::Applied { cloud_version } => {
                self.echo
                    .record_cloud_write(id, cloud_version_for_echo(version, id));
                self.carry_lifecycle_past_the_rpc(jwt, node, version)
                    .await?;
                Ok(InsertNodeOutcome::Inserted { cloud_version })
            }
            WriteOutcome::NotApplied if is_policy_refusal(&body) => {
                Ok(InsertNodeOutcome::RlsRejected)
            }
            WriteOutcome::NotApplied => Ok(InsertNodeOutcome::PermissionDenied),
        }
    }

    /// The atomic insert RPC writes the row's type, content, properties and version
    /// only: an archived root would land `active` in the cloud and come back to every
    /// other device as live. The state is set with a follow-up update at the same
    /// version. An error here is returned so the caller does not record the node as
    /// settled; the next sweep finds the row present and reconciles the state like any
    /// other difference.
    async fn carry_lifecycle_past_the_rpc(
        &self,
        jwt: &str,
        node: &Value,
        version: i64,
    ) -> Result<()> {
        let Some(lifecycle) = node
            .get("lifecycle_status")
            .and_then(Value::as_str)
            .filter(|l| *l != "active")
        else {
            return Ok(());
        };
        let id = require_id(node)?;
        let patch = serde_json::json!({ "lifecycle_status": lifecycle });
        match self.update_node(jwt, id, &patch, version, version).await? {
            WriteOutcome::Applied { .. } => Ok(()),
            WriteOutcome::NotApplied => {
                bail!("could not set lifecycle_status={lifecycle} on the node just inserted: {id}")
            }
        }
    }

    /// First insert of a node, filed according to where it sits locally.
    ///
    /// Only a **root** is filed into a collection (ADR-059 section 2): it goes
    /// through [`Self::insert_node_with_member_of`]. A node under a `has_child`
    /// parent takes no `member_of` edge (its access follows the root above it, and a
    /// membership edge on it is one local core refuses on every pull): it goes in
    /// together with its `has_child` edge through [`Self::insert_child_node`], so the
    /// row is never in the workspace without its parent. Sent as a plain row and given
    /// its parent by a second write, it was readable in between by every member, a
    /// member the parent's restricted collection excludes included. `parent_order` is
    /// the sibling order stored on this device for the link (`None` when unknown).
    /// An AI-chat family node keeps the atomic membership path whatever its place,
    /// because the cloud's commit-time classification needs its private-collection
    /// edge (ADR-085). A node first pushed as a root and nested later keeps the
    /// membership it was filed with: reconciling membership on a move is a separate
    /// change.
    ///
    /// A person node (a contact) is always a plain row with no membership edge,
    /// whatever its place: the atomic insert refuses every person node.
    ///
    /// An unknown parent ([`LocalParent::Unknown`]: the local lookup failed) is an
    /// error, not a guess in either direction; the caller retries.
    ///
    /// A `23505` on the plain path is [`InsertNodeOutcome::AlreadyPresent`] and adds
    /// no membership edge.
    pub async fn insert_new_node(
        &self,
        jwt: &str,
        node: &Value,
        collection_id: &str,
        version: i64,
        parent: &super::supabase::LocalParent,
        parent_order: Option<f64>,
    ) -> Result<InsertNodeOutcome> {
        use super::supabase::LocalParent;
        let id = require_id(node)?;
        // A contact (a person node nobody bound) is a plain row wherever it sits: the
        // membership RPC refuses every person node, and a member cannot file one into
        // a collection anyway (a person edge makes it a member, ADR-037). The cloud
        // stamps the creator and protects the row; the sign-in bind and add_person are
        // the only ways to a registered person. An unreadable parent is still an error,
        // so the caller retries rather than sending a half-known node.
        let is_person = node
            .get("node_type")
            .and_then(Value::as_str)
            .is_some_and(crate::node_kinds::is_person);
        match parent {
            LocalParent::Unknown => anyhow::bail!(
                "cannot tell whether node {id} is a root (local parent lookup failed); not guessing"
            ),
            _ if is_person => {
                // The last check applies to a contact as to any other node. An admitted
                // chat is to be filed into the private collection, which the membership
                // RPC refuses for a person: it is never sent unfiled, so it stays here.
                if self.permit_node_row(node).await?.is_some() {
                    return Err(anyhow::Error::new(ChatWithheld { id: id.to_string() }));
                }
                self.insert_plain_node(jwt, node, version).await
            }
            LocalParent::Root => {
                self.insert_node_with_member_of(jwt, node, collection_id, version)
                    .await
            }
            LocalParent::Under(parent_id) => {
                if self.permit_node_row(node).await?.is_some() {
                    return self
                        .insert_node_with_member_of(jwt, node, collection_id, version)
                        .await;
                }
                self.insert_child_node(jwt, node, parent_id, parent_order, version)
                    .await
            }
        }
    }

    /// Insert a node under `parent_id` together with its `has_child` edge, in one
    /// transaction (`insert_node_with_parent`). The edge is the one the separate edge
    /// push writes: the deterministic id, the sibling `order` and this device's name, so
    /// that push finds it in place.
    ///
    /// - A parent link that is never sent (a built-in item's, the private collection's)
    ///   leaves the row to go alone, as it always did: there is no link to carry.
    /// - A workspace without the function (its migration not applied yet) gets the two
    ///   writes it got before, a plain row now and the link through the edge push, and is
    ///   asked again after [`CHILD_INSERT_RECHECK`]. Holding every note under a parent
    ///   until the owner applies the migration would stop most notes from syncing; the
    ///   two writes keep the window that existed before, no wider.
    /// - A parent not in the workspace yet is [`ParentNotInCloud`]: nothing is written,
    ///   and the node is never sent without its parent.
    /// - `23505` is [`InsertNodeOutcome::AlreadyPresent`] (nothing written); a refusal
    ///   of the caller's access is [`InsertNodeOutcome::RlsRejected`], for the row and
    ///   the link alike (neither lands).
    async fn insert_child_node(
        &self,
        jwt: &str,
        node: &Value,
        parent_id: &str,
        parent_order: Option<f64>,
        version: i64,
    ) -> Result<InsertNodeOutcome> {
        let id = require_id(node)?;
        if !self.parent_link_is_sent(parent_id, id).await? || self.child_insert_absent() {
            return self.insert_plain_node(jwt, node, version).await;
        }
        self.require_upgraded(jwt).await?;
        Self::refuse_retired_row(node)?;
        let row = &*self.declared(node).await?;
        let mut properties = serde_json::Map::new();
        if let Some(order) = parent_order {
            properties.insert("order".to_string(), serde_json::json!(order));
        }
        if let Some(origin) = own_edge_origin(self.known_edges.as_ref()).await {
            properties.insert(EDGE_ORIGIN_KEY.to_string(), Value::String(origin));
        }
        let args = serde_json::json!({
            "p_node": row,
            "p_parent_id": parent_id,
            "p_edge_id": super::supabase::edge_id(parent_id, id, "has_child"),
            "p_edge_properties": properties,
        });
        let resp = self
            .auth(
                self.http
                    .post(rpc_url(&self.config.base_url, "insert_node_with_parent")),
                jwt,
            )
            .header("Content-Profile", &self.config.schema)
            .header("Prefer", "return=minimal")
            .json(&args)
            .send()
            .await
            .context("rpc insert_node_with_parent")?;
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        if is_unique_violation(status, &body) {
            return Ok(InsertNodeOutcome::AlreadyPresent);
        }
        if is_function_absent(status, &body) {
            if let Ok(mut at) = self.child_insert_absent_at.lock() {
                *at = Some(std::time::Instant::now());
            }
            debug!(
                node = id,
                "the workspace has no insert_node_with_parent yet: a plain row now, its parent link afterwards"
            );
            return self.insert_plain_node(jwt, node, version).await;
        }
        match classify_insert(status, &body, version) {
            Ok(WriteOutcome::Applied { cloud_version }) => {
                self.echo
                    .record_cloud_write(id, cloud_version_for_echo(version, id));
                Ok(InsertNodeOutcome::Inserted { cloud_version })
            }
            Ok(WriteOutcome::NotApplied) if is_policy_refusal(&body) => {
                Ok(InsertNodeOutcome::RlsRejected)
            }
            Ok(WriteOutcome::NotApplied) => Ok(InsertNodeOutcome::PermissionDenied),
            Err(e) if e.downcast_ref::<FkViolation>().is_some() => {
                Err(anyhow::Error::new(ParentNotInCloud {
                    node: id.to_string(),
                    parent: parent_id.to_string(),
                }))
            }
            Err(e) => Err(e),
        }
    }

    /// Is the workspace known, from an answer younger than [`CHILD_INSERT_RECHECK`], to
    /// have no `insert_node_with_parent`?
    fn child_insert_absent(&self) -> bool {
        self.child_insert_absent_at
            .lock()
            .map(|at| at.is_some_and(|t| t.elapsed() < CHILD_INSERT_RECHECK))
            .unwrap_or(false)
    }

    /// Would the edge push send the `has_child` link `parent_id -> child_id`? The same
    /// gate [`Self::insert_relationship`] applies: `false` for a link that never leaves
    /// the device (a built-in item's or an AI chat's, or one onto the private
    /// collection); an endpoint the local store cannot classify yet is an error, retried.
    async fn parent_link_is_sent(&self, parent_id: &str, child_id: &str) -> Result<bool> {
        if let Err(e) = self.permit_edge(parent_id, child_id).await {
            return match typed_edge_answer(&e) {
                Some(EdgeAnswer::Withheld) => Ok(false),
                _ => Err(e),
            };
        }
        Ok(self
            .chat_gate
            .private_collection()
            .is_none_or(|c| crate::chat_policy::bare(parent_id) != c))
    }

    /// One plain `POST nodes` row insert, classified like the atomic insert: a `23505`
    /// is [`InsertNodeOutcome::AlreadyPresent`] (written nothing, no edge added).
    async fn insert_plain_node(
        &self,
        jwt: &str,
        node: &Value,
        version: i64,
    ) -> Result<InsertNodeOutcome> {
        self.require_upgraded(jwt).await?;
        Self::refuse_retired_row(node)?;
        let id = require_id(node)?;
        let node = &*self.declared(node).await?;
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
            .context("INSERT nodes request (plain row)")?;
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        if is_unique_violation(status, &body) {
            return Ok(InsertNodeOutcome::AlreadyPresent);
        }
        match classify_insert(status, &body, version)? {
            WriteOutcome::Applied { cloud_version } => {
                self.echo
                    .record_cloud_write(id, cloud_version_for_echo(version, id));
                Ok(InsertNodeOutcome::Inserted { cloud_version })
            }
            WriteOutcome::NotApplied if is_policy_refusal(&body) => {
                Ok(InsertNodeOutcome::RlsRejected)
            }
            WriteOutcome::NotApplied => Ok(InsertNodeOutcome::PermissionDenied),
        }
    }

    /// One `insert_node_with_member_of` RPC round-trip → `(status, body)`.
    /// Classification stays with the caller so it can thread a seed-and-retry
    /// between attempts.
    async fn call_insert_node_with_member_of(
        &self,
        jwt: &str,
        args: &Value,
    ) -> Result<(u16, String)> {
        let resp = self
            .auth(
                self.http
                    .post(rpc_url(&self.config.base_url, "insert_node_with_member_of")),
                jwt,
            )
            .header("Content-Profile", &self.config.schema)
            .header("Prefer", "return=minimal")
            .json(args)
            .send()
            .await
            .context("rpc insert_node_with_member_of")?;
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        Ok((status, body))
    }

    /// Idempotently ensure a `member_of(collection → node)` edge exists. Uses a
    /// deterministic edge id, so a re-run lands on the same row and, being create-only,
    /// leaves it alone (its 23505 is success to the edge classifier). Needed when a node already exists in
    /// cloud without its membership edge — otherwise its children's has_child
    /// edges RLS-reject.
    ///
    /// Both forms are written create-only ([`ExistingEdge::Keep`]: a plain INSERT, whose
    /// `23505` is "already there"): an edge the cloud already holds is left alone. A content membership has no properties to merge,
    /// and re-writing the row would fire the cloud's `touch_node_on_relationship_change`
    /// (a new `modified_at` and `sync_seq` on the member node, an event to every peer).
    ///
    /// `permission` is the tier a PERSON membership carries (`None` for content).
    /// It is sent at both `properties.sync.permission` and `properties.permission`
    /// (the cloud reads the first and falls back to the second), because a row without it reads as
    /// the cloud default `modify` — a `readOnly` grant would otherwise land one
    /// tier too high. A permission-bearing edge is written create-only
    /// ([`ExistingEdge::Keep`]): memberships are changed server-side through the
    /// membership RPCs, so a stale local copy must never overwrite the tier the
    /// cloud holds. The flip side: a local-only edit of an existing membership's
    /// tier is not propagated — tier changes must go through those RPCs.
    ///
    /// Sending a tier grants nothing the cloud would not: the `relationships`
    /// RLS (`can_modify_membership`: admin-only on a restricted collection;
    /// `not_self_elevation`: no self modify/admin unless already admin) and the
    /// `enforce_open_admin_grant` trigger (admin on an open collection is
    /// creator-only) gate every row. An RLS refusal comes back `NotApplied`; the
    /// trigger's refusal is a `check_violation` and comes back as an error.
    pub async fn ensure_member_of(
        &self,
        jwt: &str,
        node_id: &str,
        collection_id: &str,
        permission: Option<MemberPermission>,
    ) -> Result<WriteOutcome> {
        self.permit_edge(node_id, collection_id).await?;
        let id = member_of_edge_id(collection_id, node_id);
        let mut edge = serde_json::json!({
            "id": id,
            "in_node": collection_id,
            "out_node": node_id,
            "relationship_type": "member_of",
        });
        let Some(permission) = permission else {
            // A content membership carries no properties, so a merge has nothing to
            // update. Create-only leaves an edge the cloud already holds untouched: an
            // upsert on it is an UPDATE, which fires the cloud's
            // `touch_node_on_relationship_change` and so rewrites the member node's
            // `modified_at` and `sync_seq`. Every connect re-sends memberships the
            // cloud holds (the membership sweep, the 23505 branch of the atomic insert),
            // and each re-send would otherwise make the node look freshly written to
            // every peer and to the last-write-wins check.
            return self.post_relationship(jwt, &edge, ExistingEdge::Keep).await;
        };
        // The tier at the Sync path only: the workspace refuses a top-level `permission`
        // (`post_relationship` also removes one an edge built elsewhere carries).
        edge["properties"] = serde_json::json!({
            "sync": { "permission": permission.as_str() },
        });
        self.post_relationship(jwt, &edge, ExistingEdge::Keep).await
    }

    /// INSERT an edge row that never changes once written (a `mentions` edge: its id is
    /// derived from its endpoints and it carries no properties). A row that already
    /// exists is left alone ([`ExistingEdge::Keep`]), so a repeat push does not write the
    /// row again and re-deliver it to every device under a new `sync_seq`.
    pub async fn insert_immutable_relationship(
        &self,
        jwt: &str,
        edge: &Value,
    ) -> Result<WriteOutcome> {
        self.permit_edge(
            edge.get("in_node")
                .and_then(Value::as_str)
                .unwrap_or_default(),
            edge.get("out_node")
                .and_then(Value::as_str)
                .unwrap_or_default(),
        )
        .await?;
        self.post_relationship(jwt, edge, ExistingEdge::Keep).await
    }

    /// DELETE a typed edge by its two ends and its kind (see [`Self::upsert_typed_edge`]), not by
    /// id: the workspace may hold the same edge under another id (a row another client wrote),
    /// and a removal must take it out all the same. A workspace below the level that takes
    /// typed edges holds none, so the call refuses with [`WorkspaceNotUpgraded`] and the
    /// removal stays owed. Zero rows → `NotApplied`.
    pub async fn delete_typed_edge(
        &self,
        jwt: &str,
        in_node: &str,
        out_node: &str,
        kind: &str,
    ) -> Result<WriteOutcome> {
        self.permit_edge(in_node, out_node).await?;
        self.require_level(jwt, crate::typed_wire::EDGE_LEVEL)
            .await?;
        let resp = self
            .auth(
                self.http
                    .delete(table_url(&self.config.base_url, "relationships")),
                jwt,
            )
            .query(&[
                ("in_node", format!("eq.{in_node}")),
                ("out_node", format!("eq.{out_node}")),
                ("relationship_type", format!("eq.{kind}")),
            ])
            .header("Content-Profile", &self.config.schema)
            .header("Accept-Profile", &self.config.schema)
            .header("Prefer", "return=representation")
            .send()
            .await
            .context("DELETE typed edge request")?;
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        classify_mutation(status, &body, 0)
    }

    /// May the typed edge between these ends be sent or judged at all? `Ok(false)` for an edge
    /// that never leaves the device (an AI chat's, a built-in item's) or whose ends cannot be
    /// classified yet; an error only for a fault. A caller working through many edges skips
    /// the ones that answer `false` instead of failing the batch.
    pub async fn typed_edge_permitted(&self, in_node: &str, out_node: &str) -> Result<bool> {
        match self.permit_edge(in_node, out_node).await {
            Ok(()) => Ok(true),
            Err(e) => match typed_edge_answer(&e) {
                Some(EdgeAnswer::Withheld | EdgeAnswer::Held) => Ok(false),
                _ => Err(e),
            },
        }
    }

    /// UPSERT an edge of a kind other than `has_child`, `member_of` and `mentions` (see
    /// [`crate::typed_edges`]), with its properties. Sent only to a workspace at
    /// [`crate::typed_wire::EDGE_LEVEL`] or above: below it (or when the level cannot be
    /// asked) nothing is sent and the call refuses with [`WorkspaceNotUpgraded`], so the
    /// edge stays owed. `merge-duplicates`, so a change to the properties of an edge the
    /// workspace holds lands.
    ///
    /// Still an upsert, unlike the other kinds' plain INSERT ([`Self::post_relationship`]):
    /// the write must come back with the `sync_seq` it was given, and reading a row back
    /// applies the table's read policy whatever the statement, so an INSERT that returns
    /// the row costs what this upsert costs, and one found already there would need a
    /// second statement.
    pub async fn upsert_typed_edge(&self, jwt: &str, edge: &Value) -> Result<WriteOutcome> {
        self.permit_edge(
            edge.get("in_node")
                .and_then(Value::as_str)
                .unwrap_or_default(),
            edge.get("out_node")
                .and_then(Value::as_str)
                .unwrap_or_default(),
        )
        .await?;
        self.require_level(jwt, crate::typed_wire::EDGE_LEVEL)
            .await?;
        // A unique violation (`23505`) is an error that is retried by every sweep with no cap
        // (the upsert merges on the id, so only another unique constraint on the same two ends
        // can raise one; there is none today). It is rare and loud in the log, so it is not
        // capped here.
        // The row is read back so the write's `sync_seq` is known: it is the order the
        // workspace gave the write, which settles two devices' different values of a
        // one-valued relationship (`cloud_version` carries it; 0 when the answer has none).
        let edge = &*crate::typed_wire::TypedWire::conform_edge(edge);
        let resp = self
            .auth(
                self.http
                    .post(table_url(&self.config.base_url, "relationships")),
                jwt,
            )
            .header("Content-Profile", &self.config.schema)
            .header(
                "Prefer",
                "return=representation, resolution=merge-duplicates",
            )
            .json(edge)
            .send()
            .await
            .context("POST relationships request")?;
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        // Not `classify_edge_insert`: that reads a unique violation as "already there", which is
        // right for a row an upsert would have merged (the primary key). The upsert merges on the
        // id, so a unique violation here is another constraint on the same two ends and the
        // properties did not land: an error, never a success.
        match classify_insert(status, &body, 1)? {
            WriteOutcome::Applied { .. } => {
                let seq = serde_json::from_str::<Vec<Value>>(&body)
                    .ok()
                    .and_then(|rows| rows.first().and_then(|r| r.get("sync_seq")?.as_i64()))
                    .unwrap_or(0);
                Ok(WriteOutcome::Applied { cloud_version: seq })
            }
            other => Ok(other),
        }
    }

    /// The nodes the comment or reply `id` hangs on in the workspace: the targets of its
    /// `comment_on` links (the nodes a comment is on) and of its `reply_to` link (the comment
    /// a reply answers). Empty for any other node, and for links this person cannot read. A
    /// failed read is an error, never "none".
    pub async fn thread_parents(&self, jwt: &str, id: &str) -> Result<Vec<String>> {
        self.permit_id(id).await?;
        let kinds = [
            nodespace_core::models::COMMENT_ON.to_string(),
            nodespace_core::models::REPLY_TO.to_string(),
        ];
        let resp = self
            .auth(
                self.http
                    .get(table_url(&self.config.base_url, "relationships")),
                jwt,
            )
            .query(&[
                ("in_node".to_string(), format!("eq.{id}")),
                (
                    "relationship_type".to_string(),
                    crate::postgrest_filter::in_filter(&kinds),
                ),
                ("select".to_string(), "out_node".to_string()),
            ])
            .header("Accept-Profile", &self.config.schema)
            .send()
            .await
            .context("thread_parents request")?;
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        if !(200..300).contains(&status) {
            bail!("PostgREST thread_parents failed: HTTP {status}: {body}");
        }
        let rows: Vec<Value> =
            serde_json::from_str(&body).context("decode thread_parents response")?;
        Ok(rows
            .iter()
            .filter_map(|r| r.get("out_node").and_then(Value::as_str))
            .map(str::to_string)
            .collect())
    }

    /// Does the workspace hold the typed edge (read by its two ends and kind, whatever its id;
    /// RLS-gated: an edge this person cannot read is absent)? A failed read is an error, never
    /// "absent".
    pub async fn typed_edge_present(
        &self,
        jwt: &str,
        in_node: &str,
        out_node: &str,
        kind: &str,
    ) -> Result<bool> {
        self.permit_edge(in_node, out_node).await?;
        let resp = self
            .auth(
                self.http
                    .get(table_url(&self.config.base_url, "relationships")),
                jwt,
            )
            .query(&[
                ("in_node", format!("eq.{in_node}")),
                ("out_node", format!("eq.{out_node}")),
                ("relationship_type", format!("eq.{kind}")),
                ("select", "id".to_string()),
            ])
            .header("Accept-Profile", &self.config.schema)
            .send()
            .await
            .context("typed_edge_present request")?;
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        if !(200..300).contains(&status) {
            bail!("PostgREST typed_edge_present failed: HTTP {status}: {body}");
        }
        let rows: Vec<Value> =
            serde_json::from_str(&body).context("decode typed_edge_present response")?;
        Ok(!rows.is_empty())
    }

    /// Does the local store hold the edge now? `None` for a writer without a local store or an
    /// unreadable store. Used to tell a removal that was refused from one the person undid
    /// while it was being delivered.
    pub(crate) async fn local_edge_exists(
        &self,
        in_node: &str,
        out_node: &str,
        kind: &str,
    ) -> Option<bool> {
        let ns = self.built_in_gate.store()?;
        ns.store()
            .get_relationship_record(in_node, out_node, kind)
            .await
            .ok()
            .map(|r| r.is_some())
    }

    /// Is an end of the edge a schema node (a relationship declaration is stored as an edge
    /// between schema nodes, and schemas stay on the device)? Judged from the local store; an
    /// unreadable end is not one. Always false for a writer without a local store.
    pub(crate) async fn touches_schema_node(&self, in_node: &str, out_node: &str) -> bool {
        let Some(ns) = self.built_in_gate.store() else {
            return false;
        };
        for id in [in_node, out_node] {
            if let Ok(Some(node)) = ns.get_node(id).await {
                if node.node_type == "schema" {
                    return true;
                }
            }
        }
        false
    }

    /// The `sync_seq` of each of the typed edges (`(in, out, kind)` -> seq) the workspace still
    /// holds among `edges` (RLS-gated, so an edge the person can no longer read is absent). A
    /// failed or cut-short read is an error, never an empty answer (an empty answer would read
    /// as "every edge was removed"). An edge is matched by its two ends and its kind, not by
    /// the derived id: the workspace may hold it under another id (a row another client
    /// wrote), and the highest `sync_seq` of such rows is reported. A workspace below the edge
    /// level refuses with [`WorkspaceNotUpgraded`], so it is never read as holding none.
    ///
    /// Each read names exactly the edges it asks about, one kind at a time:
    /// `relationship_type=eq.K&or=(and(in_node.eq.A,out_node.eq.B),...)`, up to
    /// [`EDGES_PER_READ`] edges (see [`edge_read_batches`]). The database looks each one up by
    /// index. Asking for every source, every target and every kind of a batch instead matches
    /// their whole cross product, which no index serves: the table is scanned.
    ///
    /// One statement per read, with no count and no further page: every kind asked about here
    /// is outside the structural kinds, so the workspace's unique index on `(in_node, out_node,
    /// relationship_type)` holds at most one row per edge, and a read of `k` edges returns at
    /// most `k` rows. It asks for `limit=k`, with `k` at most [`EDGES_PER_READ`], below the
    /// floor the workspace's `max-rows` is kept at ([`crate::postgrest_filter::MAX_ROWS_FLOOR`]),
    /// so the answer is never clamped: `k` rows means every edge was found, fewer means the rest
    /// are absent. More rows than edges asked about is refused. A structural kind (which may
    /// have duplicates) is refused before anything is read.
    pub async fn typed_edges_present(
        &self,
        jwt: &str,
        edges: &[(String, String, String)],
    ) -> Result<std::collections::HashMap<(String, String, String), i64>> {
        // One row per edge holds only under the workspace's `relationships_typed_unique` index,
        // whose predicate excludes exactly `STRUCTURAL_KINDS`. This refusal must stay the exact
        // complement of that predicate: a kind the schema leaves out of the index (so it may
        // hold duplicates) must be added to `STRUCTURAL_KINDS` too.
        if let Some((_, _, kind)) = edges
            .iter()
            .find(|(_, _, kind)| crate::typed_edges::STRUCTURAL_KINDS.contains(&kind.as_str()))
        {
            bail!("typed_edges_present: {kind} is not a typed kind, so one row per edge is not guaranteed");
        }
        for (in_node, out_node, _) in edges {
            self.permit_edge(in_node, out_node).await?;
        }
        self.require_level(jwt, crate::typed_wire::EDGE_LEVEL)
            .await?;
        let mut wanted: HashSet<&(String, String, String)> = HashSet::new();
        // Grouped by kind, in the order first asked about.
        let mut by_kind: Vec<(&str, Vec<String>)> = Vec::new();
        for edge in edges {
            if !wanted.insert(edge) {
                continue;
            }
            let (a, b, kind) = edge;
            let term = crate::postgrest_filter::edge_term(a, b);
            match by_kind.iter_mut().find(|(k, _)| *k == kind.as_str()) {
                Some((_, terms)) => terms.push(term),
                None => by_kind.push((kind.as_str(), vec![term])),
            }
        }
        let mut found = std::collections::HashMap::new();
        for (kind, terms) in &by_kind {
            for batch in edge_read_batches(terms) {
                let rows = self
                    .relationships_page(
                        jwt,
                        "typed_edges_present",
                        vec![
                            ("relationship_type".to_string(), format!("eq.{kind}")),
                            ("or".to_string(), crate::postgrest_filter::or_filter(batch)),
                            (
                                "select".to_string(),
                                "in_node,out_node,relationship_type,sync_seq".to_string(),
                            ),
                            ("limit".to_string(), batch.len().to_string()),
                        ],
                    )
                    .await?;
                if rows.len() > batch.len() {
                    bail!(
                        "typed_edges_present: {} rows answered {} edges asked about, so the answer cannot be trusted",
                        rows.len(),
                        batch.len()
                    );
                }
                for row in &rows {
                    let (Some(a), Some(b), Some(kind)) = (
                        row.get("in_node").and_then(Value::as_str),
                        row.get("out_node").and_then(Value::as_str),
                        row.get("relationship_type").and_then(Value::as_str),
                    ) else {
                        continue;
                    };
                    let key = (a.to_string(), b.to_string(), kind.to_string());
                    if wanted.contains(&key) {
                        let seq = row.get("sync_seq").and_then(Value::as_i64).unwrap_or(0);
                        let held = found.entry(key).or_insert(seq);
                        *held = (*held).max(seq);
                    }
                }
            }
        }
        Ok(found)
    }

    /// One GET of `relationships` with `query` (RLS-gated). A failed answer is an error.
    async fn relationships_page(
        &self,
        jwt: &str,
        what: &str,
        query: Vec<(String, String)>,
    ) -> Result<Vec<Value>> {
        let resp = self
            .auth(
                self.http
                    .get(table_url(&self.config.base_url, "relationships")),
                jwt,
            )
            .query(&query)
            .header("Accept-Profile", &self.config.schema)
            .send()
            .await
            .with_context(|| format!("{what} request"))?;
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        if !(200..300).contains(&status) {
            bail!("PostgREST {what} failed: HTTP {status}: {body}");
        }
        serde_json::from_str(&body).with_context(|| format!("decode {what} response"))
    }

    /// Every `relationships` row matching `filters` (RLS-gated), read in pages of
    /// [`crate::postgrest_filter::MAX_ROWS_FLOOR`] rows, by key: in `id` order, each page after
    /// the last id read (`id=gt.`).
    ///
    /// The workspace's PostgREST `max-rows` is kept at or above that floor, so a page that
    /// comes back with fewer rows than asked for is the end of the answer and the read usually
    /// takes one statement. Only a full page reads on. No page asks for a count:
    /// `Prefer: count=exact` makes PostgREST run the whole filter a second time without the
    /// limit. Keying on the id (not an offset) means a row deleted between two pages cannot
    /// shift a later row out of reach. A failed page is an error, and so is a page with more
    /// rows than asked for, a row with no id, or one at or before the last id read (a server
    /// that does not page): the read is never taken as complete when it is not, and never
    /// loops. `id` is a `uuid`, which PostgREST writes as lowercase canonical text, so the
    /// text order compared here is the order the database pages in.
    async fn relationships_by_key(
        &self,
        jwt: &str,
        what: &str,
        filters: &[(String, String)],
        select: &str,
    ) -> Result<Vec<Value>> {
        let page = crate::postgrest_filter::MAX_ROWS_FLOOR;
        let mut all = Vec::new();
        let mut after: Option<String> = None;
        loop {
            let mut query: Vec<(String, String)> = filters.to_vec();
            query.push(("select".to_string(), select.to_string()));
            query.push(("order".to_string(), "id.asc".to_string()));
            query.push(("limit".to_string(), page.to_string()));
            if let Some(last) = &after {
                query.push(("id".to_string(), format!("gt.{last}")));
            }
            let rows = self.relationships_page(jwt, what, query).await?;
            if rows.len() > page {
                bail!("{what}: a page held more rows than asked for, so the read cannot be told complete");
            }
            for row in &rows {
                let Some(id) = row.get("id").and_then(Value::as_str) else {
                    bail!("{what}: a row carries no id, so the read cannot go on past it");
                };
                if after.as_deref().is_some_and(|last| id <= last) {
                    bail!("{what}: a page repeated or went back past the last row read, so the read cannot be told complete");
                }
                after = Some(id.to_string());
            }
            let full = rows.len() == page;
            all.extend(rows);
            if !full {
                return Ok(all);
            }
        }
    }

    /// Write a relationship edge (`has_child` / `member_of`) whose properties may change.
    /// `42501` → `NotApplied`.
    ///
    /// The edge `id` is a deterministic UUIDv5 of its endpoints, so a re-pushed edge
    /// hits the same PK row. The INSERT then 23505-conflicts, and leaving the existing
    /// row untouched would silently drop a **reorder** (a has_child whose only change
    /// is `properties.order`) (S2), so the edge's columns are written over that row
    /// ([`ExistingEdge::Overwrite`]). A brand-new edge is one INSERT.
    pub async fn insert_relationship(&self, jwt: &str, edge: &Value) -> Result<WriteOutcome> {
        self.permit_edge(
            edge.get("in_node")
                .and_then(Value::as_str)
                .unwrap_or_default(),
            edge.get("out_node")
                .and_then(Value::as_str)
                .unwrap_or_default(),
        )
        .await?;
        // The private collection is a member_of target, never a has_child parent.
        if edge.get("relationship_type").and_then(Value::as_str) == Some("has_child") {
            if let Some(c) = self.chat_gate.private_collection() {
                let ends = [
                    edge.get("in_node").and_then(Value::as_str),
                    edge.get("out_node").and_then(Value::as_str),
                ];
                // Ids may carry core's `node:` prefix.
                if ends
                    .iter()
                    .flatten()
                    .any(|e| crate::chat_policy::bare(e) == c)
                {
                    return Err(anyhow::Error::new(ChatWithheld { id: c }));
                }
            }
        }
        self.post_relationship(jwt, edge, ExistingEdge::Overwrite)
            .await
    }

    /// Write one edge to `relationships`: a plain INSERT with `return=minimal`, then, only
    /// when the workspace already holds a row with the edge's id and `existing` says so,
    /// a write of the edge's columns over that row ([`Self::overwrite_edge`]).
    ///
    /// Not an upsert (`on_conflict` / `resolution=...`): Postgres applies the table's read
    /// policy to every `INSERT ... ON CONFLICT`, DO NOTHING included, and for a member
    /// outside most collections that policy is most of the statement's cost (about 150 ms
    /// against about 10 ms for the plain INSERT). The INSERT's own access check runs
    /// before the unique check, so an edge the person may not write is refused (`42501`,
    /// `NotApplied`) whether or not the row is there, exactly as under the upsert.
    async fn post_relationship(
        &self,
        jwt: &str,
        edge: &Value,
        existing: ExistingEdge,
    ) -> Result<WriteOutcome> {
        self.require_upgraded(jwt).await?;
        let edge = &*crate::typed_wire::TypedWire::conform_edge(edge);
        let (status, body) = self.send_edge_insert(jwt, edge).await?;
        if is_unique_violation(status, &body) && existing == ExistingEdge::Overwrite {
            if let Some(id) = edge.get("id").and_then(Value::as_str) {
                if unique_violation_on_id(&body) {
                    return self.overwrite_edge(jwt, id, edge).await;
                }
            }
        }
        // A 23505 left here is the edge already there: the row with its id is kept as it
        // is, or (a key other than the id) no row with its id exists for an overwrite to
        // reach, which is what the upsert on the id answered too.
        classify_edge_insert(status, &body)
    }

    /// One plain `POST relationships` of `edge` (`return=minimal`) → `(status, body)`.
    async fn send_edge_insert(&self, jwt: &str, edge: &Value) -> Result<(u16, String)> {
        let resp = self
            .auth(
                self.http
                    .post(table_url(&self.config.base_url, "relationships")),
                jwt,
            )
            .header("Content-Profile", &self.config.schema)
            .header("Prefer", "return=minimal")
            .json(edge)
            .send()
            .await
            .context("POST relationships request")?;
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        Ok((status, body))
    }

    /// Write an edge's columns over the row with its id, the update half of the upsert this
    /// replaces: the same columns (the new `order` of a reorder lands, the row's `sync_seq`
    /// moves as on any write), sent only after the INSERT found the row there. The rows
    /// written come back (`return=representation`; the filter on the id already makes the
    /// read policy apply, so reading them costs nothing more).
    ///
    /// A write that reaches no row is followed by the INSERT once more: the row may have been
    /// deleted between the two statements (another device moved or removed the node), and
    /// the upsert would then have created it again. That INSERT is judged as the first one
    /// (`Applied` when it lands, `NotApplied` on a refusal, an error on a fault or a missing
    /// end), except that a second `23505` is `NotApplied`: the row is there and the write over
    /// it reached nothing, so the policies hide it from this person, which the upsert refused
    /// too. A refusal of the write itself (`42501`) is `NotApplied` with no second INSERT.
    async fn overwrite_edge(&self, jwt: &str, id: &str, edge: &Value) -> Result<WriteOutcome> {
        let mut columns = edge.clone();
        if let Some(row) = columns.as_object_mut() {
            row.remove("id");
        }
        let resp = self
            .auth(
                self.http
                    .patch(table_url(&self.config.base_url, "relationships")),
                jwt,
            )
            .query(&[("id", format!("eq.{id}")), ("select", "id".to_string())])
            .header("Content-Profile", &self.config.schema)
            .header("Accept-Profile", &self.config.schema)
            .header("Prefer", "return=representation")
            .json(&columns)
            .send()
            .await
            .context("PATCH relationships request")?;
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        let wrote_no_row = (200..300).contains(&status)
            && serde_json::from_str::<Vec<Value>>(&body).is_ok_and(|rows| rows.is_empty());
        if !wrote_no_row {
            return classify_mutation(status, &body, 1);
        }
        let (status, body) = self.send_edge_insert(jwt, edge).await?;
        if is_unique_violation(status, &body) {
            return Ok(WriteOutcome::NotApplied);
        }
        classify_edge_insert(status, &body)
    }

    /// DELETE a relationship edge by id. Zero affected rows → `NotApplied`. The
    /// endpoints are named so the chat gate can judge the edge: the id alone is a
    /// one-way hash of them.
    pub async fn delete_relationship(
        &self,
        jwt: &str,
        id: &str,
        in_node: &str,
        out_node: &str,
    ) -> Result<WriteOutcome> {
        self.permit_edge(in_node, out_node).await?;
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

    /// DELETE a relationship edge by id, but ONLY if its `sync_seq` still
    /// equals `expected_sync_seq`. Zero affected rows (id gone, or its
    /// `sync_seq` moved) → `NotApplied` — the same "0 rows written" contract
    /// [`Self::delete_relationship`] has for an RLS reject or an absent row, so
    /// callers that already treat `NotApplied` as "nothing to do here" need no
    /// special case for the new failure mode.
    ///
    /// A genuine compare-and-delete for the edge-delete backstop
    /// (`crate::migration::push::plan_edge_write`) and for
    /// [`crate::push::supabase::repush_parent_move`]: the decision to retire a
    /// stale edge is made from a snapshot (`parent_edges` / `probe_node`) taken
    /// some time before this DELETE actually fires, and the cloud row can change
    /// in that window.
    ///
    /// `sync_seq` — not `created_at` — is the guard key, deliberately: every
    /// `relationships` row is BEFORE INSERT-OR-UPDATE triggered
    /// (`relationships_sync_seq` in the tenant schema) to stamp a fresh,
    /// monotonic `nextval()` on ANY write, including an ordinary
    /// re-affirmation of the SAME logical edge (`insert_relationship`'s write
    /// over the row it finds there) that leaves `created_at` untouched.
    /// `created_at` is the right signal for the *decision* of whether an edge is
    /// stale (see `CloudNodeProbe::parent_edge_created_at`'s doc comment — it is
    /// deliberately stable across a same-parent reorder), but that stability is
    /// exactly the wrong property for this guard: a peer's legitimate re-push of
    /// the edge being deleted must invalidate the delete, and only `sync_seq`
    /// reliably changes on that write. Guarding on `created_at` instead would
    /// let the delete land anyway — erasing a peer's just-reconfirmed edge on
    /// stale evidence, not just failing to clean up a genuinely stale one.
    pub async fn delete_relationship_if_sync_seq(
        &self,
        jwt: &str,
        id: &str,
        in_node: &str,
        out_node: &str,
        expected_sync_seq: i64,
    ) -> Result<WriteOutcome> {
        self.permit_edge(in_node, out_node).await?;
        let resp = self
            .auth(
                self.http
                    .delete(table_url(&self.config.base_url, "relationships")),
                jwt,
            )
            .query(&[
                ("id", format!("eq.{id}")),
                ("sync_seq", format!("eq.{expected_sync_seq}")),
            ])
            .header("Content-Profile", &self.config.schema)
            .header("Accept-Profile", &self.config.schema)
            .header("Prefer", "return=representation")
            .send()
            .await
            .context("DELETE relationships request (conditional)")?;
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        classify_mutation(status, &body, 0)
    }

    /// DELETE the `member_of(collection -> member)` edge: the node leaves that
    /// collection in the cloud. `Applied` when a row was removed; `NotApplied` when
    /// none was (the edge is already gone, or row-level security hides it or refuses
    /// the delete: a removal from a restricted collection by someone who may not
    /// change it).
    ///
    /// Addressed by its endpoints and type, not by id: a row written by an older
    /// client or by a membership RPC need not carry the id this daemon derives. There is
    /// no edge tombstone: the cloud `relationships` table has no deleted flag and
    /// REPLICA IDENTITY FULL, so the delete itself is the replicated event.
    pub async fn delete_member_of(
        &self,
        jwt: &str,
        member_id: &str,
        collection_id: &str,
    ) -> Result<WriteOutcome> {
        self.permit_edge(member_id, collection_id).await?;
        let resp = self
            .auth(
                self.http
                    .delete(table_url(&self.config.base_url, "relationships")),
                jwt,
            )
            .query(&[
                ("in_node", format!("eq.{collection_id}")),
                ("out_node", format!("eq.{member_id}")),
                ("relationship_type", "eq.member_of".to_string()),
            ])
            .header("Content-Profile", &self.config.schema)
            .header("Accept-Profile", &self.config.schema)
            .header("Prefer", "return=representation")
            .send()
            .await
            .context("DELETE member_of request")?;
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        // The database's final answer (a last-admin trigger, a policy check): retrying
        // cannot change it, and an `Err` would keep the removal owed and block the pull
        // of this edge for ever. A 401 is not one (see `is_final_client_error`).
        if is_final_client_error(status) {
            tracing::warn!(status, "member_of delete refused by the database: {body}");
            return Ok(WriteOutcome::NotApplied);
        }
        classify_mutation(status, &body, 0)
    }

    /// Which of the given `(member, collection)` memberships the cloud still holds
    /// (RLS-gated, so an edge the person can no longer see reads as absent), read by
    /// member in batches of 50 ([`Self::relationships_by_key`]: pages of
    /// [`crate::postgrest_filter::MAX_ROWS_FLOOR`] rows, a page with fewer rows ends the read,
    /// only a full page reads on by key, and no count is asked for). A failed or cut-short read
    /// is an error, never an empty answer: an empty answer would read as "every edge was
    /// removed".
    pub async fn member_of_edges_present(
        &self,
        jwt: &str,
        edges: &[(String, String)],
    ) -> Result<std::collections::HashSet<(String, String)>> {
        for (member, collection) in edges {
            self.permit_edge(member, collection).await?;
        }
        const BATCH: usize = 50;
        let wanted: std::collections::HashSet<&(String, String)> = edges.iter().collect();
        let mut members: Vec<String> = edges.iter().map(|(m, _)| m.clone()).collect();
        members.sort();
        members.dedup();
        let mut found = std::collections::HashSet::new();
        for chunk in members.chunks(BATCH) {
            let rows = self
                .relationships_by_key(
                    jwt,
                    "member_of_edges_present",
                    &[
                        (
                            "out_node".to_string(),
                            crate::postgrest_filter::in_filter(chunk),
                        ),
                        ("relationship_type".to_string(), "eq.member_of".to_string()),
                    ],
                    "id,in_node,out_node",
                )
                .await?;
            for row in &rows {
                let (Some(collection), Some(member)) = (
                    row.get("in_node").and_then(Value::as_str),
                    row.get("out_node").and_then(Value::as_str),
                ) else {
                    continue;
                };
                let pair = (member.to_string(), collection.to_string());
                if wanted.contains(&pair) {
                    found.insert(pair);
                }
            }
        }
        Ok(found)
    }

    /// Probe the live cloud state of a node for OCC conflict resolution (RLS-gated,
    /// as the acting user): its `version` + `modified_at` (the true-LWW tie-break)
    /// and its parent — the `in_node` of its incoming `has_child` edge — for
    /// structural-conflict detection. `Ok(None)` ⇒ the row is absent (hard-deleted
    /// on cloud, or RLS-hidden — the `nodes` table has no soft-delete column). Used
    /// to disambiguate a `NotApplied` UPDATE (T8).
    ///
    /// A single embedded-resource select folds the node row and its parent edge
    /// into ONE PostgREST round-trip, read at one instant. Two separate reads
    /// (`nodes`, then `relationships`) could otherwise straddle a concurrent
    /// re-parent and misclassify a structural conflict. The nested embed pins
    /// `relationship_type=has_child` and follows the `out_node` foreign key — this
    /// node is the child (`out_node`) of its parent edge, whose `in_node` is the
    /// parent (`relationships` has two FKs to `nodes`, so the `!out_node` hint is
    /// required to disambiguate). It is a left-join (no `!inner`), so a root node
    /// with no parent edge still returns its row with an empty embed. Best-effort
    /// per ADR-052: a malformed/empty body degrades to `Ok(None)`.
    ///
    /// The embed selects the edge's `created_at`, NOT `modified_at` — the
    /// `relationships` table has no `modified_at` column at all (confirmed
    /// against the tenant schema, `nodespace-cloud/db/tenant-schema.sql`; only
    /// `id, in_node, out_node, relationship_type, properties, version, sync_seq,
    /// created_at`), so a query naming it fails outright (`42703 undefined
    /// column`). `created_at` is populated (Postgres `DEFAULT now()`) and, unlike
    /// a naive `modified_at` would have been, immune to a same-parent reorder:
    /// the edge id is a deterministic hash of `(in_node, out_node,
    /// relationship_type)` (`crate::push::supabase::edge_id`), so a genuine
    /// reparent always creates a brand-new row (a different `in_node` hashes to a
    /// different id) while a reorder hits the existing row through
    /// `insert_relationship`'s write over the row it finds there, which only
    /// ever touches the columns the client actually sends (`properties`) —
    /// `created_at` is never in that payload, so it never moves on a reorder.
    ///
    /// It also selects `sync_seq`, the row's own write-generation counter —
    /// unlike `created_at`, this DOES move on that same reorder UPSERT (a
    /// `relationships_sync_seq` `BEFORE INSERT OR UPDATE` trigger stamps a fresh
    /// `nextval()` on any write to the row at all). That instability is exactly
    /// what makes it the correct compare-and-delete guard for
    /// [`Self::delete_relationship_if_sync_seq`] — see
    /// `CloudNodeProbe::parent_edge_sync_seq`'s doc comment.
    ///
    /// `relationships.order=created_at.desc` makes the `limit=1` deterministic:
    /// if the row is ever mid-repair or already holds two live `has_child` edges
    /// (the unsynced push sweep's edge-delete backstop, `push_children_edges_limited`, is
    /// best-effort and does not guarantee same-sweep convergence), this always
    /// reads the newer edge rather than an arbitrary one — the caller sees the
    /// edge most likely to still be correct, not a coin flip between the two.
    pub async fn probe_node(&self, jwt: &str, id: &str) -> Result<Option<CloudNodeProbe>> {
        self.permit_id(id).await?;
        self.probe_node_selecting(jwt, id, "").await
    }

    /// [`Self::probe_node`] that also reads the row's replicated content columns
    /// (`content`, `properties`, `node_type`, `lifecycle_status`), so a caller can tell
    /// whether the cloud already holds exactly what it was about to write. Costs the
    /// row's size, so only the connect-heal reconcile asks for it.
    pub async fn probe_node_with_content(
        &self,
        jwt: &str,
        id: &str,
    ) -> Result<Option<CloudNodeProbe>> {
        self.permit_id(id).await?;
        self.probe_node_selecting(jwt, id, "content,properties,node_type,lifecycle_status,")
            .await
    }

    async fn probe_node_selecting(
        &self,
        jwt: &str,
        id: &str,
        extra_columns: &str,
    ) -> Result<Option<CloudNodeProbe>> {
        let resp = self
            .auth(
                self.http.get(table_url(&self.config.base_url, "nodes")),
                jwt,
            )
            .query(&[
                ("id".to_string(), format!("eq.{id}")),
                (
                    "select".to_string(),
                    format!("{extra_columns}version,modified_at,is_deleted,relationships!out_node(in_node,created_at,sync_seq,properties)"),
                ),
                (
                    "relationships.relationship_type".to_string(),
                    "eq.has_child".to_string(),
                ),
                (
                    "relationships.order".to_string(),
                    "created_at.desc".to_string(),
                ),
                ("relationships.limit".to_string(), "1".to_string()),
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
        parse_probe_response(&body)
    }

    /// List EVERY live `has_child` edge currently pointing at `child_id`, each with
    /// its own `in_node` (parent) and `created_at`.
    ///
    /// A direct, un-embedded, un-limited `relationships` select — unlike
    /// `probe_node`'s single-edge embed, this must see every row, including a
    /// second (stale, duplicate) one, so a caller diffing the set against a known
    /// local parent can find ALL of them, not just whichever one PostgREST happens
    /// to return first. Used by the unsynced push sweep's edge-delete backstop
    /// (`push_children_edges_limited` in `crate::migration::push`) to retire an offline
    /// move's stale cloud edge for a child that was never itself edited — the case
    /// no version-based reconcile ever selects.
    ///
    /// Selects `created_at`, not `modified_at` — see `probe_node`'s doc comment:
    /// `relationships` has no `modified_at` column at all, and `created_at` is
    /// actually the cleaner signal anyway (immune to a same-parent reorder, since
    /// the deterministic edge id makes a reparent always a fresh row while a
    /// reorder only ever UPSERTs `properties` on the existing one). Also selects
    /// `sync_seq` — the row's write-generation counter, bumped by ANY write
    /// including that same reorder UPSERT — so a caller that decides to retire
    /// one of these edges can guard the DELETE with
    /// [`PostgrestWriter::delete_relationship_if_sync_seq`] against a peer
    /// re-affirming it in the window between this read and that write.
    pub async fn parent_edges(&self, jwt: &str, child_id: &str) -> Result<Vec<ParentEdge>> {
        self.permit_id(child_id).await?;
        let resp = self
            .auth(
                self.http
                    .get(table_url(&self.config.base_url, "relationships")),
                jwt,
            )
            .query(&[
                ("out_node".to_string(), format!("eq.{child_id}")),
                ("relationship_type".to_string(), "eq.has_child".to_string()),
                (
                    "select".to_string(),
                    "in_node,created_at,sync_seq,properties".to_string(),
                ),
            ])
            .header("Accept-Profile", &self.config.schema)
            .send()
            .await
            .context("parent edges request")?;
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        if !(200..300).contains(&status) {
            bail!("PostgREST parent-edges list failed: HTTP {status}: {body}");
        }
        parse_parent_edges_response(&body)
    }

    /// The sibling `order` each `has_child` edge under `parent_id` carries in the cloud,
    /// by child id. An edge with no numeric order is left out. One read; a parent with
    /// more children than the server returns in one answer comes back partial, and the
    /// caller must treat a child it does not find as unknown.
    pub async fn child_edge_orders(
        &self,
        jwt: &str,
        parent_id: &str,
    ) -> Result<std::collections::HashMap<String, f64>> {
        self.permit_id(parent_id).await?;
        let resp = self
            .auth(
                self.http
                    .get(table_url(&self.config.base_url, "relationships")),
                jwt,
            )
            .query(&[
                ("in_node".to_string(), format!("eq.{parent_id}")),
                ("relationship_type".to_string(), "eq.has_child".to_string()),
                ("select".to_string(), "out_node,properties".to_string()),
            ])
            .header("Accept-Profile", &self.config.schema)
            .send()
            .await
            .context("child edge orders request")?;
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        if !(200..300).contains(&status) {
            bail!("PostgREST child edge orders failed: HTTP {status}: {body}");
        }
        let rows: Vec<Value> =
            serde_json::from_str(&body).context("decode child edge orders response")?;
        Ok(rows
            .iter()
            .filter_map(|row| {
                let child = row.get("out_node")?.as_str()?;
                let order = row.get("properties")?.get("order")?.as_f64()?;
                Some((child.to_string(), order))
            })
            .collect())
    }

    /// Which of `child_ids` already have a `has_child` edge pointing at them in the
    /// cloud, whoever the parent is. One batched read (`out_node=in.(...)`) per 100
    /// ids, so checking a whole workspace costs a handful of requests.
    ///
    /// The push-side edge heal uses this to find children whose parent link never
    /// reached the cloud (a bulk import emits a node event per node but no edge
    /// event) without re-writing every edge, which would also overwrite the real
    /// fractional sibling order of the links that are already there.
    pub async fn children_with_parent_edge(
        &self,
        jwt: &str,
        child_ids: &[String],
    ) -> Result<std::collections::HashSet<String>> {
        // A list naming a chat (or anything the gate withholds) is refused whole.
        for id in child_ids {
            self.permit_id(id).await?;
        }
        const BATCH: usize = 100;
        let mut found = std::collections::HashSet::new();
        for chunk in child_ids.chunks(BATCH) {
            let resp = self
                .auth(
                    self.http
                        .get(table_url(&self.config.base_url, "relationships")),
                    jwt,
                )
                .query(&[
                    (
                        "out_node".to_string(),
                        crate::postgrest_filter::in_filter(chunk),
                    ),
                    ("relationship_type".to_string(), "eq.has_child".to_string()),
                    ("select".to_string(), "out_node".to_string()),
                ])
                .header("Accept-Profile", &self.config.schema)
                .send()
                .await
                .context("children_with_parent_edge request")?;
            let status = resp.status().as_u16();
            let body = resp.text().await.unwrap_or_default();
            if !(200..300).contains(&status) {
                bail!("PostgREST children_with_parent_edge failed: HTTP {status}: {body}");
            }
            let rows: Vec<Value> =
                serde_json::from_str(&body).context("decode children_with_parent_edge response")?;
            found.extend(
                rows.iter()
                    .filter_map(|r| r.get("out_node").and_then(Value::as_str))
                    .map(str::to_string),
            );
        }
        Ok(found)
    }

    /// Count how many of `ids` exist in the cloud `nodes` table (RLS-gated). Scoped
    /// to the given ids so unrelated pre-existing rows can't mask a dropped node (a
    /// plain `count(*)` would). Queries in batches (PostgREST
    /// `id=in.(…)` + `select=count`) to bound URL length.
    pub async fn count_present(&self, jwt: &str, ids: &[String]) -> Result<usize> {
        // The caller passes the ids it pushed, so a chat is not in the list; a
        // list that does name one is refused whole rather than partly asked about.
        for id in ids {
            self.permit_id(id).await?;
        }
        const BATCH: usize = 100;
        let mut found = 0usize;
        for chunk in ids.chunks(BATCH) {
            let in_list = crate::postgrest_filter::in_filter(chunk);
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

    /// Which of `ids` the cloud holds as deleted (soft-delete tombstones), asked in
    /// batches of 100 with `id=in.(…)&is_deleted=eq.true`. An id the cloud does not
    /// have, holds live, or hides from the caller is not in the answer.
    pub async fn deleted_node_ids(&self, jwt: &str, ids: &[String]) -> Result<HashSet<String>> {
        // An id the gate withholds (a chat, a built-in item) or cannot classify yet is
        // not asked about.
        let mut asked: Vec<String> = Vec::new();
        for id in ids {
            match self.permit_id(id).await {
                Ok(()) => asked.push(id.clone()),
                Err(e) if mention_refusal(&e).is_some() => {}
                Err(e) => return Err(e),
            }
        }
        let mut deleted = HashSet::new();
        for chunk in asked.chunks(EDGE_DELETE_BATCH) {
            let resp = self
                .auth(
                    self.http.get(table_url(&self.config.base_url, "nodes")),
                    jwt,
                )
                .query(&[
                    ("id".to_string(), crate::postgrest_filter::in_filter(chunk)),
                    ("is_deleted".to_string(), "eq.true".to_string()),
                    ("select".to_string(), "id".to_string()),
                ])
                .header("Accept-Profile", &self.config.schema)
                .send()
                .await
                .context("deleted_node_ids request")?;
            let status = resp.status().as_u16();
            let body = resp.text().await.unwrap_or_default();
            if !(200..300).contains(&status) {
                bail!("PostgREST deleted_node_ids failed: HTTP {status}: {body}");
            }
            let rows: Vec<Value> = serde_json::from_str(&body).unwrap_or_default();
            deleted.extend(
                rows.iter()
                    .filter_map(|r| r.get("id").and_then(Value::as_str).map(str::to_string)),
            );
        }
        Ok(deleted)
    }

    /// DELETE the relationship rows `edges` (`(id, in_node, out_node)`) by id, one
    /// request per [`EDGE_DELETE_BATCH`] (`id=in.(…)`). Each edge passes the same gate
    /// as [`Self::delete_relationship`]: one that is withheld is skipped for good, one that
    /// cannot be classified yet (or whose workspace is not typed yet) is skipped and
    /// counted in `held`, any other gate failure is returned. The first failed request
    /// stops the rest. `answered` holds the ids whose request was answered: the row is
    /// gone afterwards whether or not it removed one.
    pub async fn delete_relationships_batch(
        &self,
        jwt: &str,
        edges: &[(String, String, String)],
    ) -> Result<EdgeBatchDelete> {
        let mut permitted: Vec<&(String, String, String)> = Vec::new();
        let mut held = 0;
        for edge in edges {
            match self.permit_edge(&edge.1, &edge.2).await {
                Ok(()) => permitted.push(edge),
                Err(e) => match mention_refusal(&e) {
                    Some(MentionRefusal::Held) => held += 1,
                    Some(MentionRefusal::Settled) => {}
                    None => return Err(e),
                },
            }
        }
        let mut answered = Vec::new();
        for chunk in permitted.chunks(EDGE_DELETE_BATCH) {
            let ids: Vec<String> = chunk.iter().map(|e| e.0.clone()).collect();
            let resp = self
                .auth(
                    self.http
                        .delete(table_url(&self.config.base_url, "relationships")),
                    jwt,
                )
                .query(&[("id", crate::postgrest_filter::in_filter(&ids))])
                .header("Content-Profile", &self.config.schema)
                .header("Accept-Profile", &self.config.schema)
                .header("Prefer", "return=representation")
                .send()
                .await
                .context("DELETE relationships request (batch)")?;
            let status = resp.status().as_u16();
            let body = resp.text().await.unwrap_or_default();
            classify_mutation(status, &body, 0)?;
            answered.extend(ids);
        }
        Ok(EdgeBatchDelete { answered, held })
    }
}

/// What [`PostgrestWriter::delete_relationships_batch`] did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct EdgeBatchDelete {
    /// The ids whose request was answered.
    pub answered: Vec<String>,
    /// How many edges were skipped because their gate could not answer yet. They are not
    /// final: the caller asks again later.
    pub held: usize,
}

/// The most relationship ids one batched delete (or node-id read) names.
pub const EDGE_DELETE_BATCH: usize = 100;

/// The replicated content columns of a cloud `nodes` row (see
/// [`PostgrestWriter::probe_node_with_content`]).
#[derive(Debug, Clone, PartialEq)]
pub struct CloudNodeBody {
    pub content: String,
    pub properties: Value,
    pub node_type: String,
    pub lifecycle_status: String,
}

/// The cloud-side fields the [`ConflictResolver`](crate::conflict::ConflictResolver)
/// needs to resolve an OCC miss: version + `modified_at` (LWW) + parent (structural).
#[derive(Debug, Clone)]
pub struct CloudNodeProbe {
    /// The row's replicated content columns, present only for a probe made with
    /// [`PostgrestWriter::probe_node_with_content`].
    pub body: Option<CloudNodeBody>,
    pub version: i64,
    pub modified_at: DateTime<Utc>,
    /// `true` when the cloud row is a soft-delete tombstone (ADR-042). Drives the
    /// `DeleteConflict` classification so a concurrent local edit loses to the
    /// delete instead of re-creating the node.
    pub is_deleted: bool,
    pub parent_id: Option<String>,
    /// The parent `has_child` edge's own `created_at` — not the parent or
    /// child node's — so the connect-heal sweep can tell "this device moved
    /// the node" apart from "a peer moved it" on the `NoConflict` branch,
    /// where a move never bumps `nodes.version` and `parent_id` alone cannot
    /// disambiguate direction. `None` when the row has no parent edge (root)
    /// or the edge's `created_at` was missing/unparseable — deliberately NOT
    /// defaulted to the epoch (unlike `modified_at` above): an epoch fallback
    /// here would make the local edge look unconditionally newer and bias the
    /// sweep toward deleting a peer's real edge on nothing more than a parse
    /// failure. Treat `None` as "no evidence, leave it alone".
    ///
    /// This is when the cloud RECEIVED the edge; a move pushed long after it was made has
    /// the move's own time in [`Self::parent_edge_moved_at`], which decides a move
    /// comparison (see [`Self::parent_edge_time`]).
    ///
    /// `created_at`, not `modified_at`: the `relationships` table has no
    /// `modified_at` column (confirmed against `nodespace-cloud`'s tenant
    /// schema — only `id, in_node, out_node, relationship_type, properties,
    /// version, sync_seq, created_at`), so selecting one 400s the whole probe.
    /// `created_at` is a real, populated (Postgres `DEFAULT now()`) column, and
    /// the cleaner signal regardless: the edge id is a deterministic hash of
    /// `(in_node, out_node, relationship_type)`
    /// (`crate::push::supabase::edge_id`), so a genuine reparent always lands
    /// as a brand-new row (a different `in_node` hashes to a different id)
    /// while a same-parent reorder hits the SAME row through
    /// `insert_relationship`'s write over the row it finds there, which only
    /// touches the columns the client actually sends (`properties`) —
    /// `created_at` is never in that payload, so a reorder never moves it. This
    /// is a Postgres-assigned server timestamp (immune to a writer's own clock
    /// skew), unlike the client-set `modified_at` the top-level `nodes` row
    /// carries.
    pub parent_edge_created_at: Option<DateTime<Utc>>,
    /// When the device that wrote the parent edge made the move (`properties.moved_at`,
    /// that device's clock), when it recorded one. A move pushed long after it was made
    /// (the device was offline) has a `created_at` that is only its arrival time; this is
    /// the move's own. See [`Self::parent_edge_time`].
    pub parent_edge_moved_at: Option<DateTime<Utc>>,
    /// The parent `has_child` edge's own `sync_seq` — the row's write-generation
    /// counter, bumped by a `relationships_sync_seq` `BEFORE INSERT OR UPDATE`
    /// trigger on EVERY write to the row, including an ordinary same-edge UPSERT
    /// re-affirmation (`insert_relationship`'s write over the row it finds
    /// there) that leaves `created_at` untouched. `None` under the same conditions as
    /// `parent_edge_created_at` (no parent edge, or a missing/unparseable
    /// value) — never defaulted, for the same reason: a caller using this as a
    /// compare-and-delete guard
    /// (`PostgrestWriter::delete_relationship_if_sync_seq`, via
    /// `crate::push::supabase::repush_parent_move`) must decline to delete
    /// rather than guess when it has no snapshot to guard against a race.
    pub parent_edge_sync_seq: Option<i64>,
}

impl CloudNodeProbe {
    /// How old the cloud's parent edge is, for comparing against a move made on
    /// another device: when its writer made the move if it said so, else when the
    /// cloud wrote the edge. `None` = no evidence.
    pub fn parent_edge_time(&self) -> Option<DateTime<Utc>> {
        earlier_of_move_and_arrival(self.parent_edge_moved_at, self.parent_edge_created_at)
    }
}

/// The time of an edge for a move comparison: when its writer says the move was made, but
/// never later than the cloud received it (a move cannot arrive before it is made, so a
/// later claim is a clock running ahead and is held to the arrival), else the arrival.
pub fn earlier_of_move_and_arrival(
    moved_at: Option<DateTime<Utc>>,
    created_at: Option<DateTime<Utc>>,
) -> Option<DateTime<Utc>> {
    match (moved_at, created_at) {
        (Some(moved), Some(arrived)) => Some(moved.min(arrived)),
        (moved, arrived) => moved.or(arrived),
    }
}

/// The time a pushed `has_child` edge says its move was made, read from its
/// `properties` (`moved_at`, RFC 3339). `None` when absent or unreadable.
pub fn edge_moved_at(properties: &Value) -> Option<DateTime<Utc>> {
    properties
        .get("moved_at")
        .and_then(Value::as_str)
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.with_timezone(&Utc))
}

/// The key a `has_child` edge's `properties` carry the writing device's name under (see
/// `SyncStateData::device_id`). The cloud stores `properties` as it is sent, and a device
/// reads only the keys it knows (`order`, `moved_at`), so a build that does not know this
/// one applies the edge as before.
pub const EDGE_ORIGIN_KEY: &str = "origin";

/// The device that wrote a `has_child` edge, read from its `properties`. `None` for an
/// edge written by a build that names none.
pub fn edge_origin(properties: &Value) -> Option<&str> {
    properties
        .get(EDGE_ORIGIN_KEY)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
}

/// This device's name for the links it writes, from the sync state (made on first use).
/// `None` when there is no state or it could not be saved: the link is then sent without
/// one and every device applies it as it did before.
pub async fn own_edge_origin(
    state: Option<&Arc<Mutex<crate::state::SyncStateManager>>>,
) -> Option<String> {
    state?.lock().await.device_id()
}

/// Parse a `probe_node` embedded-select response body into a [`CloudNodeProbe`].
///
/// The request embeds the parent `has_child` edge, so each node row carries a
/// `relationships` array holding at most one `{ "in_node": <parent> }` object. An
/// empty body (`[]`) ⇒ the row is absent (hard-deleted on cloud or RLS-hidden) ⇒
/// `Ok(None)`. Extracted as a free function so the deserialization boundary can be
/// unit-tested without a live tenant. Produces the same [`CloudNodeProbe`] the two
/// separate reads produced for a given DB state.
fn parse_probe_response(body: &str) -> Result<Option<CloudNodeProbe>> {
    let rows: Vec<Value> = serde_json::from_str(body).unwrap_or_default();
    let Some(row) = rows.first() else {
        return Ok(None);
    };
    let version = row
        .get("version")
        .and_then(Value::as_i64)
        .context("probe row missing version")?;
    // Fall back to the epoch (oldest) on a missing/unparseable timestamp, so
    // an unreadable cloud time degrades to local-wins rather than surprising
    // the user by journaling their edit.
    let modified_at = row
        .get("modified_at")
        .and_then(Value::as_str)
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.with_timezone(&Utc))
        .unwrap_or(DateTime::<Utc>::UNIX_EPOCH);
    // Soft-delete tombstone (ADR-042). A `true` here routes the push conflict
    // to `DeleteConflict` (cloud-delete wins) so a concurrent local edit does
    // NOT resurrect the node by re-pushing onto the tombstone row.
    let is_deleted = row
        .get("is_deleted")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    // Parent = the `in_node` of the incoming `has_child` edge (this node is the
    // edge's `out_node`/child). The embed is already filtered to `has_child` and
    // capped at one row, so the first element is the sole parent (None ⇒ root).
    let parent_edge = row
        .get("relationships")
        .and_then(Value::as_array)
        .and_then(|edges| edges.first());
    let parent_id = parent_edge
        .and_then(|edge| edge.get("in_node"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    // No epoch fallback here — see the field doc on `parent_edge_created_at`.
    // A missing/unparseable edge timestamp must read as "no evidence", not
    // as "infinitely old", so it never falsely wins a comparison it should
    // decline.
    let parent_edge_created_at = parent_edge
        .and_then(|edge| edge.get("created_at"))
        .and_then(Value::as_str)
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.with_timezone(&Utc));
    let parent_edge_moved_at = parent_edge
        .and_then(|edge| edge.get("properties"))
        .and_then(edge_moved_at);
    // Same "no evidence, never guess" posture as `parent_edge_created_at` —
    // see the field doc on `parent_edge_sync_seq`.
    let parent_edge_sync_seq = parent_edge
        .and_then(|edge| edge.get("sync_seq"))
        .and_then(Value::as_i64);
    // Only a probe that asked for the content columns carries them; a row missing
    // any one of them is treated as "no evidence" (None), never as an empty value.
    let body = (|| {
        Some(CloudNodeBody {
            content: row.get("content")?.as_str()?.to_owned(),
            properties: row.get("properties")?.clone(),
            node_type: row.get("node_type")?.as_str()?.to_owned(),
            lifecycle_status: row.get("lifecycle_status")?.as_str()?.to_owned(),
        })
    })();
    Ok(Some(CloudNodeProbe {
        body,
        version,
        modified_at,
        is_deleted,
        parent_id,
        parent_edge_created_at,
        parent_edge_moved_at,
        parent_edge_sync_seq,
    }))
}

/// One live `has_child` edge into a child, as returned by
/// [`PostgrestWriter::parent_edges`].
#[derive(Debug, Clone, PartialEq)]
pub struct ParentEdge {
    pub in_node: String,
    /// The edge row's `created_at` — see `CloudNodeProbe::parent_edge_created_at`
    /// for why this column (not the nonexistent `relationships.modified_at`) is
    /// the evidence source. `None` on a missing/unparseable value — deliberately
    /// not defaulted to the epoch: an epoch fallback would make the edge look
    /// infinitely old and bias a structural LWW comparison toward deleting it on
    /// nothing more than a parse failure.
    ///
    /// This is the DECISION signal only (is this edge stale enough to retire) —
    /// it is deliberately stable across a same-parent reorder UPSERT. It must
    /// NOT be used to guard the DELETE itself; see `sync_seq` below.
    pub created_at: Option<DateTime<Utc>>,
    /// When the writing device made the move (`properties.moved_at`), when it said so.
    pub moved_at: Option<DateTime<Utc>>,
    /// The edge row's `sync_seq` — its write-generation counter, bumped by ANY
    /// write to the row (a `relationships_sync_seq` `BEFORE INSERT OR UPDATE`
    /// trigger), including an ordinary same-edge UPSERT re-affirmation that
    /// leaves `created_at` untouched. This is the GUARD signal: a row whose
    /// `sync_seq` is missing or unparseable carries no safe value to
    /// compare-and-delete against, so — unlike `created_at` — a row without one
    /// is dropped entirely by the parser rather than kept with a `None` here;
    /// see [`parse_parent_edges_response`]. Pass this (never `created_at`) to
    /// [`PostgrestWriter::delete_relationship_if_sync_seq`].
    pub sync_seq: i64,
    /// The sibling `order` the edge carries in its `properties`; `None` when absent.
    pub order: Option<f64>,
}

impl ParentEdge {
    /// How old the edge is for a move comparison: its writer's own move time if it
    /// said so, else when the cloud wrote it.
    pub fn at(&self) -> Option<DateTime<Utc>> {
        earlier_of_move_and_arrival(self.moved_at, self.created_at)
    }
}

/// Parse a `parent_edges` response body — a plain (un-embedded) `relationships`
/// select — into the full set of live `has_child` edges it returned. A malformed
/// INDIVIDUAL row is skipped rather than failing the whole batch: the caller
/// only ever acts on rows it has real (parseable) endpoint data for. The
/// top-level body itself, unlike `parse_probe_response`'s (where an absent/
/// malformed body legitimately means "the node row is gone or unreadable"), has
/// no such legitimate-empty reading of a parse failure — an empty list here
/// only ever means "genuinely no edges", so a body that fails to parse at all
/// surfaces as an `Err` instead of silently degrading to `vec![]`: swallowing it
/// would silently disable the edge-delete backstop for this child with no
/// diagnostic trail, rather than the caller's existing "probe failed" warn log.
///
/// Unlike `created_at` (optional evidence — missing just means "decline the
/// retire decision"), a row with a missing or unparseable `sync_seq` is
/// skipped entirely, the same as a row missing `in_node`: `sync_seq` is the
/// delete's compare-and-delete guard, and a row this caller might later decide
/// to retire must carry a real value to guard that delete with, or it is not
/// safe to act on at all.
fn parse_parent_edges_response(body: &str) -> Result<Vec<ParentEdge>> {
    let rows: Vec<Value> =
        serde_json::from_str(body).context("parse parent_edges response body")?;
    Ok(rows
        .into_iter()
        .filter_map(|row| {
            let in_node = row.get("in_node")?.as_str()?.to_owned();
            let sync_seq = match row.get("sync_seq").and_then(Value::as_i64) {
                Some(v) => v,
                None => {
                    // Not expected in practice — the column is `NOT NULL DEFAULT
                    // 0` and the select always names it — but logged, unlike a
                    // row missing `in_node` entirely: a `sync_seq`-less row is a
                    // real edge this caller might otherwise have retired, so its
                    // silent disappearance from the backstop is worth a trail if
                    // the schema assumption above is ever wrong.
                    warn!(
                        parent = %in_node,
                        "parent_edges: row has no usable sync_seq — dropping it \
                         from the stale-edge candidate set entirely (no safe \
                         value to guard a compare-and-delete with)"
                    );
                    return None;
                }
            };
            let created_at = row
                .get("created_at")
                .and_then(Value::as_str)
                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                .map(|d| d.with_timezone(&Utc));
            let order = row
                .get("properties")
                .and_then(|p| p.get("order"))
                .and_then(Value::as_f64);
            let moved_at = row.get("properties").and_then(edge_moved_at);
            Some(ParentEdge {
                in_node,
                created_at,
                moved_at,
                sync_seq,
                order,
            })
        })
        .collect())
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

    /// Every tier the tenant schema accepts maps to itself; no key is no tier;
    /// anything else is refused rather than read as "no tier".
    #[test]
    fn member_permission_reads_exactly_the_cloud_tiers() {
        for (raw, tier) in [
            ("readOnly", MemberPermission::ReadOnly),
            ("modify", MemberPermission::Modify),
            ("admin", MemberPermission::Admin),
        ] {
            let got = MemberPermission::from_edge_properties(&json!({ "permission": raw }))
                .unwrap()
                .unwrap();
            assert_eq!(got, tier);
            assert_eq!(got.as_str(), raw);
        }
        assert_eq!(
            MemberPermission::from_edge_properties(&json!({ "order": 1.0 })).unwrap(),
            None
        );
        for bad in [json!(null), json!("Admin"), json!("owner"), json!(1)] {
            assert!(
                MemberPermission::from_edge_properties(&json!({ "permission": bad })).is_err(),
                "{bad} must be refused"
            );
        }
    }

    /// The tier is read at the Sync path (`properties.sync.permission`) first, then at the
    /// top-level key, as the cloud's `edge_permission` does: the Sync path wins when both are
    /// present and differ; a Sync path that is not an object reads as absent; a Sync-path tier
    /// that is present but unreadable is refused even when the top-level key is fine.
    #[test]
    fn member_permission_reads_the_sync_path_first_then_the_top_level_key() {
        let tier = |props: serde_json::Value| MemberPermission::from_edge_properties(&props);
        assert_eq!(
            tier(json!({ "sync": { "permission": "admin" } })).unwrap(),
            Some(MemberPermission::Admin),
            "the Sync path alone"
        );
        assert_eq!(
            tier(json!({ "permission": "readOnly" })).unwrap(),
            Some(MemberPermission::ReadOnly),
            "the top-level key alone"
        );
        assert_eq!(
            tier(json!({ "permission": "modify", "sync": { "permission": "readOnly" } })).unwrap(),
            Some(MemberPermission::ReadOnly),
            "the Sync path wins when the two differ"
        );
        for not_an_object in [json!("x"), json!(null), json!(3), json!([1])] {
            assert_eq!(
                tier(json!({ "permission": "admin", "sync": not_an_object })).unwrap(),
                Some(MemberPermission::Admin),
                "a Sync entry that is no object is absent"
            );
        }
        assert_eq!(
            tier(json!({ "sync": { "other": 1 }, "order": 1.0 })).unwrap(),
            None,
            "no tier at either path"
        );
        for bad in [json!(null), json!("Admin"), json!("owner"), json!(1)] {
            assert!(
                tier(json!({ "permission": "admin", "sync": { "permission": bad } })).is_err(),
                "a Sync-path tier {bad} is refused, not skipped for the top-level key"
            );
        }
    }

    #[test]
    fn require_id_rejects_missing_or_empty() {
        assert_eq!(require_id(&json!({"id": "abc", "x": 1})).unwrap(), "abc");
        assert!(require_id(&json!({"x": 1})).is_err());
        assert!(require_id(&json!({"id": ""})).is_err());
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
    fn probe_response_extracts_fields_and_parent() {
        // A node with a parent: the embedded `relationships` array carries the
        // parent edge's `in_node`, its own `created_at`, and its own `sync_seq`.
        let body = json!([{
            "version": 3,
            "modified_at": "2026-07-28T12:34:56+00:00",
            "is_deleted": false,
            "relationships": [{ "in_node": "parent-abc", "created_at": "2026-07-20T00:00:00+00:00", "sync_seq": 42 }],
        }])
        .to_string();
        let probe = parse_probe_response(&body).unwrap().unwrap();
        assert_eq!(probe.version, 3);
        assert!(!probe.is_deleted);
        assert_eq!(probe.parent_id.as_deref(), Some("parent-abc"));
        assert_eq!(
            probe.modified_at,
            DateTime::parse_from_rfc3339("2026-07-28T12:34:56+00:00")
                .unwrap()
                .with_timezone(&Utc)
        );
        assert_eq!(
            probe.parent_edge_created_at,
            Some(
                DateTime::parse_from_rfc3339("2026-07-20T00:00:00+00:00")
                    .unwrap()
                    .with_timezone(&Utc)
            )
        );
        assert_eq!(probe.parent_edge_sync_seq, Some(42));
    }

    /// A move cannot arrive before it was made: a move time later than the cloud's own
    /// receipt time is a clock running ahead and is held to the receipt time, so such a
    /// device cannot out-vote later moves until real time catches up.
    #[test]
    fn a_move_time_later_than_its_arrival_is_held_to_the_arrival() {
        let ts = |s: &str| DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc);
        let early = Some(ts("2026-07-20T00:00:00+00:00"));
        let late = Some(ts("2026-07-28T00:00:00+00:00"));
        assert_eq!(earlier_of_move_and_arrival(early, late), early);
        assert_eq!(earlier_of_move_and_arrival(late, early), early);
        assert_eq!(earlier_of_move_and_arrival(None, late), late);
        assert_eq!(earlier_of_move_and_arrival(early, None), early);
        assert_eq!(earlier_of_move_and_arrival(None, None), None);
    }

    /// The move time an edge says (`properties.moved_at`) wins over the time the cloud
    /// wrote it, in the probe and in the parent-edge list alike; absent or unreadable
    /// it falls back to the cloud's write time.
    #[test]
    fn a_pushed_move_time_is_the_edge_time_when_present() {
        let probe = parse_probe_response(
            &json!([{
                "version": 1, "modified_at": "2026-07-20T00:00:00+00:00", "is_deleted": false,
                "relationships": [{
                    "in_node": "p", "created_at": "2026-07-28T00:00:00+00:00", "sync_seq": 3,
                    "properties": { "moved_at": "2026-07-21T00:00:00+00:00" }
                }]
            }])
            .to_string(),
        )
        .unwrap()
        .unwrap();
        let ts = |s: &str| DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc);
        assert_eq!(
            probe.parent_edge_time(),
            Some(ts("2026-07-21T00:00:00+00:00"))
        );
        assert_eq!(
            probe.parent_edge_created_at,
            Some(ts("2026-07-28T00:00:00+00:00"))
        );

        let edges = parse_parent_edges_response(
            &json!([
                { "in_node": "p1", "created_at": "2026-07-28T00:00:00+00:00", "sync_seq": 1,
                  "properties": { "moved_at": "2026-07-21T00:00:00+00:00" } },
                { "in_node": "p2", "created_at": "2026-07-28T00:00:00+00:00", "sync_seq": 2,
                  "properties": { "moved_at": "garbage" } },
                { "in_node": "p3", "created_at": "2026-07-28T00:00:00+00:00", "sync_seq": 3 },
            ])
            .to_string(),
        )
        .unwrap();
        assert_eq!(edges[0].at(), Some(ts("2026-07-21T00:00:00+00:00")));
        assert_eq!(edges[1].at(), Some(ts("2026-07-28T00:00:00+00:00")));
        assert_eq!(edges[2].at(), Some(ts("2026-07-28T00:00:00+00:00")));
    }

    #[test]
    fn probe_response_edge_with_missing_created_at_yields_no_evidence() {
        // The parent edge is present (in_node) but its own created_at is absent
        // from the payload — must NOT fall back to the epoch (that would make the
        // edge look infinitely old and bias a structural LWW comparison).
        let body = json!([{
            "version": 3,
            "modified_at": "2026-07-28T12:34:56+00:00",
            "is_deleted": false,
            "relationships": [{ "in_node": "parent-abc", "sync_seq": 7 }],
        }])
        .to_string();
        let probe = parse_probe_response(&body).unwrap().unwrap();
        assert_eq!(probe.parent_id.as_deref(), Some("parent-abc"));
        assert_eq!(probe.parent_edge_created_at, None);
        assert_eq!(probe.parent_edge_sync_seq, Some(7));
    }

    #[test]
    fn probe_response_edge_with_unparseable_created_at_yields_no_evidence() {
        let body = json!([{
            "version": 3,
            "modified_at": "2026-07-28T12:34:56+00:00",
            "is_deleted": false,
            "relationships": [{ "in_node": "parent-abc", "created_at": "garbage", "sync_seq": 7 }],
        }])
        .to_string();
        let probe = parse_probe_response(&body).unwrap().unwrap();
        assert_eq!(probe.parent_id.as_deref(), Some("parent-abc"));
        assert_eq!(probe.parent_edge_created_at, None);
    }

    #[test]
    fn probe_response_edge_with_missing_sync_seq_yields_no_guard_evidence() {
        // Symmetric case to the created_at tests above: `sync_seq` absent from
        // the payload must NOT be defaulted to anything — a caller relying on it
        // to guard a delete (`repush_parent_move`) must see `None` and decline,
        // never a value that could accidentally match (or fail to match) a real
        // row.
        let body = json!([{
            "version": 3,
            "modified_at": "2026-07-28T12:34:56+00:00",
            "is_deleted": false,
            "relationships": [{ "in_node": "parent-abc", "created_at": "2026-07-20T00:00:00+00:00" }],
        }])
        .to_string();
        let probe = parse_probe_response(&body).unwrap().unwrap();
        assert_eq!(probe.parent_id.as_deref(), Some("parent-abc"));
        assert_eq!(probe.parent_edge_sync_seq, None);
    }

    #[test]
    fn probe_response_root_node_has_no_parent() {
        // A root node: the has_child embed is empty, so there is no parent.
        let body = json!([{
            "version": 1,
            "modified_at": "2026-07-28T00:00:00+00:00",
            "is_deleted": false,
            "relationships": [],
        }])
        .to_string();
        let probe = parse_probe_response(&body).unwrap().unwrap();
        assert_eq!(probe.version, 1);
        assert_eq!(probe.parent_id, None);
    }

    #[test]
    fn probe_response_deleted_tombstone_sets_is_deleted() {
        let body = json!([{
            "version": 5,
            "modified_at": "2026-07-28T00:00:00+00:00",
            "is_deleted": true,
            "relationships": [],
        }])
        .to_string();
        let probe = parse_probe_response(&body).unwrap().unwrap();
        assert!(probe.is_deleted);
        assert_eq!(probe.parent_id, None);
    }

    #[test]
    fn probe_response_absent_row_is_none() {
        // Empty PostgREST result set ⇒ the row is absent (hard-deleted or RLS-hidden).
        assert!(parse_probe_response("[]").unwrap().is_none());
    }

    #[test]
    fn probe_response_missing_version_errors() {
        let body = json!([{
            "modified_at": "2026-07-28T00:00:00+00:00",
            "is_deleted": false,
            "relationships": [],
        }])
        .to_string();
        assert!(parse_probe_response(&body).is_err());
    }

    #[test]
    fn probe_response_unparseable_timestamp_falls_back_to_epoch() {
        // A missing/garbled `modified_at` degrades to the epoch (local-wins) rather
        // than journaling the edit.
        let body = json!([{
            "version": 2,
            "modified_at": "not-a-timestamp",
            "is_deleted": false,
            "relationships": [{ "in_node": "p1" }],
        }])
        .to_string();
        let probe = parse_probe_response(&body).unwrap().unwrap();
        assert_eq!(probe.modified_at, DateTime::<Utc>::UNIX_EPOCH);
        assert_eq!(probe.parent_id.as_deref(), Some("p1"));
    }

    #[test]
    fn probe_response_absent_relationships_key_yields_no_parent() {
        // Defensive: if the embed key is missing entirely (not just empty), parent
        // extraction degrades to None instead of erroring.
        let body = json!([{
            "version": 4,
            "modified_at": "2026-07-28T00:00:00+00:00",
            "is_deleted": false,
        }])
        .to_string();
        let probe = parse_probe_response(&body).unwrap().unwrap();
        assert_eq!(probe.parent_id, None);
    }

    #[test]
    fn parent_edges_response_extracts_every_row() {
        // The whole point of this endpoint vs. probe_node's embed: it must not
        // stop at one row when a duplicate has_child edge already exists.
        let body = json!([
            { "in_node": "p1", "created_at": "2026-07-20T00:00:00+00:00", "sync_seq": 10 },
            { "in_node": "p2", "created_at": "2026-07-28T00:00:00+00:00", "sync_seq": 11 },
        ])
        .to_string();
        let edges = parse_parent_edges_response(&body).unwrap();
        assert_eq!(edges.len(), 2);
        assert_eq!(edges[0].in_node, "p1");
        assert_eq!(
            edges[0].created_at,
            Some(
                DateTime::parse_from_rfc3339("2026-07-20T00:00:00+00:00")
                    .unwrap()
                    .with_timezone(&Utc)
            )
        );
        assert_eq!(edges[0].sync_seq, 10);
        assert_eq!(edges[1].in_node, "p2");
        assert_eq!(edges[1].sync_seq, 11);
    }

    #[test]
    fn parent_edges_response_empty_body_yields_empty_vec() {
        assert_eq!(parse_parent_edges_response("[]").unwrap(), vec![]);
    }

    #[test]
    fn parent_edges_response_malformed_body_errors_rather_than_silently_empty() {
        // Unlike an empty array (a real "no edges" answer), a body that fails to
        // parse at all must surface as an error — silently treating it as
        // "no stale edges" would disable the backstop for this child with no
        // diagnostic trail at all.
        assert!(parse_parent_edges_response("not json").is_err());
    }

    #[test]
    fn parent_edges_response_missing_created_at_yields_no_evidence() {
        let body = json!([{ "in_node": "p1", "sync_seq": 1 }]).to_string();
        let edges = parse_parent_edges_response(&body).unwrap();
        assert_eq!(edges.len(), 1);
        assert_eq!(edges[0].created_at, None);
    }

    #[test]
    fn parent_edges_response_unparseable_created_at_yields_no_evidence() {
        let body = json!([{ "in_node": "p1", "created_at": "garbage", "sync_seq": 1 }]).to_string();
        let edges = parse_parent_edges_response(&body).unwrap();
        assert_eq!(edges[0].created_at, None);
    }

    #[test]
    fn parent_edges_response_row_missing_in_node_is_skipped() {
        // Defensive: a malformed row (no in_node at all) never becomes a
        // "delete this edge" candidate with a bogus empty parent id.
        let body = json!([
            { "created_at": "2026-07-20T00:00:00+00:00", "sync_seq": 1 },
            { "in_node": "p1", "created_at": "2026-07-28T00:00:00+00:00", "sync_seq": 2 },
        ])
        .to_string();
        let edges = parse_parent_edges_response(&body).unwrap();
        assert_eq!(edges.len(), 1);
        assert_eq!(edges[0].in_node, "p1");
    }

    #[test]
    fn parent_edges_response_row_missing_sync_seq_is_skipped() {
        // A row with no usable `sync_seq` carries nothing a caller could safely
        // guard a delete with, so — unlike a missing `created_at` (which just
        // means "decline the retire decision") — it must not become a
        // "delete this edge" candidate at all: it is dropped the same way a row
        // missing `in_node` is.
        let body = json!([
            { "in_node": "p1", "created_at": "2026-07-20T00:00:00+00:00" },
            { "in_node": "p2", "created_at": "2026-07-28T00:00:00+00:00", "sync_seq": "not-a-number" },
            { "in_node": "p3", "created_at": "2026-07-29T00:00:00+00:00", "sync_seq": 3 },
        ])
        .to_string();
        let edges = parse_parent_edges_response(&body).unwrap();
        assert_eq!(edges.len(), 1);
        assert_eq!(edges[0].in_node, "p3");
        assert_eq!(edges[0].sync_seq, 3);
    }

    #[test]
    fn parent_edges_response_reads_the_sibling_order() {
        let body = json!([
            { "in_node": "p1", "sync_seq": 1, "properties": { "order": 2.5 } },
            { "in_node": "p2", "sync_seq": 2, "properties": {} },
            { "in_node": "p3", "sync_seq": 3 },
        ])
        .to_string();
        let edges = parse_parent_edges_response(&body).unwrap();
        assert_eq!(
            edges.iter().map(|e| e.order).collect::<Vec<_>>(),
            vec![Some(2.5), None, None]
        );
    }

    #[test]
    fn probe_response_carries_the_content_columns_only_when_all_are_present() {
        let full = json!([{
            "version": 3, "modified_at": "2026-07-20T00:00:00+00:00", "is_deleted": false,
            "content": "text", "properties": {"k": 1}, "node_type": "text",
            "lifecycle_status": "active", "relationships": [],
        }])
        .to_string();
        let probe = parse_probe_response(&full).unwrap().unwrap();
        assert_eq!(
            probe.body,
            Some(CloudNodeBody {
                content: "text".into(),
                properties: json!({"k": 1}),
                node_type: "text".into(),
                lifecycle_status: "active".into(),
            })
        );
        // A plain probe (metadata only), or a row missing one column: no evidence.
        let plain = json!([{ "version": 3, "relationships": [] }]).to_string();
        assert!(parse_probe_response(&plain)
            .unwrap()
            .unwrap()
            .body
            .is_none());
        let partial = json!([{ "version": 3, "content": "text", "relationships": [] }]).to_string();
        assert!(parse_probe_response(&partial)
            .unwrap()
            .unwrap()
            .body
            .is_none());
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
    fn policy_refusal_covers_the_rls_text_and_the_marker_but_not_a_missed_grant() {
        assert!(is_policy_refusal(
            r#"{"code":"42501","message":"new row violates row-level security policy for table \"nodes\""}"#
        ));
        // The tenant database's refusals carry the marker whatever their wording.
        for text in [
            "not authorized to add nodes to collection c0000000-0000-0000-0000-000000000001",
            "not authorized to add a person to collection c1",
            "not authorized to insert a person node via insert_node_with_member_of",
            "any other wording a later migration chooses",
        ] {
            assert!(
                is_policy_refusal(&format!(
                    r#"{{"code":"42501","message":"{text}","details":null,"hint":"access_refused"}}"#
                )),
                "{text}"
            );
        }
        // The message alone is no longer read: the same wording without the marker is not a refusal.
        assert!(!is_policy_refusal(
            r#"{"code":"42501","message":"not authorized to add nodes to collection c1","hint":null}"#
        ));
        assert!(!is_policy_refusal(
            r#"{"code":"42501","message":"permission denied for function insert_node_with_member_of"}"#
        ));
        assert!(!is_policy_refusal(
            r#"{"code":"42501","message":"permission denied for schema tenant_x"}"#
        ));
        // A different hint is not the marker; a hint that is not a string is not either.
        assert!(!is_policy_refusal(
            r#"{"code":"42501","message":"x","hint":"Perhaps you meant something else"}"#
        ));
        assert!(!is_policy_refusal(
            r#"{"code":"42501","hint":["access_refused"]}"#
        ));
        assert!(!is_policy_refusal("42501 access_refused"));
    }

    /// The refusal of a private collection's owner rule carries its own hint, which is a
    /// refusal of the caller's standing just like the access marker: a node insert it
    /// turns away is a policy refusal (dropped and journaled), not a missed grant (retried).
    #[test]
    fn the_owner_rule_hint_is_a_policy_refusal_like_the_marker() {
        let body = |hint: &str| {
            format!(
                r#"{{"code":"42501","message":"the owner of a private collection must be its creator","hint":"{hint}"}}"#
            )
        };
        assert!(is_policy_refusal(&body("private_collection_owner")));
        assert!(is_standing_refusal_hint("private_collection_owner"));
        assert!(is_standing_refusal_hint(ACCESS_REFUSED_HINT));
        // The other stable hints are not a refusal of standing; a near miss is not either.
        for hint in [
            "last_member",
            "root_only_membership",
            "private_collection_owne",
            "Private_Collection_Owner",
            "",
        ] {
            assert!(!is_standing_refusal_hint(hint), "{hint}");
            assert!(!is_policy_refusal(&body(hint)), "{hint}");
        }
        // Unchanged: the same 42501 without any hint is a missed grant.
        assert!(!is_policy_refusal(
            r#"{"code":"42501","message":"the owner of a private collection must be its creator"}"#
        ));
    }

    /// A root node insert refused by the owner rule is `RlsRejected` when the refusal
    /// carries the owner hint (the push drops the node and journals it) and stays
    /// `PermissionDenied` (retried, node kept) from a tenant that sends no hint.
    #[tokio::test]
    async fn an_insert_refused_by_the_owner_rule_is_dropped_only_when_it_carries_the_hint() {
        use crate::push::supabase::LocalParent;
        use crate::push::test_server;

        let node =
            json!({ "id": "n1", "node_type": "collection", "content": "Mine", "version": 1 });
        for (body, expected_rejected) in [
            (
                r#"{"code":"42501","message":"the owner of a private collection must be its creator","hint":"private_collection_owner"}"#,
                true,
            ),
            (
                r#"{"code":"42501","message":"the owner of a private collection must be its creator","hint":"access_refused"}"#,
                true,
            ),
            (
                r#"{"code":"42501","message":"the owner of a private collection must be its creator"}"#,
                false,
            ),
        ] {
            let script: Arc<test_server::Script> = Arc::new(move |_, path| match path {
                "/rest/v1/rpc/insert_node_with_member_of" => (403, body.to_string()),
                _ => (500, format!("unexpected request: {path}")),
            });
            let (base, _seen) = test_server::spawn(script).await;
            let writer = PostgrestWriter::new(
                PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                    crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
                ),
                Arc::new(EchoGuard::new()),
            );
            let out = writer
                .insert_new_node("jwt", &node, "c-own", 1, &LocalParent::Root, None)
                .await
                .unwrap();
            if expected_rejected {
                assert!(
                    matches!(out, InsertNodeOutcome::RlsRejected),
                    "{body}: {out:?}"
                );
            } else {
                assert!(
                    matches!(out, InsertNodeOutcome::PermissionDenied),
                    "{body}: {out:?}"
                );
            }
        }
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

    /// A real PostgREST 23503 body — the fresh-tenant first-push failure shape:
    /// the `member_of` edge references a collection whose `nodes` row was never
    /// seeded.
    const FK_BODY: &str = r#"{"code":"23503","details":"Key (in_node)=(c0000000-0000-0000-0000-000000000001) is not present in table \"nodes\".","hint":null,"message":"insert or update on table \"relationships\" violates foreign key constraint \"relationships_in_node_fkey\""}"#;

    #[test]
    fn detects_fk_violation_only_on_409_23503() {
        assert!(is_fk_violation(409, FK_BODY));
        // Unique violation, RLS rejection, success, wrong status: all not-FK.
        assert!(!is_fk_violation(
            409,
            r#"{"code":"23505","message":"dup key"}"#
        ));
        assert!(!is_fk_violation(
            403,
            r#"{"code":"42501","message":"new row violates row-level security policy"}"#
        ));
        assert!(!is_fk_violation(200, "{}"));
        assert!(!is_fk_violation(403, FK_BODY)); // right SQLSTATE, wrong status
        assert!(!is_fk_violation(409, "not json"));
    }

    /// The tenant schema's commit-time ai-chat classification rejection, as
    /// PostgREST reports it.
    const CHECK_BODY: &str = r#"{"code":"23514","details":null,"hint":null,"message":"ai-chat node must be a member_of a restricted collection"}"#;

    #[test]
    fn detects_check_violation_only_on_parsed_23514_code() {
        assert!(is_check_violation(400, CHECK_BODY));
        // Other SQLSTATEs, success, a server error, and non-JSON bodies are not.
        assert!(!is_check_violation(409, FK_BODY));
        assert!(!is_check_violation(
            400,
            r#"{"code":"22P02","message":"bad"}"#
        ));
        assert!(!is_check_violation(200, CHECK_BODY));
        assert!(!is_check_violation(500, CHECK_BODY));
        // The digits appearing in a message are not the SQLSTATE.
        assert!(!is_check_violation(
            400,
            r#"{"code":"P0001","message":"row 23514 rejected"}"#
        ));
        assert!(!is_check_violation(400, "23514"));
    }

    /// A 23514 surfaces as a typed, downcastable [`CheckViolation`] whose text is
    /// unchanged from the untyped INSERT failure it replaces.
    #[test]
    fn check_violation_surfaces_as_typed_error_with_unchanged_text() {
        let err = classify_insert(400, CHECK_BODY, 1).unwrap_err();
        let check = err
            .downcast_ref::<CheckViolation>()
            .expect("insert path carries the typed CheckViolation");
        assert_eq!(check.status, 400);
        assert_eq!(
            err.to_string(),
            format!("PostgREST INSERT failed: HTTP 400: {CHECK_BODY}")
        );
        let err = classify_insert(400, r#"{"code":"22P02"}"#, 1).unwrap_err();
        assert!(err.downcast_ref::<CheckViolation>().is_none());
    }

    /// An FK violation classifies as a typed [`FkViolation`] (downcastable) so
    /// callers can materialize the missing referenced row and retry — on both
    /// the node-insert and edge-insert classification paths.
    #[test]
    fn fk_violation_surfaces_as_typed_error() {
        let err = classify_insert(409, FK_BODY, 1).unwrap_err();
        let fk = err
            .downcast_ref::<FkViolation>()
            .expect("insert path carries the typed FkViolation");
        assert_eq!(fk.status, 409);
        assert!(fk.body.contains(SQLSTATE_FK_VIOLATION));

        let err = classify_edge_insert(409, FK_BODY).unwrap_err();
        assert!(
            err.downcast_ref::<FkViolation>().is_some(),
            "edge path propagates the typed FkViolation"
        );
        // Non-FK faults stay opaque.
        let err = classify_insert(500, "boom", 1).unwrap_err();
        assert!(err.downcast_ref::<FkViolation>().is_none());
    }

    /// The FK-heal string-matchers are single-sourced consts: a schema rename
    /// changes them in one place instead of silently drifting from scattered literals.
    #[test]
    fn fk_match_consts_track_the_schema_names() {
        assert_eq!(COL_IN_NODE, "in_node");
        assert_eq!(COL_OUT_NODE, "out_node");
    }

    /// A landed soft delete is stamped into the echo guard's DELETE namespace,
    /// leaving the version namespace untouched.
    ///
    /// The tombstone PATCH does not bump `version`, so "we deleted n1" and "we
    /// wrote n1@5" would be the same cache entry if the delete were recorded as a
    /// cloud write — and the pull gate could no longer tell our own delete echo
    /// from a peer's delete of the row we last wrote.
    #[tokio::test]
    async fn soft_delete_records_the_delete_echo_and_leaves_the_version_namespace_alone() {
        use crate::push::test_server;

        let script: Arc<test_server::Script> = Arc::new(|_, path| {
            if path.starts_with("/rest/v1/nodes") {
                (
                    200,
                    r#"[{"id":"n1","version":5,"is_deleted":true}]"#.to_string(),
                )
            } else {
                (500, format!("unexpected request: {path}"))
            }
        });
        let (base, _seen) = test_server::spawn(script).await;
        let echo = Arc::new(EchoGuard::new());
        // Our own last content push of n1 — the entry a tombstone collides with.
        echo.record_cloud_write("n1", 5);
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            echo.clone(),
        );

        let out = writer.delete_node("jwt", "n1").await.unwrap();

        assert!(matches!(out, WriteOutcome::Applied { .. }));
        assert!(
            echo.is_cloud_delete_echo("n1"),
            "our own tombstone echo must be recognisable"
        );
        assert!(
            echo.is_cloud_echo("n1", 5),
            "the delete must not overwrite what the version namespace records"
        );
        // The version the delete took is kept, so an edit in flight at or below it is
        // recognised and a later write is not.
        assert!(echo.is_late_edit_of_own_delete("n1", 5));
        assert!(echo.is_late_edit_of_own_delete("n1", 2));
        assert!(!echo.is_late_edit_of_own_delete("n1", 6));
    }

    /// A soft delete that affected no rows (RLS rejection / absent row) records
    /// nothing: the delete never landed in the cloud, so a peer's later tombstone
    /// for the same node must still be applied rather than read as our echo.
    #[tokio::test]
    async fn soft_delete_that_applied_nothing_records_no_delete_echo() {
        use crate::push::test_server;

        let script: Arc<test_server::Script> = Arc::new(|_, path| {
            if path.starts_with("/rest/v1/nodes") {
                (200, "[]".to_string())
            } else {
                (500, format!("unexpected request: {path}"))
            }
        });
        let (base, _seen) = test_server::spawn(script).await;
        let echo = Arc::new(EchoGuard::new());
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            echo.clone(),
        );

        let out = writer.delete_node("jwt", "n1").await.unwrap();

        assert_eq!(out, WriteOutcome::NotApplied);
        assert!(!echo.is_cloud_delete_echo("n1"));
    }

    /// A named collection whose row is missing in the cloud is never seeded with a
    /// placeholder: the call fails with the typed FK fault after exactly one RPC and
    /// no `nodes` POST (a placeholder would be a collection nobody made).
    #[tokio::test]
    async fn atomic_insert_does_not_seed_a_missing_named_collection() {
        use crate::push::test_server;

        let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
            "/rest/v1/rpc/insert_node_with_member_of" => (409, FK_BODY.to_string()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, seen) = test_server::spawn(script).await;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(EchoGuard::new()),
        );
        let node = json!({ "id": "n1", "node_type": "text", "content": "x", "version": 1 });

        let err = writer
            .insert_node_with_member_of("jwt", &node, "c-own", 1)
            .await
            .unwrap_err();

        assert!(err.downcast_ref::<FkViolation>().is_some(), "{err:#}");
        assert_eq!(
            *seen.lock().unwrap(),
            vec!["/rest/v1/rpc/insert_node_with_member_of".to_string()],
            "one RPC, no seed, no retry"
        );
    }

    /// An unmigrated cloud refuses a null collection with 23502 (NOT NULL on the edge).
    /// The writer surfaces a clear typed error, sends nothing else (no seed, no retry
    /// into another collection) and the node is not reported inserted, so the caller keeps
    /// it queued.
    #[tokio::test]
    async fn an_unmigrated_cloud_refusing_a_null_collection_is_a_clear_error() {
        use crate::push::test_server;

        let not_null = r#"{"code":"23502","details":"Failing row contains (...).","hint":null,"message":"null value in column \"in_node\" of relation \"relationships\" violates not-null constraint"}"#;
        let script: Arc<test_server::Script> = Arc::new(move |_, path| match path {
            "/rest/v1/rpc/insert_node_with_member_of" => (400, not_null.to_string()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, seen) = test_server::spawn(script).await;
        let echo = Arc::new(EchoGuard::new());
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            echo.clone(),
        );
        let node = json!({ "id": "n1", "node_type": "text", "content": "x", "version": 1 });

        let err = writer
            .insert_node_with_member_of("jwt", &node, "", 1)
            .await
            .unwrap_err();

        assert!(
            err.downcast_ref::<CloudNeedsUnfiledInsert>().is_some(),
            "{err:#}"
        );
        assert!(
            err.to_string().contains("migration 25") && err.to_string().contains("stays queued"),
            "{err:#}"
        );
        assert_eq!(seen.lock().unwrap().len(), 1, "nothing else is sent");
        assert!(!echo.is_own_cloud_write("n1", 1));
        // A named collection's 23502 is a different fault and stays opaque.
        let err = writer
            .insert_node_with_member_of("jwt", &node, "c-own", 1)
            .await
            .unwrap_err();
        assert!(err.downcast_ref::<CloudNeedsUnfiledInsert>().is_none());
    }

    fn writer_with_level(base: String, level: i64) -> PostgrestWriter {
        PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test")
                .with_typed_wire(crate::typed_wire::TypedWire::with_level(level)),
            Arc::new(EchoGuard::new()),
        )
    }

    /// A bound person is a plain row of type `person` on the wire, never sent through the
    /// collection RPC (the cloud refuses every person there).
    #[tokio::test]
    async fn a_person_goes_through_plain_insert_as_person_not_rpc() {
        use crate::push::supabase::LocalParent;
        use crate::push::test_server;

        let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
            "/rest/v1/nodes" => (201, String::new()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let writer = writer_with_level(base, crate::typed_wire::REQUIRED_LEVEL);
        let node = json!({ "id": "p1", "node_type": "person", "content": "", "version": 1,
            "properties": { "person": { "auth_status": "bound" } } });
        let out = writer
            .insert_new_node("jwt", &node, "c-own", 1, &LocalParent::Root, None)
            .await
            .unwrap();
        assert!(matches!(out, InsertNodeOutcome::Inserted { .. }), "{out:?}");
        let seen = requests.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert!(
            seen[0].head.starts_with("POST /rest/v1/nodes"),
            "{}",
            seen[0].head
        );
        let body: Value = serde_json::from_str(&seen[0].body).unwrap();
        assert_eq!(body["node_type"], "person");
        assert_eq!(body["properties"]["person"]["auth_status"], "bound");
    }

    /// Run one `update_node` of a collection against a cloud row and return the PATCH
    /// body sent, if any.
    async fn patch_against_cloud(
        local_type: &str,
        cloud: Option<(i64, bool)>,
        local_props: Value,
    ) -> (Result<WriteOutcome>, Option<Value>) {
        use crate::push::test_server;
        let cloud_body = match cloud {
            Some((version, deleted)) => json!([{
                "content": "T", "node_type": "collection", "lifecycle_status": "active",
                "version": version, "is_deleted": deleted,
                "properties": { "collection": { "owner_person_id": "p-1", "newer_key": 7 } },
            }])
            .to_string(),
            None => String::new(),
        };
        let failing = cloud.is_none();
        let script: Arc<test_server::Script> = Arc::new(move |_, path| {
            if path.contains("select=") {
                if failing {
                    (503, "down".to_string())
                } else {
                    (200, cloud_body.clone())
                }
            } else {
                (200, r#"[{"version":3}]"#.to_string())
            }
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let writer = writer_with_level(base, crate::typed_wire::REQUIRED_LEVEL);
        let out = writer
            .update_node(
                "jwt",
                "c1",
                &json!({ "node_type": local_type, "content": "T2", "properties": local_props }),
                2,
                3,
            )
            .await;
        let seen = requests.lock().unwrap();
        let body = seen
            .iter()
            .find(|r| r.head.starts_with("PATCH"))
            .map(|r| serde_json::from_str(&r.body).unwrap());
        (out, body)
    }

    /// A cloud that cannot be read fails the write and nothing is sent; a deleted row or
    /// one at another version is not merged.
    #[tokio::test]
    async fn a_patch_is_not_sent_when_the_cloud_row_cannot_be_read_and_not_merged_when_it_moved() {
        let local = json!({ "collection": { "description": "d" } });
        let (out, body) = patch_against_cloud("collection", None, local.clone()).await;
        assert!(out.is_err());
        assert!(body.is_none(), "{body:?}");
        for cloud in [(2, true), (9, false)] {
            let (out, body) = patch_against_cloud("collection", Some(cloud), local.clone()).await;
            out.unwrap();
            let body = body.unwrap();
            assert_eq!(body["properties"], local, "{cloud:?}");
        }
    }

    /// The atomic insert RPC does not write `lifecycle_status`, so an archived root
    /// needs a follow-up update at the same version; an active one needs none.
    #[tokio::test]
    async fn an_archived_root_gets_its_state_after_the_atomic_insert() {
        use crate::push::test_server;

        for (lifecycle, expect_patch) in [("archived", true), ("active", false)] {
            let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
                "/rest/v1/rpc/insert_node_with_member_of" => (201, String::new()),
                p if p.starts_with("/rest/v1/nodes") => (200, r#"[{"version":3}]"#.to_string()),
                _ => (500, format!("unexpected request: {path}")),
            });
            let (base, _seen, requests) = test_server::spawn_recording(script).await;
            let writer = PostgrestWriter::new(
                PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                    crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
                ),
                Arc::new(EchoGuard::new()),
            );
            let node = json!({ "id": "n1", "node_type": "text", "content": "x", "version": 3,
                               "lifecycle_status": lifecycle });

            let out = writer
                .insert_node_with_member_of("jwt", &node, "c-own", 3)
                .await
                .unwrap();

            assert!(matches!(out, InsertNodeOutcome::Inserted { .. }));
            let requests = requests.lock().unwrap();
            let patches: Vec<_> = requests
                .iter()
                .filter(|r| r.head.starts_with("PATCH /rest/v1/nodes"))
                .collect();
            assert_eq!(patches.len(), usize::from(expect_patch), "{lifecycle}");
            if expect_patch {
                let body: Value = serde_json::from_str(&patches[0].body).unwrap();
                assert_eq!(body["lifecycle_status"], "archived");
                assert_eq!(body["version"], 3, "the version is not moved");
                assert!(patches[0].head.contains("version=eq.3"));
            }
        }
    }

    /// When that follow-up cannot be applied the insert is reported as a fault, so the
    /// caller does not settle a node the cloud holds in the wrong state.
    #[tokio::test]
    async fn a_lifecycle_update_that_does_not_apply_fails_the_insert() {
        use crate::push::test_server;

        let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
            "/rest/v1/rpc/insert_node_with_member_of" => (201, String::new()),
            p if p.starts_with("/rest/v1/nodes") => (200, "[]".to_string()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, _seen) = test_server::spawn(script).await;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(EchoGuard::new()),
        );
        let node = json!({ "id": "n1", "node_type": "text", "content": "x", "version": 3,
                           "lifecycle_status": "archived" });
        assert!(writer
            .insert_node_with_member_of("jwt", &node, "c-own", 3)
            .await
            .is_err());
    }

    /// An atomic node insert never sends an empty string or the retired default id as a
    /// collection: an unfiled root is sent as an explicit JSON null (the key present), and
    /// a named collection is passed through.
    #[tokio::test]
    async fn an_unfiled_root_is_sent_with_a_null_collection() {
        use crate::push::test_server;

        for (given, expected) in [
            ("", Value::Null),
            (crate::push::LEGACY_DEFAULT_COLLECTION_ID, Value::Null),
            ("c-own", json!("c-own")),
        ] {
            let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
                "/rest/v1/rpc/insert_node_with_member_of" => (201, String::new()),
                _ => (500, format!("unexpected request: {path}")),
            });
            let (base, _seen, requests) = test_server::spawn_recording(script).await;
            let writer = PostgrestWriter::new(
                PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                    crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
                ),
                Arc::new(EchoGuard::new()),
            );
            let node = json!({ "id": "n1", "node_type": "text", "content": "x", "version": 1 });

            let out = writer
                .insert_node_with_member_of("jwt", &node, given, 1)
                .await
                .unwrap();

            assert!(matches!(out, InsertNodeOutcome::Inserted { .. }));
            let requests = requests.lock().unwrap();
            assert_eq!(requests.len(), 1);
            let body: Value = serde_json::from_str(&requests[0].body).expect("JSON body");
            assert!(
                body.as_object().unwrap().contains_key("p_collection_id"),
                "the key must be present: {body}"
            );
            assert_eq!(
                body["p_collection_id"], expected,
                "collection given: {given:?}"
            );
        }
    }

    /// Only a root is filed into a collection (ADR-059 section 2): a node under a
    /// parent goes in with its parent link and no membership edge, a root keeps the
    /// atomic membership RPC, and a parent that could not be read is an error that
    /// sends nothing.
    #[tokio::test]
    async fn only_a_root_is_filed_into_a_collection() {
        use crate::push::supabase::LocalParent;
        use crate::push::test_server;

        let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
            "/rest/v1/rpc/insert_node_with_member_of" | "/rest/v1/rpc/insert_node_with_parent" => {
                (201, String::new())
            }
            _ => (500, format!("unexpected request: {path}")),
        });
        let node = json!({ "id": "n1", "node_type": "text", "content": "x", "version": 1 });
        let collection = "c-own";

        for (parent, expected_path) in [
            (LocalParent::Root, "/rest/v1/rpc/insert_node_with_member_of"),
            (
                LocalParent::Under("p".into()),
                "/rest/v1/rpc/insert_node_with_parent",
            ),
        ] {
            let (base, seen) = test_server::spawn(script.clone()).await;
            let writer = PostgrestWriter::new(
                PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                    crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
                ),
                Arc::new(EchoGuard::new()),
            );
            let out = writer
                .insert_new_node("jwt", &node, collection, 1, &parent, None)
                .await
                .unwrap();
            assert!(
                matches!(out, InsertNodeOutcome::Inserted { cloud_version: 1 }),
                "{parent:?}: {out:?}"
            );
            assert_eq!(
                *seen.lock().unwrap(),
                vec![expected_path.to_string()],
                "{parent:?}"
            );
        }

        let (base, seen) = test_server::spawn(script).await;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(EchoGuard::new()),
        );
        let err = writer
            .insert_new_node("jwt", &node, collection, 1, &LocalParent::Unknown, None)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("not guessing"), "{err}");
        assert!(seen.lock().unwrap().is_empty(), "nothing is sent");
    }

    /// A writer at the required level against a scripted cloud that records every request.
    async fn child_writer(
        script: Arc<crate::push::test_server::Script>,
    ) -> (
        PostgrestWriter,
        Arc<std::sync::Mutex<Vec<String>>>,
        Arc<std::sync::Mutex<Vec<crate::push::test_server::Recorded>>>,
    ) {
        let (base, seen, requests) = crate::push::test_server::spawn_recording(script).await;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(EchoGuard::new()),
        );
        (writer, seen, requests)
    }

    /// A node under a parent goes in with its parent link in ONE request: the node row,
    /// the parent, the deterministic edge id and the stored sibling order. Nothing else
    /// is sent (no plain row, no membership).
    #[tokio::test]
    async fn a_child_goes_in_with_its_parent_link_in_one_request() {
        use crate::push::supabase::LocalParent;

        let script: Arc<crate::push::test_server::Script> = Arc::new(|_, path| match path {
            "/rest/v1/rpc/insert_node_with_parent" => (200, r#""n1""#.to_string()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (writer, seen, requests) = child_writer(script).await;
        let node = json!({ "id": "n1", "node_type": "text", "content": "x", "version": 3 });

        let out = writer
            .insert_new_node(
                "jwt",
                &node,
                "c-own",
                3,
                &LocalParent::Under("p".into()),
                Some(2.5),
            )
            .await
            .unwrap();

        assert!(
            matches!(out, InsertNodeOutcome::Inserted { cloud_version: 3 }),
            "{out:?}"
        );
        assert_eq!(
            *seen.lock().unwrap(),
            vec!["/rest/v1/rpc/insert_node_with_parent".to_string()]
        );
        let body: Value = serde_json::from_str(&requests.lock().unwrap()[0].body).unwrap();
        assert_eq!(body["p_node"]["id"], "n1");
        assert_eq!(body["p_node"]["content"], "x");
        assert_eq!(body["p_parent_id"], "p");
        assert_eq!(
            body["p_edge_id"],
            crate::push::supabase::edge_id("p", "n1", "has_child")
        );
        assert_eq!(body["p_edge_properties"], json!({ "order": 2.5 }));
    }

    /// The cloud refusing the caller's access refuses the row and the link together:
    /// `RlsRejected`, and NO second, plain insert that would put the row in the
    /// workspace without its parent.
    #[tokio::test]
    async fn a_refused_child_is_not_sent_again_as_a_plain_row() {
        use crate::push::supabase::LocalParent;

        let script: Arc<crate::push::test_server::Script> = Arc::new(|_, path| {
            match path {
            "/rest/v1/rpc/insert_node_with_parent" => (
                403,
                r#"{"code":"42501","message":"not authorized to add a node under p","details":null,"hint":"access_refused"}"#
                    .to_string(),
            ),
            _ => (500, format!("unexpected request: {path}")),
        }
        });
        let (writer, seen, _) = child_writer(script).await;
        let node = json!({ "id": "n1", "node_type": "text", "content": "x", "version": 1 });

        let out = writer
            .insert_new_node("jwt", &node, "", 1, &LocalParent::Under("p".into()), None)
            .await
            .unwrap();

        assert!(matches!(out, InsertNodeOutcome::RlsRejected), "{out:?}");
        assert_eq!(
            *seen.lock().unwrap(),
            vec!["/rest/v1/rpc/insert_node_with_parent".to_string()]
        );
    }

    /// A parent that is not in the workspace yet (`23503` on the link) is
    /// `ParentNotInCloud`: nothing else is sent, so the node never lands without its
    /// parent; the caller offers it again once the parent is there.
    #[tokio::test]
    async fn a_child_whose_parent_is_not_in_the_cloud_waits_and_sends_nothing_else() {
        use crate::push::supabase::LocalParent;

        let script: Arc<crate::push::test_server::Script> = Arc::new(|_, path| {
            match path {
            "/rest/v1/rpc/insert_node_with_parent" => (
                409,
                r#"{"code":"23503","details":"Key (in_node)=(p) is not present in table \"nodes\".","hint":null,"message":"insert or update on table \"relationships\" violates foreign key constraint \"relationships_in_node_fkey\""}"#
                    .to_string(),
            ),
            _ => (500, format!("unexpected request: {path}")),
        }
        });
        let (writer, seen, _) = child_writer(script).await;
        let node = json!({ "id": "n1", "node_type": "text", "content": "x", "version": 1 });

        let err = writer
            .insert_new_node("jwt", &node, "", 1, &LocalParent::Under("p".into()), None)
            .await
            .unwrap_err();

        let waiting = err
            .downcast_ref::<ParentNotInCloud>()
            .unwrap_or_else(|| panic!("not ParentNotInCloud: {err:#}"));
        assert_eq!(
            (waiting.node.as_str(), waiting.parent.as_str()),
            ("n1", "p")
        );
        assert_eq!(
            *seen.lock().unwrap(),
            vec!["/rest/v1/rpc/insert_node_with_parent".to_string()]
        );
    }

    /// A workspace whose owner has not applied the migration yet has no
    /// `insert_node_with_parent`: the node goes in as before, a plain row (its link
    /// follows through the edge push), and for the next `CHILD_INSERT_RECHECK` the
    /// function is not asked for again; after it, it is.
    #[tokio::test]
    async fn without_the_function_a_child_goes_in_as_before_and_the_function_is_asked_again_later()
    {
        use crate::push::supabase::LocalParent;

        let script: Arc<crate::push::test_server::Script> = Arc::new(|_, path| {
            match path {
            "/rest/v1/rpc/insert_node_with_parent" => (
                404,
                r#"{"code":"PGRST202","details":null,"hint":null,"message":"Could not find the function tenant_test.insert_node_with_parent"}"#
                    .to_string(),
            ),
            "/rest/v1/nodes" => (201, String::new()),
            _ => (500, format!("unexpected request: {path}")),
        }
        });
        let (writer, seen, _) = child_writer(script).await;
        let parent = LocalParent::Under("p".into());
        let node =
            |id: &str| json!({ "id": id, "node_type": "text", "content": "x", "version": 1 });

        for id in ["n1", "n2"] {
            let out = writer
                .insert_new_node("jwt", &node(id), "", 1, &parent, None)
                .await
                .unwrap();
            assert!(
                matches!(out, InsertNodeOutcome::Inserted { .. }),
                "{id}: {out:?}"
            );
        }
        assert_eq!(
            *seen.lock().unwrap(),
            vec![
                "/rest/v1/rpc/insert_node_with_parent".to_string(),
                "/rest/v1/nodes".to_string(),
                "/rest/v1/nodes".to_string(),
            ],
            "asked once, then plain rows while the answer holds"
        );

        // The answer has aged past the recheck: the function is asked for again.
        *writer.child_insert_absent_at.lock().unwrap() =
            Some(std::time::Instant::now() - CHILD_INSERT_RECHECK);
        writer
            .insert_new_node("jwt", &node("n3"), "", 1, &parent, None)
            .await
            .unwrap();
        assert_eq!(
            seen.lock().unwrap()[3..],
            [
                "/rest/v1/rpc/insert_node_with_parent".to_string(),
                "/rest/v1/nodes".to_string(),
            ]
        );
    }

    /// The cloud's answers name the parent (a refusal's message, a foreign-key's details).
    /// A parent id that happens to contain `42883` (the undefined-function SQLSTATE) or
    /// `PGRST202` must not read as "the function is missing": a refused child stays
    /// refused and a child whose parent is missing waits, neither one sent as a plain row.
    #[tokio::test]
    async fn an_id_that_looks_like_a_missing_function_code_does_not_trigger_the_fallback() {
        use crate::push::supabase::LocalParent;

        let parent = "0f342883-1111-4111-8111-1111PGRST202";
        let refusal = format!(
            r#"{{"code":"42501","details":null,"hint":"access_refused","message":"not authorized to add a node under {parent}"}}"#
        );
        let missing_parent = format!(
            r#"{{"code":"23503","details":"Key (in_node)=({parent}) is not present in table \"nodes\".","hint":null,"message":"insert or update on table \"relationships\" violates foreign key constraint \"relationships_in_node_fkey\""}}"#
        );
        let node = json!({ "id": "n1", "node_type": "text", "content": "x", "version": 1 });

        for (status, body) in [(403u16, refusal), (409u16, missing_parent)] {
            let answer = body.clone();
            let script: Arc<crate::push::test_server::Script> =
                Arc::new(move |_, path| match path {
                    "/rest/v1/rpc/insert_node_with_parent" => (status, answer.clone()),
                    _ => (201, String::new()),
                });
            let (writer, seen, _) = child_writer(script).await;

            let out = writer
                .insert_new_node(
                    "jwt",
                    &node,
                    "",
                    1,
                    &LocalParent::Under(parent.into()),
                    None,
                )
                .await;

            match status {
                403 => assert!(
                    matches!(out, Ok(InsertNodeOutcome::RlsRejected)),
                    "a refusal stays a refusal: {out:?}"
                ),
                _ => assert!(
                    out.as_ref()
                        .err()
                        .is_some_and(|e| e.downcast_ref::<ParentNotInCloud>().is_some()),
                    "a missing parent waits: {out:?}"
                ),
            }
            assert_eq!(
                *seen.lock().unwrap(),
                vec!["/rest/v1/rpc/insert_node_with_parent".to_string()],
                "nothing is sent as a plain row ({status})"
            );
            assert!(
                !writer.child_insert_absent(),
                "no fallback is cached ({status})"
            );
        }
    }

    #[test]
    fn a_missing_function_is_told_apart_from_other_failures() {
        assert!(is_function_absent(404, r#"{"code":"PGRST202"}"#));
        assert!(is_function_absent(404, r#"{"code":"42883"}"#));
        assert!(!is_function_absent(404, r#"{"code":"PGRST106"}"#));
        assert!(!is_function_absent(409, r#"{"code":"23503"}"#));
        assert!(!is_function_absent(200, r#""PGRST202""#));
        assert!(!is_function_absent(
            403,
            r#"{"code":"42501","message":"not authorized to add a node under 0f342883-PGRST202"}"#
        ));
        assert!(
            !is_function_absent(404, "PGRST202 42883"),
            "not JSON: no code to read"
        );
    }

    /// A contact (an unregistered person node a member created) goes in as a plain
    /// row through `POST nodes`, whether it is a root or sits under a parent: never
    /// the membership RPC, which the cloud refuses for every person node, and never
    /// a `member_of` edge. A duplicate key is `AlreadyPresent` and adds no edge.
    #[tokio::test]
    async fn a_contact_is_a_plain_row_with_no_membership() {
        use crate::push::supabase::LocalParent;
        use crate::push::test_server;

        let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
            "/rest/v1/nodes" => (201, String::new()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let node = json!({ "id": "n1", "node_type": "person", "content": "Ada", "version": 1 });
        for parent in [LocalParent::Root, LocalParent::Under("p".into())] {
            let (base, seen) = test_server::spawn(script.clone()).await;
            let writer = PostgrestWriter::new(
                PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                    crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
                ),
                Arc::new(EchoGuard::new()),
            );
            let out = writer
                .insert_new_node("jwt", &node, "c-own", 1, &parent, None)
                .await
                .unwrap();
            assert!(
                matches!(out, InsertNodeOutcome::Inserted { cloud_version: 1 }),
                "{parent:?}: {out:?}"
            );
            assert_eq!(
                *seen.lock().unwrap(),
                vec!["/rest/v1/nodes".to_string()],
                "{parent:?}: one plain POST nodes, no RPC, no edge"
            );
        }

        let dup: Arc<test_server::Script> = Arc::new(|_, path| match path {
            "/rest/v1/nodes" => (409, r#"{"code":"23505","message":"dup key"}"#.to_string()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, seen) = test_server::spawn(dup).await;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(EchoGuard::new()),
        );
        let out = writer
            .insert_new_node("jwt", &node, "c-own", 1, &LocalParent::Root, None)
            .await
            .unwrap();
        assert!(matches!(out, InsertNodeOutcome::AlreadyPresent), "{out:?}");
        assert_eq!(*seen.lock().unwrap(), vec!["/rest/v1/nodes".to_string()]);

        let refused: Arc<test_server::Script> = Arc::new(|_, path| {
            match path {
            "/rest/v1/nodes" => (
                403,
                r#"{"code":"42501","message":"new row violates row-level security policy for table \"nodes\""}"#.to_string(),
            ),
            _ => (500, format!("unexpected request: {path}")),
        }
        });
        let (base, _seen) = test_server::spawn(refused).await;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(EchoGuard::new()),
        );
        let out = writer
            .insert_new_node("jwt", &node, "c-own", 1, &LocalParent::Root, None)
            .await
            .unwrap();
        assert!(matches!(out, InsertNodeOutcome::RlsRejected), "{out:?}");
    }

    /// A child already in the cloud is reported as present and gets NO membership
    /// edge added (the root path would ensure one).
    #[tokio::test]
    async fn a_child_already_in_the_cloud_is_present_and_gains_no_membership() {
        use crate::push::supabase::LocalParent;
        use crate::push::test_server;

        let script: Arc<test_server::Script> = Arc::new(|_, path| {
            match path {
            "/rest/v1/rpc/insert_node_with_parent" => (
                409,
                r#"{"code":"23505","message":"duplicate key value violates unique constraint \"nodes_pkey\""}"#.to_string(),
            ),
            _ => (500, format!("unexpected request: {path}")),
        }
        });
        let (base, seen) = test_server::spawn(script).await;
        let echo = Arc::new(EchoGuard::new());
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            echo,
        );
        let node = json!({ "id": "n1", "node_type": "text", "content": "x", "version": 1 });

        let out = writer
            .insert_new_node(
                "jwt",
                &node,
                "c-own",
                1,
                &LocalParent::Under("p".into()),
                None,
            )
            .await
            .unwrap();

        assert!(matches!(out, InsertNodeOutcome::AlreadyPresent), "{out:?}");
        assert_eq!(
            *seen.lock().unwrap(),
            vec!["/rest/v1/rpc/insert_node_with_parent".to_string()]
        );
    }

    /// A collection is named only when it is non-empty and not the retired default id.
    #[test]
    fn named_collection_ignores_empty_and_the_retired_default() {
        use crate::push::{named_collection, LEGACY_DEFAULT_COLLECTION_ID};
        assert_eq!(named_collection(None), None);
        assert_eq!(named_collection(Some("")), None);
        assert_eq!(named_collection(Some(LEGACY_DEFAULT_COLLECTION_ID)), None);
        assert_eq!(named_collection(Some("c-own")), Some("c-own"));
    }

    /// An FK violation that does NOT implicate the collection is not retried —
    /// it surfaces as the typed fault after a single RPC attempt.
    #[tokio::test]
    async fn atomic_insert_unrelated_fk_is_a_typed_fault_without_retry() {
        use crate::push::test_server;

        let foreign_fk = r#"{"code":"23503","details":"Key (out_node)=(abc) is not present in table \"nodes\".","message":"insert or update on table \"relationships\" violates foreign key constraint \"relationships_out_node_fkey\""}"#;
        let script: Arc<test_server::Script> = Arc::new(move |_, path| match path {
            "/rest/v1/rpc/insert_node_with_member_of" => (409, foreign_fk.to_string()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, seen) = test_server::spawn(script).await;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(EchoGuard::new()),
        );
        let node = json!({ "id": "n1", "node_type": "text", "content": "x", "version": 1 });

        let err = writer
            .insert_node_with_member_of("jwt", &node, "c-own", 1)
            .await
            .unwrap_err();

        assert!(err.downcast_ref::<FkViolation>().is_some());
        assert_eq!(
            *seen.lock().unwrap(),
            vec!["/rest/v1/rpc/insert_node_with_member_of".to_string()],
            "no seed, no retry for an FK that seeding can't fix"
        );
    }

    /// A 409 unique violation (`23505`) — the shape the RPC returns when the node
    /// row already exists in cloud.
    const UNIQUE_BODY: &str = r#"{"code":"23505","message":"duplicate key value violates unique constraint \"nodes_pkey\""}"#;

    /// A plain node re-pushed onto an existing row (`23505`) ensures the membership of the
    /// collection it was filed into and stops: no content update, no seed.
    #[tokio::test]
    async fn existing_node_23505_ensures_its_named_membership_and_writes_nothing_else() {
        use crate::push::test_server;

        let script: Arc<test_server::Script> = Arc::new(move |_, path| match path {
            "/rest/v1/rpc/insert_node_with_member_of" => (409, UNIQUE_BODY.to_string()),
            "/rest/v1/relationships" => (201, String::new()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, seen) = test_server::spawn(script).await;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(EchoGuard::new()),
        );
        let node = json!({ "id": "n1", "node_type": "text", "content": "x", "version": 1 });

        let out = writer
            .insert_node_with_member_of("jwt", &node, "c-own", 1)
            .await
            .unwrap();

        assert!(matches!(out, InsertNodeOutcome::AlreadyPresent));
        assert_eq!(
            *seen.lock().unwrap(),
            vec![
                "/rest/v1/rpc/insert_node_with_member_of".to_string(),
                "/rest/v1/relationships".to_string(),
            ],
        );
    }

    /// An unfiled node already in the cloud (`23505`) has no edge to ensure: the only
    /// request is the RPC, nothing is seeded or filed, and the outcome is `AlreadyPresent`.
    #[tokio::test]
    async fn existing_unfiled_node_23505_sends_no_edge_and_seeds_nothing() {
        use crate::push::test_server;

        let script: Arc<test_server::Script> = Arc::new(move |_, path| match path {
            "/rest/v1/rpc/insert_node_with_member_of" => (409, UNIQUE_BODY.to_string()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, seen) = test_server::spawn(script).await;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(EchoGuard::new()),
        );
        let node =
            json!({ "id": "n1", "node_type": "collection", "content": "Mine", "version": 1 });

        let out = writer
            .insert_node_with_member_of("jwt", &node, "", 1)
            .await
            .unwrap();

        assert!(matches!(out, InsertNodeOutcome::AlreadyPresent));
        assert_eq!(
            *seen.lock().unwrap(),
            vec!["/rest/v1/rpc/insert_node_with_member_of".to_string()],
        );
    }

    /// Re-asserting a membership the cloud already holds must not write it: the
    /// re-send after a `23505` on the atomic insert, and `ensure_member_of` itself, are
    /// create-only. An upsert here is an UPDATE of the edge row, which fires the cloud's
    /// `touch_node_on_relationship_change` and moves the member node's `modified_at` and
    /// `sync_seq`.
    #[tokio::test]
    async fn re_asserting_a_content_membership_is_create_only() {
        use crate::push::test_server;

        let script: Arc<test_server::Script> = Arc::new(move |_, path| match path {
            "/rest/v1/rpc/insert_node_with_member_of" => (409, UNIQUE_BODY.to_string()),
            "/rest/v1/relationships" => (201, String::new()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(EchoGuard::new()),
        );
        let node = json!({ "id": "n1", "node_type": "text", "content": "x", "version": 1 });

        let out = writer
            .insert_node_with_member_of("jwt", &node, "c-own", 1)
            .await
            .unwrap();
        assert!(matches!(out, InsertNodeOutcome::AlreadyPresent));
        writer
            .ensure_member_of("jwt", "n1", "c-2", None)
            .await
            .unwrap();

        let requests = requests.lock().unwrap();
        let edge_posts: Vec<_> = requests
            .iter()
            .filter(|r| r.head.contains("/rest/v1/relationships"))
            .collect();
        assert_eq!(edge_posts.len(), 2, "{requests:?}");
        for r in edge_posts {
            assert!(r.head.starts_with("POST "), "{}", r.head);
            let prefer = r.header("Prefer").unwrap_or_default();
            assert_eq!(
                prefer, "return=minimal",
                "a membership already in the cloud is left untouched"
            );
        }
    }

    #[test]
    fn edge_insert_treats_unique_violation_as_idempotent() {
        // A deterministic-id edge re-insert (23505) is idempotent success,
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
            PostgrestConfig::new(url, anon, schema).with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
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
            matches!(o, InsertNodeOutcome::Inserted { .. }),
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

    // ── The AI-chat gate (ADR-085 §3) ─────────────────────────────────────────────

    /// A writer over a recording stand-in cloud and the requests it will have seen.
    async fn recording_writer(
        gate: ChatGate,
    ) -> (
        PostgrestWriter,
        Arc<std::sync::Mutex<Vec<crate::push::test_server::Recorded>>>,
    ) {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|_, _| (200, "[]".to_string()));
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(EchoGuard::new()),
        )
        .with_chat_gate(gate);
        (writer, requests)
    }

    fn chat_row() -> Value {
        json!({ "id": "chat-1", "node_type": "ai-chat-native", "content": "Private", "version": 1 })
    }

    fn is_awaiting(err: &anyhow::Error) -> bool {
        err.downcast_ref::<ChatAwaitingTypedWorkspace>().is_some()
    }

    fn is_withheld(err: &anyhow::Error) -> bool {
        err.downcast_ref::<ChatWithheld>().is_some()
    }

    /// A subject the local store cannot classify is refused as `ChatNotClassified`, not
    /// as a chat: the two are told apart so the first is retried and the second is not.
    #[tokio::test]
    async fn a_failure_to_classify_is_not_reported_as_a_chat() {
        let blind = ChatGate::with_unreadable_store(crate::chat_policy::ChatSyncSetting::unknown());
        blind.note_chat("chat-1");
        let (writer, requests) = recording_writer(blind).await;
        let e = writer.delete_node("jwt", "n-1").await.unwrap_err();
        assert!(
            e.downcast_ref::<ChatNotClassified>().is_some() && !is_withheld(&e),
            "{e:#}"
        );
        let e = writer.delete_node("jwt", "chat-1").await.unwrap_err();
        assert!(is_withheld(&e), "{e:#}");
        assert!(requests.lock().unwrap().is_empty(), "nothing was sent");
    }

    /// A row of a user-defined type whose localOnly chain is not resolved is refused by every
    /// writer method that sends a row, before any request: which of its fields stay on the
    /// device is unknown. Once the chain is known the same row is sent.
    #[tokio::test]
    async fn a_row_of_a_type_with_an_unresolved_chain_is_never_sent() {
        let ty = "user-type-writer-unresolved";
        let (writer, requests) = recording_writer(ChatGate::by_type_only()).await;
        let row = json!({ "id": "n-1", "node_type": ty, "content": "x", "version": 1,
                          "properties": { ty: { "secret_path": "/p" } } });
        let unresolved = |e: &anyhow::Error| {
            e.downcast_ref::<crate::local_only::ChainUnresolved>()
                .is_some()
        };

        let e = writer.insert_node("jwt", &row, 1).await.unwrap_err();
        assert!(unresolved(&e), "insert_node: {e:#}");
        let e = writer
            .update_node("jwt", "n-1", &row, 1, 2)
            .await
            .unwrap_err();
        assert!(unresolved(&e), "update_node: {e:#}");
        let e = writer
            .insert_node_with_member_of("jwt", &row, "c-1", 1)
            .await
            .unwrap_err();
        assert!(unresolved(&e), "insert_node_with_member_of: {e:#}");
        let untyped = json!({ "content": "x", "properties": { "k": 1 } });
        let e = writer
            .update_node("jwt", "n-1", &untyped, 1, 2)
            .await
            .unwrap_err();
        assert!(unresolved(&e), "a patch with properties and no type: {e:#}");
        assert!(requests.lock().unwrap().is_empty(), "nothing was sent");

        crate::local_only::remember_chain(ty, Some(crate::local_only::ResolvedChain::default()));
        let e = writer.update_node("jwt", "n-1", &row, 1, 2).await;
        assert!(
            e.as_ref().err().is_none_or(|e| !unresolved(e)),
            "a resolved type passes the check: {e:?}"
        );
        crate::local_only::remember_chain(ty, None);
    }

    /// EVERY writer method that names a chat refuses before a request is made: the
    /// writer is the one place all push paths pass, so a path added later cannot skip
    /// the policy. Each method, one by one, against a stand-in cloud that records.
    #[tokio::test]
    async fn every_writer_method_refuses_a_chat_before_any_request() {
        let (writer, requests) = recording_writer(ChatGate::by_type_only()).await;
        let chat = chat_row();
        let msg =
            json!({ "id": "msg-1", "node_type": "ai-chat-message", "content": "hi", "version": 1 });

        let e = writer.insert_node("jwt", &chat, 1).await.unwrap_err();
        assert!(is_withheld(&e), "insert_node: {e:#}");
        let e = writer
            .update_node("jwt", "chat-1", &chat, 1, 2)
            .await
            .unwrap_err();
        assert!(is_withheld(&e), "update_node: {e:#}");
        let e = writer
            .insert_node_with_member_of("jwt", &chat, "c-1", 1)
            .await
            .unwrap_err();
        assert!(is_withheld(&e), "insert_node_with_member_of: {e:#}");
        let e = writer
            .insert_node_with_member_of("jwt", &msg, "c-1", 1)
            .await
            .unwrap_err();
        assert!(is_withheld(&e), "a message: {e:#}");
        let e = writer.delete_node("jwt", "chat-1").await.unwrap_err();
        assert!(is_withheld(&e), "delete_node: {e:#}");
        let e = writer
            .ensure_member_of("jwt", "chat-1", "c-1", None)
            .await
            .unwrap_err();
        assert!(is_withheld(&e), "ensure_member_of: {e:#}");
        let edge = json!({ "id": "e", "in_node": "page-1", "out_node": "chat-1", "relationship_type": "has_child", "properties": {} });
        let e = writer.insert_relationship("jwt", &edge).await.unwrap_err();
        assert!(is_withheld(&e), "insert_relationship: {e:#}");
        let e = writer
            .delete_relationship("jwt", "e", "page-1", "chat-1")
            .await
            .unwrap_err();
        assert!(is_withheld(&e), "delete_relationship: {e:#}");
        let e = writer
            .delete_relationship_if_sync_seq("jwt", "e", "chat-1", "msg-1", 3)
            .await
            .unwrap_err();
        assert!(is_withheld(&e), "delete_relationship_if_sync_seq: {e:#}");
        let e = writer.probe_node("jwt", "chat-1").await.unwrap_err();
        assert!(is_withheld(&e), "probe_node: {e:#}");
        let e = writer.parent_edges("jwt", "chat-1").await.unwrap_err();
        assert!(is_withheld(&e), "parent_edges: {e:#}");
        let e = writer
            .count_present("jwt", &["n-1".to_string(), "chat-1".to_string()])
            .await
            .unwrap_err();
        assert!(is_withheld(&e), "count_present: {e:#}");
        let e = writer
            .children_with_parent_edge("jwt", &["n-1".to_string(), "chat-1".to_string()])
            .await
            .unwrap_err();
        assert!(is_withheld(&e), "children_with_parent_edge: {e:#}");
        let e = writer
            .delete_member_of("jwt", "chat-1", "c-1")
            .await
            .unwrap_err();
        assert!(is_withheld(&e), "delete_member_of: {e:#}");
        let e = writer
            .member_of_edges_present("jwt", &[("chat-1".to_string(), "c-1".to_string())])
            .await
            .unwrap_err();
        assert!(is_withheld(&e), "member_of_edges_present: {e:#}");

        assert!(
            requests.lock().unwrap().is_empty(),
            "no request reached the cloud: {:?}",
            requests.lock().unwrap()
        );
    }

    /// The cloud's refusal of a NEW membership edge for a node under a parent (`23514`,
    /// hint `root_only_membership`) is recognised, and no other check violation is.
    /// On the re-push of a row the cloud holds, it leaves the row present and unwritten
    /// instead of failing the push.
    #[tokio::test]
    async fn the_root_only_membership_refusal_is_final() {
        use crate::push::supabase::LocalParent;
        use crate::push::test_server;
        const ROOT_ONLY: &str = r#"{"code":"23514","hint":"root_only_membership","message":"a node with a parent takes no membership edge"}"#;
        let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
            "/rest/v1/rpc/insert_node_with_member_of" => (
                409,
                r#"{"code":"23505","message":"duplicate key value violates unique constraint"}"#
                    .to_string(),
            ),
            "/rest/v1/relationships" => (400, ROOT_ONLY.to_string()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, _seen) = test_server::spawn(script).await;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(EchoGuard::new()),
        );

        let err = writer
            .ensure_member_of("jwt", "n-1", "c-1", None)
            .await
            .unwrap_err();
        assert!(is_root_only_membership_refusal(&err), "{err:#}");
        let other = anyhow::Error::new(CheckViolation {
            status: 400,
            body: r#"{"code":"23514","message":"some other check"}"#.to_string(),
        });
        assert!(!is_root_only_membership_refusal(&other));
        assert!(!is_root_only_membership_refusal(&anyhow::anyhow!(
            "root_only_membership in a plain error"
        )));

        let node = json!({ "id": "n-1", "node_type": "text", "content": "x", "version": 1 });
        let out = writer
            .insert_new_node("jwt", &node, "c-1", 1, &LocalParent::Root, None)
            .await
            .unwrap();
        assert!(matches!(out, InsertNodeOutcome::AlreadyPresent), "{out:?}");
    }

    /// The heal asks the cloud, in batches of 100, which children already hold a
    /// `has_child` edge, and returns exactly the ids it answers with.
    #[tokio::test]
    async fn children_with_parent_edge_reads_in_batches_and_returns_the_answered_ids() {
        use crate::push::test_server;
        // The second batch is the one that names c-150 (the first holds c-0 to c-99).
        let script: Arc<test_server::Script> = Arc::new(|_, path| {
            if path.contains("c-150") {
                (200, r#"[{"out_node":"c-150"}]"#.to_string())
            } else {
                (
                    200,
                    r#"[{"out_node":"c-0"},{"out_node":"c-7"}]"#.to_string(),
                )
            }
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(EchoGuard::new()),
        );
        let ids: Vec<String> = (0..160).map(|i| format!("c-{i}")).collect();
        let found = writer.children_with_parent_edge("jwt", &ids).await.unwrap();
        let mut found: Vec<_> = found.into_iter().collect();
        found.sort();
        assert_eq!(found, ["c-0", "c-150", "c-7"]);
        let reqs = requests.lock().unwrap();
        assert_eq!(reqs.len(), 2, "160 ids are two batches of at most 100");
        assert!(reqs[0].head.contains("relationship_type=eq.has_child"));
        assert!(reqs[0].head.contains("select=out_node"));
        assert!(
            reqs[0].head.contains("Accept-Profile: tenant_test")
                || reqs[0]
                    .head
                    .to_lowercase()
                    .contains("accept-profile: tenant_test")
        );
    }

    /// A failed read is an error, never an empty answer: an empty answer would make
    /// the heal believe every edge is missing.
    #[tokio::test]
    async fn children_with_parent_edge_errors_on_a_failed_read() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|_, _| (503, "down".to_string()));
        let (base, _seen, _requests) = test_server::spawn_recording(script).await;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(EchoGuard::new()),
        );
        assert!(writer
            .children_with_parent_edge("jwt", &["c-1".to_string()])
            .await
            .is_err());
    }

    /// A removal is a DELETE addressed by endpoints and type; one row back is applied,
    /// none is "nothing removed".
    #[tokio::test]
    async fn delete_member_of_addresses_the_edge_by_endpoints_and_reports_rows() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|n, _| {
            if n == 1 {
                (200, r#"[{"id":"e1"}]"#.to_string())
            } else {
                (200, "[]".to_string())
            }
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(EchoGuard::new()),
        );
        let first = writer
            .delete_member_of("jwt", "note-1", "coll-a")
            .await
            .unwrap();
        assert!(matches!(first, WriteOutcome::Applied { .. }), "{first:?}");
        let second = writer
            .delete_member_of("jwt", "note-1", "coll-a")
            .await
            .unwrap();
        assert!(matches!(second, WriteOutcome::NotApplied), "{second:?}");
        let reqs = requests.lock().unwrap();
        let head = &reqs[0].head;
        assert!(head.starts_with("DELETE /rest/v1/relationships?"), "{head}");
        assert!(head.contains("in_node=eq.coll-a"), "{head}");
        assert!(head.contains("out_node=eq.note-1"), "{head}");
        assert!(head.contains("relationship_type=eq.member_of"), "{head}");
    }

    /// PostgREST's answer to a request whose token has expired.
    const JWT_EXPIRED: &str = r#"{"code":"PGRST303","message":"JWT expired"}"#;

    /// A client error from the database is its final answer (not an `Err` that would keep
    /// the removal owed for ever); a server error, a rate limit or a token the database
    /// could not authenticate (401: a fresh token changes the answer) stays an error to
    /// retry.
    #[tokio::test]
    async fn delete_member_of_settles_a_client_error_and_retries_a_server_one() {
        use crate::push::test_server;
        const LAST_ADMIN: &str = r#"{"code":"P0001","message":"last admin"}"#;
        for (status, body, settled) in [
            (400u16, LAST_ADMIN, true),
            (409, LAST_ADMIN, true),
            (401, JWT_EXPIRED, false),
            (408, LAST_ADMIN, false),
            (429, LAST_ADMIN, false),
            (503, LAST_ADMIN, false),
        ] {
            let script: Arc<test_server::Script> = Arc::new(move |_, _| (status, body.to_string()));
            let (base, _seen, _requests) = test_server::spawn_recording(script).await;
            let writer = PostgrestWriter::new(
                PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                    crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
                ),
                Arc::new(EchoGuard::new()),
            );
            let out = writer.delete_member_of("jwt", "note-1", "coll-a").await;
            if settled {
                assert!(
                    matches!(out, Ok(WriteOutcome::NotApplied)),
                    "{status}: {out:?}"
                );
            } else {
                assert!(out.is_err(), "{status}: {out:?}");
            }
        }
    }

    fn presence_writer(base: String) -> PostgrestWriter {
        PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(EchoGuard::new()),
        )
    }

    fn presence_pairs() -> Vec<(String, String)> {
        vec![
            ("n1".to_string(), "ca".to_string()),
            ("n2".to_string(), "cb".to_string()),
        ]
    }

    /// A stand-in PostgREST relationships read that pages by key as the real one does: the
    /// rows in `id` order, those past the `id=gt.` bound, at most the `limit` asked for and at
    /// most `max_rows` (the server's clamp). Never a `Content-Range` total.
    fn keyset_rows(rows: Vec<Value>, max_rows: usize) -> Arc<crate::push::test_server::Script> {
        Arc::new(move |_, path| {
            let url = reqwest::Url::parse(&format!("http://cloud{path}")).unwrap();
            let param = |name: &str| {
                url.query_pairs()
                    .find(|(k, _)| k == name)
                    .map(|(_, v)| v.into_owned())
            };
            let after = param("id").and_then(|v| v.strip_prefix("gt.").map(str::to_string));
            let limit: usize = param("limit")
                .and_then(|v| v.parse().ok())
                .unwrap_or(usize::MAX);
            let mut rows = rows.clone();
            rows.sort_by(|a, b| a["id"].as_str().cmp(&b["id"].as_str()));
            let page: Vec<Value> = rows
                .into_iter()
                .filter(|r| {
                    after
                        .as_deref()
                        .is_none_or(|a| r["id"].as_str().unwrap_or_default() > a)
                })
                .take(limit.min(max_rows))
                .collect();
            (200, Value::Array(page).to_string())
        })
    }

    /// A stand-in typed presence read: the rows of `rows` of the kind asked for
    /// (`relationship_type=eq.K`) whose two ends are one of the `or` terms, at most `limit`.
    fn typed_rows(rows: Vec<Value>) -> Arc<crate::push::test_server::Script> {
        Arc::new(move |_, path| {
            let url = reqwest::Url::parse(&format!("http://cloud{path}")).unwrap();
            let param = |name: &str| {
                url.query_pairs()
                    .find(|(k, _)| k == name)
                    .map(|(_, v)| v.into_owned())
            };
            let kind = param("relationship_type").unwrap_or_default();
            let or = param("or").unwrap_or_default();
            let limit: usize = param("limit")
                .and_then(|v| v.parse().ok())
                .unwrap_or(usize::MAX);
            let page: Vec<Value> = rows
                .iter()
                .filter(|r| kind == format!("eq.{}", r["relationship_type"].as_str().unwrap()))
                .filter(|r| {
                    or.contains(&crate::postgrest_filter::edge_term(
                        r["in_node"].as_str().unwrap(),
                        r["out_node"].as_str().unwrap(),
                    ))
                })
                .take(limit)
                .cloned()
                .collect();
            (200, Value::Array(page).to_string())
        })
    }

    /// The value of query parameter `name` of a recorded request, decoded.
    fn query_param(recorded: &crate::push::test_server::Recorded, name: &str) -> Option<String> {
        let target = recorded.head.lines().next()?.split_whitespace().nth(1)?;
        let url = reqwest::Url::parse(&format!("http://cloud{target}")).ok()?;
        url.query_pairs()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.into_owned())
    }

    fn member_row(id: u32, collection: &str, member: &str) -> Value {
        serde_json::json!({
            "id": format!("00000000-0000-4000-8000-{id:012}"),
            "in_node": collection,
            "out_node": member,
        })
    }

    const FLOOR: usize = crate::postgrest_filter::MAX_ROWS_FLOOR;

    /// The presence read matches rows to the pairs asked about, ignores rows it did not
    /// ask about, and refuses a failed read: it would read as "every membership was
    /// removed". A page with fewer rows than the floor is the whole answer: one statement,
    /// no count, in `id` order.
    #[tokio::test]
    async fn member_of_edges_present_matches_pairs_and_refuses_a_failed_read() {
        use crate::push::test_server;
        let pairs = presence_pairs();
        let script = keyset_rows(
            vec![member_row(1, "ca", "n1"), member_row(2, "other", "n2")],
            usize::MAX,
        );
        let (base, _s, requests) = test_server::spawn_recording(script).await;
        let found = presence_writer(base)
            .member_of_edges_present("jwt", &pairs)
            .await
            .unwrap();
        assert_eq!(found.len(), 1);
        assert!(found.contains(&("n1".to_string(), "ca".to_string())));
        {
            let sent = requests.lock().unwrap();
            assert_eq!(sent.len(), 1, "a short page is the whole answer");
            let r = &sent[0];
            assert_eq!(r.header("prefer"), None, "no count is asked for");
            assert_eq!(query_param(r, "offset"), None);
            assert_eq!(query_param(r, "id"), None);
            assert_eq!(query_param(r, "order").as_deref(), Some("id.asc"));
            assert_eq!(query_param(r, "limit"), Some(FLOOR.to_string()));
            assert_eq!(
                query_param(r, "relationship_type").as_deref(),
                Some("eq.member_of")
            );
        }

        let script: Arc<test_server::Script> = Arc::new(|_, _| (503, "down".to_string()));
        let (base, _s, _r) = test_server::spawn_recording(script).await;
        assert!(presence_writer(base)
            .member_of_edges_present("jwt", &pairs)
            .await
            .is_err());
    }

    /// Only a full page reads on, by key: a member in more collections than one page holds is
    /// read to the end (the server answering the floor at most), and a membership on the last
    /// page is found. A last page that happens to be full is followed by one empty page.
    #[tokio::test]
    async fn member_of_edges_present_reads_on_only_after_a_full_page() {
        use crate::push::test_server;
        let pairs = vec![("n1".to_string(), "c-last".to_string())];
        let mut rows: Vec<Value> = (1..2 * FLOOR as u32 + 100)
            .map(|i| member_row(i, &format!("c-{i}"), "n1"))
            .collect();
        rows.push(member_row(2 * FLOOR as u32 + 100, "c-last", "n1"));
        let (base, _s, requests) = test_server::spawn_recording(keyset_rows(rows, FLOOR)).await;
        let found = presence_writer(base)
            .member_of_edges_present("jwt", &pairs)
            .await
            .unwrap();
        assert!(found.contains(&pairs[0]), "{found:?}");
        {
            let sent = requests.lock().unwrap();
            assert_eq!(sent.len(), 3, "two full pages, then the short one");
            assert_eq!(
                query_param(&sent[1], "id"),
                Some(format!("gt.00000000-0000-4000-8000-{:012}", FLOOR))
            );
        }

        let rows: Vec<Value> = (1..=FLOOR as u32)
            .map(|i| member_row(i, &format!("c-{i}"), "n1"))
            .collect();
        let (base, seen, _r) = test_server::spawn_recording(keyset_rows(rows, FLOOR)).await;
        presence_writer(base)
            .member_of_edges_present("jwt", &pairs)
            .await
            .unwrap();
        assert_eq!(
            seen.lock().unwrap().len(),
            2,
            "a full page, then an empty one"
        );
    }

    /// A read that cannot be told complete is refused, never taken as an answer: a page that
    /// fails after a full one, a server that answers the same full page again (it does not
    /// page: the read must not loop), a full page with no id to page past, and a page with
    /// more rows than asked for.
    #[tokio::test]
    async fn member_of_edges_present_refuses_an_answer_it_cannot_prove_complete() {
        use crate::push::test_server;
        let full: Vec<Value> = (1..=FLOOR as u32)
            .map(|i| member_row(i, &format!("c-{i}"), "n1"))
            .collect();
        let full_page = Value::Array(full.clone()).to_string();
        // Bounded in time: a read that does not notice would loop for ever.
        let bounded = std::time::Duration::from_secs(10);
        let read = |script: Arc<test_server::Script>| async move {
            let (base, _s, _r) = test_server::spawn_recording(script).await;
            tokio::time::timeout(
                bounded,
                presence_writer(base).member_of_edges_present("jwt", &presence_pairs()),
            )
            .await
            .expect("the read ends")
            .unwrap_err()
        };

        let first = full_page.clone();
        // The scripted server counts requests per path, and each page has its own.
        let served = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let e = read(Arc::new(move |_, _| {
            if served.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                (200, first.clone())
            } else {
                (503, "down".to_string())
            }
        }))
        .await;
        assert!(format!("{e:#}").contains("HTTP 503"), "{e:#}");

        let again = full_page.clone();
        let e = read(Arc::new(move |_, _| (200, again.clone()))).await;
        assert!(format!("{e:#}").contains("repeated"), "{e:#}");

        let no_ids: Vec<Value> = full
            .iter()
            .map(|r| serde_json::json!({ "in_node": r["in_node"], "out_node": r["out_node"] }))
            .collect();
        let no_ids = Value::Array(no_ids).to_string();
        let e = read(Arc::new(move |_, _| (200, no_ids.clone()))).await;
        assert!(format!("{e:#}").contains("no id"), "{e:#}");

        let too_many: Vec<Value> = (1..=FLOOR as u32 + 1)
            .map(|i| member_row(i, &format!("c-{i}"), "n1"))
            .collect();
        let too_many = Value::Array(too_many).to_string();
        let e = read(Arc::new(move |_, _| (200, too_many.clone()))).await;
        assert!(format!("{e:#}").contains("more rows"), "{e:#}");
    }

    fn typed_row(id: u32, a: &str, b: &str, kind: &str, seq: i64) -> Value {
        serde_json::json!({
            "id": format!("00000000-0000-4000-8000-{id:012}"),
            "in_node": a,
            "out_node": b,
            "relationship_type": kind,
            "sync_seq": seq,
        })
    }

    fn triple(a: &str, b: &str, kind: &str) -> (String, String, String) {
        (a.to_string(), b.to_string(), kind.to_string())
    }

    /// The typed presence read names exactly the edges it asks about, one kind per read: the
    /// kind once (`relationship_type=eq.K`) and an `or` of `and(in_node, out_node)` terms
    /// (never the cross product of every source, target and kind). It is one statement per
    /// read: `limit` is the number of edges asked about, with no count, no order, no offset
    /// and no further page. A row it did not ask about is ignored.
    #[tokio::test]
    async fn typed_edges_present_asks_for_exactly_the_edges_wanted() {
        use crate::push::test_server;
        let edges = vec![
            triple("a", "b", "blocks"),
            triple("c", "d", "relates_to"),
            triple("a", "b", "blocks"),
            triple("e", "f", "blocks"),
        ];
        let rows = vec![
            typed_row(1, "a", "b", "blocks", 9),
            typed_row(2, "a", "d", "blocks", 4),
            typed_row(3, "c", "d", "relates_to", 2),
        ];
        let (base, _s, requests) = test_server::spawn_recording(typed_rows(rows)).await;
        let found = writer_with_level(base, crate::typed_wire::EDGE_LEVEL)
            .typed_edges_present("jwt", &edges)
            .await
            .unwrap();
        assert_eq!(found.len(), 2, "{found:?}");
        assert_eq!(found.get(&triple("a", "b", "blocks")), Some(&9));
        assert_eq!(found.get(&triple("c", "d", "relates_to")), Some(&2));
        let sent = requests.lock().unwrap();
        assert_eq!(sent.len(), 2, "one read per kind");
        let blocks = crate::postgrest_filter::or_filter(&[
            crate::postgrest_filter::edge_term("a", "b"),
            crate::postgrest_filter::edge_term("e", "f"),
        ]);
        assert_eq!(
            query_param(&sent[0], "relationship_type").as_deref(),
            Some("eq.blocks")
        );
        assert_eq!(
            query_param(&sent[0], "or").as_deref(),
            Some(blocks.as_str())
        );
        assert_eq!(query_param(&sent[0], "limit").as_deref(), Some("2"));
        assert_eq!(
            query_param(&sent[1], "relationship_type").as_deref(),
            Some("eq.relates_to")
        );
        assert_eq!(query_param(&sent[1], "limit").as_deref(), Some("1"));
        for r in sent.iter() {
            for absent in ["in_node", "out_node", "offset", "order", "id"] {
                assert_eq!(query_param(r, absent), None, "{absent}");
            }
            assert_eq!(r.header("prefer"), None, "no count is asked for");
        }
    }

    /// Of the rows answering one read, the highest `sync_seq` of an edge is reported.
    #[tokio::test]
    async fn typed_edges_present_reports_the_highest_sync_seq() {
        use crate::push::test_server;
        let edges = vec![triple("a", "b", "blocks"), triple("c", "d", "blocks")];
        let page = Value::Array(vec![
            typed_row(1, "a", "b", "blocks", 9),
            typed_row(2, "a", "b", "blocks", 7),
        ])
        .to_string();
        let (base, _s, _r) =
            test_server::spawn_recording(Arc::new(move |_, _| (200, page.clone()))).await;
        let found = writer_with_level(base, crate::typed_wire::EDGE_LEVEL)
            .typed_edges_present("jwt", &edges)
            .await
            .unwrap();
        assert_eq!(found.get(&triple("a", "b", "blocks")), Some(&9));
    }

    /// Many edges are asked about [`EDGES_PER_READ`] at a time, every one of them once, and an
    /// edge held on a later read is found.
    #[tokio::test]
    async fn typed_edges_present_splits_many_edges_into_bounded_reads() {
        use crate::push::test_server;
        let edges: Vec<(String, String, String)> = (0..120)
            .map(|i| triple(&format!("s{i}"), &format!("t{i}"), "blocks"))
            .collect();
        let rows = vec![typed_row(1, "s119", "t119", "blocks", 3)];
        let (base, _s, requests) = test_server::spawn_recording(typed_rows(rows)).await;
        let found = writer_with_level(base, crate::typed_wire::EDGE_LEVEL)
            .typed_edges_present("jwt", &edges)
            .await
            .unwrap();
        assert_eq!(found.get(&triple("s119", "t119", "blocks")), Some(&3));
        let sent = requests.lock().unwrap();
        let limits: Vec<String> = sent
            .iter()
            .map(|r| query_param(r, "limit").unwrap())
            .collect();
        assert_eq!(limits, ["50", "50", "20"]);
        let terms: usize = sent
            .iter()
            .map(|r| query_param(r, "or").unwrap().matches("and(").count())
            .sum();
        assert_eq!(terms, 120, "every edge asked about once");
    }

    /// A typed read is refused rather than trusted when it cannot hold: more rows than edges
    /// asked about, a failed read, or a structural kind (which may hold duplicates), the last
    /// before anything is read.
    #[tokio::test]
    async fn typed_edges_present_refuses_an_answer_it_cannot_trust() {
        use crate::push::test_server;
        let edges = vec![triple("a", "b", "blocks")];
        let page = Value::Array(vec![
            typed_row(1, "a", "b", "blocks", 1),
            typed_row(2, "a", "b", "blocks", 2),
        ])
        .to_string();
        let (base, _s, _r) =
            test_server::spawn_recording(Arc::new(move |_, _| (200, page.clone()))).await;
        let e = writer_with_level(base, crate::typed_wire::EDGE_LEVEL)
            .typed_edges_present("jwt", &edges)
            .await
            .unwrap_err();
        assert!(format!("{e:#}").contains("2 rows answered 1"), "{e:#}");

        let script: Arc<test_server::Script> =
            Arc::new(|_, _| (500, "statement timeout".to_string()));
        let (base, _s, _r) = test_server::spawn_recording(script).await;
        let e = writer_with_level(base, crate::typed_wire::EDGE_LEVEL)
            .typed_edges_present("jwt", &edges)
            .await
            .unwrap_err();
        assert!(format!("{e:#}").contains("HTTP 500"), "{e:#}");

        let (base, seen, _r) = test_server::spawn_recording(typed_rows(vec![])).await;
        let e = writer_with_level(base, crate::typed_wire::EDGE_LEVEL)
            .typed_edges_present(
                "jwt",
                &[triple("a", "b", "blocks"), triple("p", "c", "has_child")],
            )
            .await
            .unwrap_err();
        assert!(format!("{e:#}").contains("not a typed kind"), "{e:#}");
        assert!(seen.lock().unwrap().is_empty(), "nothing read");
    }

    /// A workspace below the edge level is refused before anything is read.
    #[tokio::test]
    async fn typed_edges_present_refuses_a_workspace_below_the_edge_level() {
        use crate::push::test_server;
        let (base, seen, _r) = test_server::spawn_recording(typed_rows(vec![])).await;
        let e = writer_with_level(base, crate::typed_wire::REQUIRED_LEVEL)
            .typed_edges_present("jwt", &[triple("a", "b", "blocks")])
            .await
            .unwrap_err();
        assert!(e.downcast_ref::<WorkspaceNotUpgraded>().is_some(), "{e:#}");
        assert!(seen.lock().unwrap().is_empty());
    }

    /// The reads are at most [`EDGES_PER_READ`] terms and [`EDGE_FILTER_BUDGET`] characters,
    /// keep every term in order, and a term over the budget on its own gets a read of its own.
    /// Fifty edges between uuid ids fit in one read.
    #[test]
    fn edge_read_batches_bound_the_terms_and_the_length() {
        let short: Vec<String> = (0..110).map(|i| format!("t{i}")).collect();
        let sizes: Vec<usize> = edge_read_batches(&short).iter().map(|b| b.len()).collect();
        assert_eq!(sizes, vec![50, 50, 10]);

        let uuid = "00000000-0000-4000-8000-000000000001";
        let uuids: Vec<String> = (0..EDGES_PER_READ)
            .map(|_| crate::postgrest_filter::edge_term(uuid, uuid))
            .collect();
        assert_eq!(edge_read_batches(&uuids).len(), 1);

        let long: Vec<String> = (0..5).map(|_| "x".repeat(2000)).collect();
        let batches = edge_read_batches(&long);
        assert!(batches
            .iter()
            .all(|b| b.iter().map(|t| t.len() + 1).sum::<usize>() <= EDGE_FILTER_BUDGET));
        assert_eq!(batches.concat(), long);

        let huge = vec![
            "a".to_string(),
            "y".repeat(EDGE_FILTER_BUDGET * 2),
            "b".to_string(),
        ];
        let sizes: Vec<usize> = edge_read_batches(&huge).iter().map(|b| b.len()).collect();
        assert_eq!(sizes, vec![1, 1, 1]);
        assert!(edge_read_batches(&[]).is_empty());
    }

    /// The id the push derives is the one the cloud function `member_of_edge_id` derives
    /// (namespace and `collection:member:member_of` name), pinned so a drift fails here.
    #[test]
    fn member_of_edge_id_is_deterministic_and_order_sensitive() {
        assert_eq!(member_of_edge_id("c", "m"), member_of_edge_id("c", "m"));
        assert_ne!(member_of_edge_id("c", "m"), member_of_edge_id("m", "c"));
    }

    /// A gate with chat sync on and the member's private collection known.
    fn on_gate(created_here: &[&str]) -> ChatGate {
        let setting = crate::chat_policy::ChatSyncSetting::unknown();
        setting.set_read(Some(true));
        setting.set_private_collection(Some(PRIVATE));
        for id in created_here {
            setting.record_created_here(id);
        }
        ChatGate::by_type_only().with_setting(setting)
    }

    const PRIVATE: &str = "eeeeeeee-0000-0000-0000-00000000000a";

    /// With chat sync on, a chat created in this database is sent, FILED INTO THE
    /// MEMBER'S PRIVATE COLLECTION whatever collection the caller named, and its
    /// machine-bound properties are still stripped by the schema's `local_only` flag
    /// (the row builder), not by name.
    #[tokio::test]
    async fn with_chat_sync_on_a_chat_created_here_is_sent_into_the_private_collection() {
        let gate = on_gate(&["chat-1"]);
        gate.note_chat("chat-1");
        let (writer, requests) = recording_writer(gate).await;
        writer
            .typed_wire()
            .set_level(crate::typed_wire::REQUIRED_LEVEL);
        let _ = writer
            .insert_node_with_member_of("jwt", &chat_row(), "c-1", 1)
            .await;
        let seen = requests.lock().unwrap();
        assert_eq!(seen.len(), 1, "the chat reached the cloud");
        let body: Value = serde_json::from_str(&seen[0].body).unwrap();
        assert_eq!(
            body["p_collection_id"], PRIVATE,
            "filed into the private collection, not the one the caller named"
        );
    }

    /// An admitted chat waits for the workspace to report the type family, whatever the
    /// recorded private collection says: the collection id outlives the session and the
    /// probe starts again at level 0. Every writer method that can carry an admitted chat
    /// holds it back below the required level, and sends it at the required level.
    #[tokio::test]
    async fn an_admitted_chat_is_held_back_until_the_workspace_reports_the_type_family() {
        let gate = on_gate(&["chat-1"]);
        gate.note_chat("chat-1");
        let (writer, requests) = recording_writer(gate).await;
        writer.typed_wire().set_level(0);
        assert!(!writer.typed_wire().is_upgraded());
        let e = writer
            .insert_node_with_member_of("jwt", &chat_row(), "c-1", 1)
            .await
            .unwrap_err();
        assert!(is_awaiting(&e), "insert_node_with_member_of: {e:#}");
        let e = writer.insert_node("jwt", &chat_row(), 1).await.unwrap_err();
        assert!(is_awaiting(&e), "insert_node: {e:#}");
        let e = writer
            .update_node("jwt", "chat-1", &chat_row(), 1, 2)
            .await
            .unwrap_err();
        assert!(is_awaiting(&e), "update_node: {e:#}");
        let e = writer.delete_node("jwt", "chat-1").await.unwrap_err();
        assert!(is_awaiting(&e), "delete_node: {e:#}");
        let e = writer
            .ensure_member_of("jwt", "chat-1", PRIVATE, None)
            .await
            .unwrap_err();
        assert!(is_awaiting(&e), "ensure_member_of: {e:#}");
        assert!(
            requests.lock().unwrap().is_empty(),
            "nothing reached the cloud below the required level: {:?}",
            requests.lock().unwrap()
        );
        writer
            .typed_wire()
            .set_level(crate::typed_wire::REQUIRED_LEVEL);
        let _ = writer
            .insert_node_with_member_of("jwt", &chat_row(), "c-1", 1)
            .await;
        assert_eq!(
            requests.lock().unwrap().len(),
            1,
            "the chat is sent once the workspace is typed"
        );
    }

    /// An admitted chat's edges may lead only into the member's private collection or to
    /// another part of the same chat. A membership of any other collection, a has_child
    /// under a shared page and a mention of a note are refused before any request; the
    /// chat's own filing and its edge to a message are sent.
    #[tokio::test]
    async fn an_admitted_chats_edges_stay_inside_the_chat_and_its_private_collection() {
        let gate = on_gate(&["chat-1", "msg-1"]);
        gate.note_chat("chat-1");
        gate.note_chat("msg-1");
        let (writer, requests) = recording_writer(gate).await;
        writer
            .typed_wire()
            .set_level(crate::typed_wire::REQUIRED_LEVEL);
        let edge = |kind: &str, i: &str, o: &str| json!({ "id": "e", "in_node": i, "out_node": o, "relationship_type": kind, "properties": {} });
        // Refused: no request may leave.
        let e = writer
            .ensure_member_of("jwt", "chat-1", "shared-coll", None)
            .await
            .unwrap_err();
        assert!(is_withheld(&e), "member_of a shared collection: {e:#}");
        let e = writer
            .insert_relationship("jwt", &edge("has_child", "shared-page", "chat-1"))
            .await
            .unwrap_err();
        assert!(is_withheld(&e), "has_child under a shared page: {e:#}");
        let e = writer
            .insert_relationship("jwt", &edge("mention", "chat-1", "some-note"))
            .await
            .unwrap_err();
        assert!(is_withheld(&e), "a mention of a note: {e:#}");
        let e = writer
            .insert_relationship("jwt", &edge("has_child", PRIVATE, "chat-1"))
            .await
            .unwrap_err();
        assert!(
            is_withheld(&e),
            "has_child under the private collection: {e:#}"
        );
        let prefixed = format!("node:{PRIVATE}");
        let e = writer
            .insert_relationship("jwt", &edge("has_child", &prefixed, "chat-1"))
            .await
            .unwrap_err();
        assert!(is_withheld(&e), "a prefixed private collection id: {e:#}");
        let e = writer
            .delete_member_of("jwt", "chat-1", "shared-coll")
            .await
            .unwrap_err();
        assert!(
            is_withheld(&e),
            "delete member_of a shared collection: {e:#}"
        );
        let e = writer
            .member_of_edges_present("jwt", &[("chat-1".to_string(), "shared-coll".to_string())])
            .await
            .unwrap_err();
        assert!(
            is_withheld(&e),
            "probe member_of a shared collection: {e:#}"
        );
        assert!(
            requests.lock().unwrap().is_empty(),
            "nothing was sent: {:?}",
            requests.lock().unwrap()
        );
        // Allowed.
        writer
            .ensure_member_of("jwt", "chat-1", PRIVATE, None)
            .await
            .expect("the chat's filing");
        writer
            .insert_relationship("jwt", &edge("has_child", "chat-1", "msg-1"))
            .await
            .expect("the chat's edge to its message");
        assert_eq!(requests.lock().unwrap().len(), 2);
    }

    /// With chat sync on, a chat this database did not create (it came from the cloud)
    /// is still refused before any request, and so is a created one when the private
    /// collection is not known.
    #[tokio::test]
    async fn with_chat_sync_on_a_foreign_chat_or_no_private_collection_sends_nothing() {
        // On, but not created here.
        let (writer, requests) = recording_writer(on_gate(&[])).await;
        writer.chat_gate().note_chat("chat-1");
        let e = writer
            .insert_node_with_member_of("jwt", &chat_row(), "c-1", 1)
            .await
            .unwrap_err();
        assert!(is_withheld(&e), "{e:#}");
        // Created here, but no private collection.
        let gate = on_gate(&["chat-1"]);
        gate.setting().set_private_collection(None);
        let (writer, requests2) = recording_writer(gate).await;
        let e = writer
            .insert_node_with_member_of("jwt", &chat_row(), "c-1", 1)
            .await
            .unwrap_err();
        assert!(is_withheld(&e), "{e:#}");
        assert!(requests.lock().unwrap().is_empty());
        assert!(requests2.lock().unwrap().is_empty());
    }

    /// A private collection that is missing in the cloud is never seeded as a
    /// placeholder (an open collection would end up holding a chat): the push fails.
    #[tokio::test]
    async fn a_missing_private_collection_is_not_seeded_as_a_placeholder() {
        use crate::push::test_server;
        let gate = on_gate(&["chat-1"]);
        let script: Arc<test_server::Script> = Arc::new(|_, path| {
            if path.ends_with("/rpc/insert_node_with_member_of") {
                (
                    409,
                    format!(
                        r#"{{"code":"23503","message":"insert or update on table \"relationships\" violates foreign key constraint","details":"Key (in_node)=({PRIVATE}) is not present in table \"nodes\"."}}"#
                    ),
                )
            } else {
                (201, String::new())
            }
        });
        let (base, seen, _requests) = test_server::spawn_recording(script).await;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(EchoGuard::new()),
        )
        .with_chat_gate(gate);
        let out = writer
            .insert_node_with_member_of("jwt", &chat_row(), "c-1", 1)
            .await;
        assert!(
            !matches!(out, Ok(InsertNodeOutcome::Inserted { .. })),
            "{out:?}"
        );
        let paths = seen.lock().unwrap().clone();
        assert_eq!(
            paths,
            vec!["/rest/v1/rpc/insert_node_with_member_of".to_string()],
            "no placeholder collection was written and no retry made: {paths:?}"
        );
    }

    /// More than a hundred ids are asked in batches of at most a hundred, and the answers
    /// of every batch are gathered.
    #[tokio::test]
    async fn deleted_node_ids_asks_in_batches_of_a_hundred_and_gathers_every_answer() {
        // The ids a request names (`n` and three digits), in order.
        fn named(path: &str) -> Vec<String> {
            let query = path.split("id=in.").nth(1).unwrap_or_default();
            let bytes = query.as_bytes();
            (0..bytes.len().saturating_sub(3))
                .filter(|&i| bytes[i] == b'n' && bytes[i + 1..i + 4].iter().all(u8::is_ascii_digit))
                .map(|i| query[i..i + 4].to_string())
                .collect()
        }
        // Each request is answered with the first id it names as deleted.
        let script: Arc<crate::push::test_server::Script> = Arc::new(|_, path| {
            let first = named(path).into_iter().next().unwrap_or_default();
            (200, format!(r#"[{{"id":"{first}"}}]"#))
        });
        let (base, _seen, requests) = crate::push::test_server::spawn_recording(script).await;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(EchoGuard::new()),
        );
        let ids: Vec<String> = (0..250).map(|i| format!("n{i:03}")).collect();

        let deleted = writer.deleted_node_ids("jwt", &ids).await.unwrap();

        let sent = requests.lock().unwrap();
        assert_eq!(sent.len(), 3, "100 + 100 + 50");
        for (request, size) in sent.iter().zip([100, 100, 50]) {
            assert_eq!(
                named(&request.head).len(),
                size,
                "a request names at most a hundred ids: {}",
                request.head
            );
        }
        assert_eq!(
            deleted,
            ["n000", "n100", "n200"]
                .iter()
                .map(|s| s.to_string())
                .collect(),
            "every batch's answer is kept"
        );
    }

    /// An edge whose gate cannot answer yet is skipped and counted as held, not sent and
    /// not a failure; the others in the batch are sent.
    #[tokio::test]
    async fn a_batch_edge_delete_counts_the_edges_the_gate_holds() {
        let gate = on_gate(&["chat-1", "msg-1"]);
        gate.note_chat("chat-1");
        gate.note_chat("msg-1");
        let (writer, requests) = recording_writer(gate).await;
        writer.typed_wire().set_level(0);
        assert!(!writer.typed_wire().is_upgraded());
        let edges = vec![
            (
                "e-held".to_string(),
                "chat-1".to_string(),
                "msg-1".to_string(),
            ),
            ("e-plain".to_string(), "n-1".to_string(), "n-2".to_string()),
        ];

        let outcome = writer
            .delete_relationships_batch("jwt", &edges)
            .await
            .unwrap();

        assert_eq!(outcome.answered, vec!["e-plain".to_string()]);
        assert_eq!(outcome.held, 1);
        assert_eq!(requests.lock().unwrap().len(), 1);

        let only_held = writer
            .delete_relationships_batch("jwt", &edges[..1])
            .await
            .unwrap();
        assert_eq!((only_held.answered.len(), only_held.held), (0, 1));
        assert_eq!(requests.lock().unwrap().len(), 1, "nothing more was sent");
    }

    /// An ordinary node and edge are untouched by the gate.
    #[tokio::test]
    async fn an_ordinary_node_and_edge_are_sent() {
        let (writer, requests) = recording_writer(ChatGate::by_type_only()).await;
        let note = json!({ "id": "n-1", "node_type": "text", "content": "hello", "version": 1 });
        let _ = writer
            .insert_node_with_member_of("jwt", &note, "c-1", 1)
            .await;
        let edge = json!({ "id": "e", "in_node": "n-1", "out_node": "n-2", "relationship_type": "has_child", "properties": {} });
        let _ = writer.insert_relationship("jwt", &edge).await;
        assert!(requests.lock().unwrap().len() >= 2);
    }

    /// A row with a value for a user custom field is sent with the field's definition under
    /// `properties._declares`, on every write path; a row with no custom value is sent exactly
    /// as it was built.
    #[tokio::test]
    async fn a_row_with_a_custom_value_is_sent_with_its_definition() {
        use crate::chat_policy::test_support::local_store;
        let (_dir, ns) = local_store().await;
        nodespace_core::schema::handle_update_schema(
            &ns,
            json!({ "schema_id": "decision", "add_fields": [{ "name": "work_status", "type": "text" }] }),
        )
        .await
        .unwrap();
        let (writer, requests) = recording_writer(ChatGate::by_type_only()).await;
        let writer = writer.with_built_in_gate(BuiltInGate::new(ns));
        let with = json!({ "id": "d-1", "node_type": "decision", "content": "x", "version": 1,
                           "properties": { "decision": { "work_status": "open" } } });
        let without = json!({ "id": "d-2", "node_type": "decision", "content": "x", "version": 1,
                              "properties": { "decision": {} } });
        let _ = writer.insert_node("jwt", &with, 1).await;
        let _ = writer.insert_node("jwt", &without, 1).await;
        let _ = writer.update_node("jwt", "d-1", &with, 1, 2).await;
        let _ = writer
            .insert_node_with_member_of("jwt", &with, "c-1", 1)
            .await;
        let _ = writer.insert_plain_node("jwt", &with, 1).await;
        let seen = requests.lock().unwrap();
        let bodies: Vec<Value> = seen
            .iter()
            .filter_map(|r| serde_json::from_str(&r.body).ok())
            .collect();
        let carried = |v: &Value| {
            let node = v.get("p_node").unwrap_or(v);
            node["properties"].get(crate::declarations::KEY).cloned()
        };
        let with_decl = bodies.iter().filter(|b| carried(b).is_some()).count();
        assert_eq!(
            with_decl, 4,
            "insert, patch, atomic insert and plain insert: {bodies:?}"
        );
        let sent = bodies.iter().find_map(carried).unwrap();
        assert_eq!(sent["fields"][0]["field"]["name"], "work_status");
        assert!(
            bodies.iter().any(
                |b| b["id"] == "d-2" && b["properties"].get(crate::declarations::KEY).is_none()
            ),
            "a row with no custom value is sent as it is"
        );
    }

    /// A row holding more custom values than one row may send a definition for is sent with
    /// the capped definition (never none, never more than the cap).
    #[tokio::test]
    async fn a_row_over_the_definition_cap_is_sent_with_the_capped_definition() {
        use crate::chat_policy::test_support::local_store;
        let (_dir, ns) = local_store().await;
        let n = crate::declarations::MAX_ENTRIES + 8;
        let fields: Vec<Value> = (0..n)
            .map(|i| json!({ "name": format!("f{i:03}"), "type": "text" }))
            .collect();
        nodespace_core::schema::handle_update_schema(
            &ns,
            json!({ "schema_id": "decision", "add_fields": fields }),
        )
        .await
        .unwrap();
        let held: serde_json::Map<String, Value> =
            (0..n).map(|i| (format!("f{i:03}"), json!("v"))).collect();
        let (writer, requests) = recording_writer(ChatGate::by_type_only()).await;
        let writer = writer.with_built_in_gate(BuiltInGate::new(ns));
        let row = json!({ "id": "d-9", "node_type": "decision", "content": "x", "version": 1,
                          "properties": { "decision": held } });
        let _ = writer.insert_node("jwt", &row, 1).await;
        let seen = requests.lock().unwrap();
        let body: Value = serde_json::from_str(&seen[0].body).unwrap();
        let sent = body["properties"][crate::declarations::KEY]["fields"]
            .as_array()
            .unwrap()
            .len();
        assert_eq!(sent, crate::declarations::MAX_ENTRIES);
    }

    /// A mention edge from a note to a chat would reveal the chat's existence; it is
    /// refused like any edge with a chat at an end. (Core refuses to create one, and
    /// the push never builds one; the writer holds the line regardless.) The note's
    /// own row, which only quotes the chat's id in its text, is sent whole.
    #[tokio::test]
    async fn a_mention_edge_to_a_chat_is_refused_and_the_note_is_sent() {
        let (writer, requests) = recording_writer(ChatGate::by_type_only()).await;
        // The chat was seen locally (as the gate sees any chat the first time it appears).
        writer.chat_gate().note_chat("chat-1");
        let mention = json!({
            "id": "m-1", "in_node": "n-1", "out_node": "chat-1",
            "relationship_type": "mentions", "properties": {}
        });
        let e = writer
            .insert_relationship("jwt", &mention)
            .await
            .unwrap_err();
        assert!(is_withheld(&e), "{e:#}");
        assert!(requests.lock().unwrap().is_empty());
        let note = json!({
            "id": "n-1", "node_type": "text", "version": 1,
            "content": "see nodespace://chat-1", "properties": {}
        });
        let _ = writer
            .insert_node_with_member_of("jwt", &note, "c-1", 1)
            .await;
        assert_eq!(requests.lock().unwrap().len(), 1, "the note itself is sent");
    }

    /// A mention row never changes once written, so a repeat must not write it again:
    /// the request is a plain INSERT, which leaves an existing row alone.
    #[tokio::test]
    async fn an_immutable_edge_is_sent_as_a_plain_insert() {
        let (writer, requests) = recording_writer(ChatGate::by_type_only()).await;
        let mention = json!({
            "id": "m-1", "in_node": "n-1", "out_node": "n-2",
            "relationship_type": "mentions", "properties": {}
        });
        writer
            .insert_immutable_relationship("jwt", &mention)
            .await
            .unwrap();
        let sent = requests.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert!(
            sent[0].head.starts_with("POST /rest/v1/relationships "),
            "{}",
            sent[0].head
        );
        assert_eq!(sent[0].header("prefer"), Some("return=minimal"));
    }

    /// The gates judge an immutable edge like any other: an edge touching a chat, or a
    /// built-in item, never leaves the device.
    #[tokio::test]
    async fn an_immutable_edge_touching_a_chat_or_a_built_in_item_is_refused_before_any_request() {
        use crate::built_in_policy::test_support::{device_only, put};
        use crate::chat_policy::test_support::local_store;
        let (_dir, ns) = local_store().await;
        let seeded = put(&ns, "tool-native", "seeded", None, device_only()).await;
        let own = put(&ns, "text", "mine", None, json!({})).await;
        let (writer, requests) = recording_writer(ChatGate::by_type_only()).await;
        let writer = writer.with_built_in_gate(BuiltInGate::new(ns));
        writer.chat_gate().note_chat("chat-1");
        let edge = |from: &str, to: &str| {
            json!({
                "id": "m-1", "in_node": from, "out_node": to,
                "relationship_type": "mentions", "properties": {}
            })
        };

        let e = writer
            .insert_immutable_relationship("jwt", &edge("chat-1", &own))
            .await
            .unwrap_err();
        assert!(is_withheld(&e), "chat source: {e:#}");
        let e = writer
            .insert_immutable_relationship("jwt", &edge(&own, "chat-1"))
            .await
            .unwrap_err();
        assert!(is_withheld(&e), "chat target: {e:#}");
        let e = writer
            .insert_immutable_relationship("jwt", &edge(&own, &seeded))
            .await
            .unwrap_err();
        assert!(e.downcast_ref::<BuiltInWithheld>().is_some(), "{e:#}");
        assert!(requests.lock().unwrap().is_empty(), "nothing was sent");
    }

    /// How the mention sweep reads each refusal: final ones settle, not-yet ones hold,
    /// anything else is a fault for the retry timer.
    #[test]
    fn a_refused_mention_edge_is_settled_held_or_a_fault() {
        let id = || "n-1".to_string();
        let settled = [
            anyhow::Error::new(ChatWithheld { id: id() }),
            anyhow::Error::new(BuiltInWithheld { id: id() }),
            anyhow::Error::new(CheckViolation {
                status: 400,
                body: "{}".into(),
            }),
        ];
        for e in &settled {
            assert_eq!(mention_refusal(e), Some(MentionRefusal::Settled), "{e:#}");
        }
        let held = [
            anyhow::Error::new(FkViolation {
                status: 409,
                body: "{}".into(),
            }),
            anyhow::Error::new(ChatNotClassified { id: id() }),
            anyhow::Error::new(ChatAwaitingTypedWorkspace { id: id() }),
            anyhow::Error::new(BuiltInNotClassified { id: id() }),
        ];
        for e in &held {
            assert_eq!(mention_refusal(e), Some(MentionRefusal::Held), "{e:#}");
        }
        assert_eq!(mention_refusal(&anyhow::anyhow!("connection reset")), None);
    }

    // ── The built-in backstop (ADR-037) ──────────────────────────────────────────

    /// The writer is the last check: a built-in item, an edge to one, or a subject the
    /// local store cannot classify is refused before any request, whatever path called.
    #[tokio::test]
    async fn the_writer_refuses_a_built_in_item_before_any_request() {
        use crate::built_in_policy::test_support::{device_only, put};
        use crate::chat_policy::test_support::local_store;
        let (_dir, ns) = local_store().await;
        let root = put(&ns, "tool-native", "seeded", None, device_only()).await;
        let own = put(&ns, "text", "mine", None, json!({})).await;
        let (writer, requests) = recording_writer(ChatGate::by_type_only()).await;
        let writer = writer.with_built_in_gate(BuiltInGate::new(ns));
        let withheld = |e: &anyhow::Error| e.downcast_ref::<BuiltInWithheld>().is_some();

        let row = json!({"id": root, "node_type": "text", "content": "x", "version": 1});
        let e = writer.insert_node("jwt", &row, 1).await.unwrap_err();
        assert!(withheld(&e), "insert_node: {e:#}");
        let e = writer
            .update_node("jwt", &root, &json!({"content": "y"}), 1, 2)
            .await
            .unwrap_err();
        assert!(withheld(&e), "update_node: {e:#}");
        let e = writer.delete_node("jwt", &root).await.unwrap_err();
        assert!(withheld(&e), "delete_node: {e:#}");
        let edge =
            json!({"id": "e", "in_node": own, "out_node": root, "relationship_type": "extends"});
        let e = writer.insert_relationship("jwt", &edge).await.unwrap_err();
        assert!(withheld(&e), "insert_relationship: {e:#}");
        assert!(requests.lock().unwrap().is_empty(), "nothing was sent");

        // The person's own node still goes out.
        writer.delete_node("jwt", &own).await.expect("own node");
        assert_eq!(requests.lock().unwrap().len(), 1);
    }

    /// A contact goes through the same last check as any node: one the built-in gate
    /// withholds is refused before any request, while an ordinary contact is sent.
    #[tokio::test]
    async fn a_contact_is_judged_by_the_built_in_backstop_before_it_is_sent() {
        use crate::built_in_policy::test_support::{device_only, put};
        use crate::chat_policy::test_support::local_store;
        use crate::push::supabase::LocalParent;
        let (_dir, ns) = local_store().await;
        let seeded = put(&ns, "tool-native", "a tool", None, device_only()).await;
        let own = put(&ns, "person", "", None, json!({})).await;
        let (writer, requests) = recording_writer(ChatGate::by_type_only()).await;
        let writer = writer.with_built_in_gate(BuiltInGate::new(ns));

        let row = json!({"id": seeded, "node_type": "person", "content": "x", "version": 1});
        let e = writer
            .insert_new_node("jwt", &row, "c-1", 1, &LocalParent::Root, None)
            .await
            .unwrap_err();
        assert!(e.downcast_ref::<BuiltInWithheld>().is_some(), "{e:#}");
        assert!(requests.lock().unwrap().is_empty(), "nothing was sent");

        let row = json!({"id": own, "node_type": "person", "content": "x", "version": 1});
        writer
            .insert_new_node("jwt", &row, "c-1", 1, &LocalParent::Root, None)
            .await
            .expect("an ordinary contact is sent");
        assert_eq!(requests.lock().unwrap().len(), 1);
    }

    /// A person classified as part of an admitted chat would have to be filed into the
    /// private collection, which a plain contact insert cannot do: it is refused as a
    /// chat rather than sent unfiled.
    #[tokio::test]
    async fn a_person_that_is_part_of_an_admitted_chat_is_not_sent_unfiled() {
        use crate::push::supabase::LocalParent;
        let setting = crate::chat_policy::ChatSyncSetting::unknown();
        setting.set_read(Some(true));
        setting.set_private_collection(Some("coll-1"));
        let gate = ChatGate::by_type_only().with_setting(setting);
        gate.record_created_here("p-1", Some("ai-chat-pty")).await;
        let script: Arc<crate::push::test_server::Script> =
            Arc::new(|_, _| (200, "[]".to_string()));
        let (base, _seen, requests) = crate::push::test_server::spawn_recording(script).await;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test").with_typed_wire(
                crate::typed_wire::TypedWire::with_level(crate::typed_wire::REQUIRED_LEVEL),
            ),
            Arc::new(EchoGuard::new()),
        )
        .with_chat_gate(gate);
        let row = json!({"id": "p-1", "node_type": "person", "content": "x", "version": 1});
        let e = writer
            .insert_new_node("jwt", &row, "c-1", 1, &LocalParent::Root, None)
            .await
            .unwrap_err();
        assert!(is_withheld(&e), "{e:#}");
        assert!(requests.lock().unwrap().is_empty(), "nothing was sent");
    }

    #[tokio::test]
    async fn the_writer_refuses_what_the_store_cannot_classify_as_not_final() {
        let (writer, requests) = recording_writer(ChatGate::by_type_only()).await;
        let writer = writer.with_built_in_gate(BuiltInGate::with_unreadable_store());
        let e = writer.delete_node("jwt", "n-1").await.unwrap_err();
        assert!(
            e.downcast_ref::<BuiltInNotClassified>().is_some()
                && e.downcast_ref::<BuiltInWithheld>().is_none(),
            "{e:#}"
        );
        assert!(requests.lock().unwrap().is_empty());
    }

    /// Source-level guard: every public method of the writer that sends a request
    /// begins by naming its subject to the chat gate. A method added later without
    /// that call fails here, so the "every push path" claim cannot silently erode.
    #[test]
    fn every_public_writer_method_consults_the_chat_gate() {
        let src = include_str!("postgrest.rs");
        let impl_start = src
            .find("impl PostgrestWriter {")
            .expect("the writer impl block");
        let impl_src = &src[impl_start..];
        let impl_end = impl_src.find("\n}\n").expect("end of the impl block");
        let impl_src = &impl_src[..impl_end];
        let mut methods = 0;
        for chunk in impl_src.split("\n    pub async fn ").skip(1) {
            let name = chunk.split(['(', '<']).next().unwrap_or_default();
            // The body ends at the next method of the block, so a chunk is one method.
            let body = chunk.split("\n    async fn ").next().unwrap_or(chunk);
            methods += 1;
            assert!(
                body.contains("self.permit"),
                "PostgrestWriter::{name} sends a request without consulting the chat gate"
            );
        }
        assert!(
            methods >= 11,
            "the guard saw {methods} methods; the parse is off"
        );
        // The first-insert method has three arms; the person arm is judged on its own.
        let person_arm = impl_src
            .split("_ if is_person => {")
            .nth(1)
            .and_then(|rest| rest.split("LocalParent::Root =>").next())
            .expect("the person arm of insert_new_node");
        assert!(
            person_arm.contains("self.permit"),
            "insert_new_node's person arm sends a row without consulting the gate"
        );
    }

    // ---- one wire shape, and nothing written to a workspace that does not read it ----

    /// The first line of each request the server saw, with its body.
    fn sent(
        requests: &std::sync::Mutex<Vec<crate::push::test_server::Recorded>>,
    ) -> Vec<(String, String)> {
        requests
            .lock()
            .unwrap()
            .iter()
            .map(|r| {
                let line = r.head.lines().next().unwrap_or_default();
                let mut parts = line.split(' ');
                let (method, path) = (parts.next().unwrap_or(""), parts.next().unwrap_or(""));
                (format!("{method} {path}"), r.body.clone())
            })
            .collect()
    }

    fn owner_row() -> Value {
        json!({
            "id": "c1", "node_type": "collection", "content": "Mine", "version": 1,
            "properties": { "collection": { "owner_person_id": "p-1" } }
        })
    }

    /// The answer to the conflict probe (`GET /nodes?id=eq.…`): the row as the cloud holds it,
    /// at `version`, with the content columns the probe selects.
    fn probe_body(version: i64, node_type: &str, properties: Value) -> String {
        json!([{
            "version": version,
            "modified_at": "2020-01-01T00:00:00Z",
            "is_deleted": false,
            "content": "x",
            "properties": properties,
            "node_type": node_type,
            "lifecycle_status": "active",
        }])
        .to_string()
    }

    fn member_edge() -> Value {
        json!({
            "id": "e1", "in_node": "c1", "out_node": "n1", "relationship_type": "member_of",
            "properties": { "permission": "modify", "sync": { "permission": "modify" } }
        })
    }

    /// What each write path of the writer sends to a workspace at the required level: a
    /// collection as `collection` with the owner under its bare key, and no top-level tier
    /// on a `member_of` edge. No request names a retired subtype or a prefixed key.
    #[tokio::test]
    async fn every_write_path_sends_the_one_shape() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
            "/rest/v1/rpc/insert_node_with_member_of"
            | "/rest/v1/nodes"
            | "/rest/v1/relationships" => (201, String::new()),
            // The conflict probe selects columns; the PATCH carries the OCC filter instead.
            p if p.starts_with("/rest/v1/nodes") && p.contains("select=") => (
                200,
                probe_body(1, "collection", owner_row()["properties"].clone()),
            ),
            p if p.starts_with("/rest/v1/nodes") => (200, r#"[{"version":2}]"#.to_string()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let writer = writer_with_level(base, crate::typed_wire::REQUIRED_LEVEL);
        let device = owner_row();
        writer.insert_node("jwt", &device, 1).await.unwrap();
        writer
            .insert_node_with_member_of("jwt", &device, "", 1)
            .await
            .unwrap();
        writer
            .update_node(
                "jwt",
                "c1",
                &json!({ "node_type": "collection", "content": "T2",
                    "properties": { "collection": { "owner_person_id": "p-1" } } }),
                1,
                2,
            )
            .await
            .unwrap();
        writer
            .insert_relationship("jwt", &member_edge())
            .await
            .unwrap();
        let writes: Vec<(String, String)> = sent(&requests)
            .into_iter()
            .filter(|(l, _)| !l.starts_with("GET"))
            .collect();
        assert_eq!(writes.len(), 4, "{writes:?}");
        for (line, body) in &writes {
            assert!(
                !body.contains("sync-collection")
                    && !body.contains("sync-person")
                    && !body.contains("plugin:"),
                "{line}: {body}"
            );
        }
        for (line, body) in &writes[..3] {
            let body: Value = serde_json::from_str(body).unwrap();
            let body = body.get("p_node").unwrap_or(&body);
            assert_eq!(body["node_type"], "collection", "{line}");
            assert_eq!(
                body["properties"]["collection"]["owner_person_id"], "p-1",
                "{line}"
            );
        }
        let edge: Value = serde_json::from_str(&writes[3].1).unwrap();
        assert!(edge["properties"].get("permission").is_none(), "{edge}");
        assert_eq!(edge["properties"]["sync"]["permission"], "modify");
    }

    /// Below the required level, with no answer, with an absent function, or with an answer
    /// that is no longer trusted and cannot be refreshed, no write path sends anything: not
    /// the bare shape, not a legacy one. The probe is the only request made.
    #[tokio::test]
    async fn no_write_path_sends_anything_to_a_workspace_that_is_not_upgraded() {
        use crate::push::supabase::LocalParent;
        use crate::push::test_server;
        // (label, level answered now, trusted age of that answer)
        enum Setup {
            Level(i64),
            NoAnswerCloudDown,
            StaleCloudDown,
            AbsentFunction,
        }
        for (label, setup) in [
            ("level 0", Setup::Level(0)),
            ("level 1", Setup::Level(1)),
            ("level 2", Setup::Level(2)),
            ("no answer, cloud down", Setup::NoAnswerCloudDown),
            ("stale answer, cloud down", Setup::StaleCloudDown),
            ("function absent", Setup::AbsentFunction),
        ] {
            let script: Arc<test_server::Script> = Arc::new(|_, path| {
                if path == "/rest/v1/rpc/typed_wire_level" {
                    (404, r#"{"code":"PGRST202"}"#.to_string())
                } else {
                    (500, format!("a write was sent: {path}"))
                }
            });
            let (base, _seen, requests) = test_server::spawn_recording(script).await;
            let writer = match setup {
                Setup::Level(l) => writer_with_level(base, l),
                Setup::NoAnswerCloudDown => {
                    // Nothing listens on this port: the workspace cannot be asked.
                    writer_unanswered("http://127.0.0.1:1".to_string())
                }
                Setup::StaleCloudDown => {
                    let w = writer_with_level(
                        "http://127.0.0.1:1".to_string(),
                        crate::typed_wire::REQUIRED_LEVEL,
                    );
                    w.typed_wire().backdate_answer(
                        crate::typed_wire::ANSWER_TTL + std::time::Duration::from_secs(1),
                    );
                    w
                }
                Setup::AbsentFunction => writer_unanswered(base),
            };
            let row = owner_row();
            let person = json!({ "id": "p1", "node_type": "person", "content": "", "version": 1 });
            let results: Vec<(&str, anyhow::Result<()>)> = vec![
                (
                    "insert_node",
                    writer.insert_node("jwt", &row, 1).await.map(|_| ()),
                ),
                (
                    "update_node",
                    writer
                        .update_node("jwt", "c1", &json!({ "content": "x" }), 1, 2)
                        .await
                        .map(|_| ()),
                ),
                (
                    "insert_node_with_member_of",
                    writer
                        .insert_node_with_member_of("jwt", &row, "c", 1)
                        .await
                        .map(|_| ()),
                ),
                (
                    "insert_new_node",
                    writer
                        .insert_new_node("jwt", &row, "c", 1, &LocalParent::Root, None)
                        .await
                        .map(|_| ()),
                ),
                (
                    "insert_new_node (person)",
                    writer
                        .insert_new_node("jwt", &person, "c", 1, &LocalParent::Root, None)
                        .await
                        .map(|_| ()),
                ),
                (
                    "insert_relationship",
                    writer
                        .insert_relationship("jwt", &member_edge())
                        .await
                        .map(|_| ()),
                ),
                (
                    "ensure_member_of",
                    writer
                        .ensure_member_of("jwt", "n1", "c1", None)
                        .await
                        .map(|_| ()),
                ),
            ];
            for (name, res) in results {
                let err = res.expect_err(&format!("{label}: {name} must refuse"));
                let refusal = err
                    .downcast_ref::<WorkspaceNotUpgraded>()
                    .unwrap_or_else(|| panic!("{label}: {name}: {err:#}"));
                let text = refusal.to_string();
                assert!(
                    text.contains("has not been upgraded for this version of Sync")
                        || text.contains("could not be checked"),
                    "{label}: {name}: {text}"
                );
            }
            let not_probes: Vec<_> = sent(&requests)
                .into_iter()
                .filter(|(l, _)| !l.contains("typed_wire_level"))
                .collect();
            assert!(
                not_probes.is_empty(),
                "{label}: something other than the probe was sent: {not_probes:?}"
            );
        }
    }

    /// A device on an expired token cannot ask the workspace its version: the refusal
    /// names the expired sign-in (not just "could not be checked"), is recognised as one
    /// wherever it is logged, and a later answer clears the reason.
    #[tokio::test]
    async fn a_write_on_an_expired_token_says_the_sign_in_expired() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
            "/rest/v1/rpc/typed_wire_level" => (
                401,
                r#"{"code":"PGRST303","details":null,"hint":null,"message":"JWT expired"}"#
                    .to_string(),
            ),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, _seen, _requests) = test_server::spawn_recording(script).await;
        let writer = writer_unanswered(base);
        let err = writer
            .ensure_member_of("jwt", "n1", "c1", None)
            .await
            .expect_err("an expired token is refused");
        let refusal = err.downcast_ref::<WorkspaceNotUpgraded>().unwrap();
        assert!(refusal.sign_in_expired);
        let text = format!("{err:#}");
        assert!(text.contains("sign-in has expired"), "{text}");
        assert!(crate::auth::says_jwt_expired(&text), "{text}");
    }

    fn writer_unanswered(base: String) -> PostgrestWriter {
        PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test"),
            Arc::new(EchoGuard::new()),
        )
    }

    /// The `23505` PostgREST returns for a row already held under the edge's id.
    /// As PostgREST sends it to a caller under row-level security: no `details`, the constraint
    /// named only in `message`.
    const EDGE_PKEY_BODY: &str = r#"{"code":"23505","details":null,"hint":null,"message":"duplicate key value violates unique constraint \"relationships_pkey\""}"#;
    /// The row-level-security refusal of an edge INSERT or UPDATE.
    const EDGE_RLS_BODY: &str = r#"{"code":"42501","details":null,"hint":null,"message":"new row violates row-level security policy for table \"relationships\""}"#;

    fn has_child_edge(order: f64) -> Value {
        json!({
            "id": "e1", "in_node": "p1", "out_node": "c1", "relationship_type": "has_child",
            "properties": { "order": order }
        })
    }

    /// A writer whose `POST relationships` answers `post` and whose `PATCH` of an edge row
    /// answers `patch`, recording every request.
    async fn edge_writer(
        post: (u16, &'static str),
        patch: (u16, &'static str),
    ) -> (
        PostgrestWriter,
        Arc<std::sync::Mutex<Vec<crate::push::test_server::Recorded>>>,
    ) {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(move |_, path| match path {
            "/rest/v1/relationships" => (post.0, post.1.to_string()),
            p if p.starts_with("/rest/v1/relationships?") => (patch.0, patch.1.to_string()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        (
            writer_with_level(base, crate::typed_wire::REQUIRED_LEVEL),
            requests,
        )
    }

    /// Every edge write but the typed one is a plain INSERT that returns nothing: no conflict
    /// target and no resolution, so the database does not apply the read policy an
    /// `INSERT .. ON CONFLICT` pays for. A new edge is that one statement.
    #[tokio::test]
    async fn a_new_edge_is_one_plain_insert_that_returns_nothing() {
        let (writer, requests) = edge_writer((201, ""), (500, "no patch expected")).await;
        let mention = json!({
            "id": "m-1", "in_node": "n-1", "out_node": "n-2",
            "relationship_type": "mentions", "properties": {}
        });
        let outcomes = vec![
            writer
                .insert_relationship("jwt", &has_child_edge(1.5))
                .await
                .unwrap(),
            writer
                .ensure_member_of("jwt", "n1", "c1", None)
                .await
                .unwrap(),
            writer
                .ensure_member_of("jwt", "p1", "c1", Some(MemberPermission::ReadOnly))
                .await
                .unwrap(),
            writer
                .insert_immutable_relationship("jwt", &mention)
                .await
                .unwrap(),
        ];
        for out in outcomes {
            assert!(matches!(out, WriteOutcome::Applied { .. }), "{out:?}");
        }
        let requests = requests.lock().unwrap();
        assert_eq!(
            requests.len(),
            4,
            "one statement per new edge: {requests:?}"
        );
        for r in requests.iter() {
            assert!(
                r.head.starts_with("POST /rest/v1/relationships HTTP/1.1"),
                "no query string (no on_conflict): {}",
                r.head
            );
            assert_eq!(r.header("Prefer"), Some("return=minimal"), "{}", r.head);
            let head = r.head.to_lowercase();
            assert!(!head.contains("resolution="), "{head}");
            assert!(!head.contains("on_conflict"), "{head}");
        }
        let edge: Value = serde_json::from_str(&requests[0].body).unwrap();
        assert_eq!(edge, has_child_edge(1.5), "the row is sent whole");
    }

    /// A membership or a mention the workspace already holds answers the INSERT with `23505`:
    /// that is "already there", and nothing more is sent (the row is left as it is).
    #[tokio::test]
    async fn a_create_only_edge_already_there_is_applied_with_no_second_statement() {
        let (writer, requests) = edge_writer((409, EDGE_PKEY_BODY), (500, "no patch")).await;
        let mention = json!({
            "id": "e1", "in_node": "n-1", "out_node": "n-2",
            "relationship_type": "mentions", "properties": {}
        });
        let outcomes = vec![
            writer.ensure_member_of("jwt", "n1", "c1", None).await,
            writer
                .ensure_member_of("jwt", "p1", "c1", Some(MemberPermission::Admin))
                .await,
            writer.insert_immutable_relationship("jwt", &mention).await,
        ];
        for out in outcomes {
            let out = out.unwrap();
            assert!(matches!(out, WriteOutcome::Applied { .. }), "{out:?}");
        }
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 3, "{requests:?}");
        assert!(requests.iter().all(|r| r.head.starts_with("POST ")));
    }

    /// A has_child the workspace already holds (a reorder, a re-push) answers the INSERT with
    /// `23505` on its id: the edge's columns are then written over that row by id, so the new
    /// order lands as it did under the upsert. The answer carries the rows written.
    #[tokio::test]
    async fn an_edge_already_there_is_written_over_by_its_id() {
        let (writer, requests) =
            edge_writer((409, EDGE_PKEY_BODY), (200, r#"[{"id":"e1"}]"#)).await;
        let out = writer
            .insert_relationship("jwt", &has_child_edge(2.5))
            .await
            .unwrap();
        assert!(matches!(out, WriteOutcome::Applied { .. }), "{out:?}");
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 2, "{requests:?}");
        let patch = &requests[1];
        assert!(
            patch
                .head
                .starts_with("PATCH /rest/v1/relationships?id=eq.e1&select=id HTTP/1.1"),
            "{}",
            patch.head
        );
        assert_eq!(patch.header("Prefer"), Some("return=representation"));
        assert_eq!(patch.header("Content-Profile"), Some("tenant_test"));
        let columns: Value = serde_json::from_str(&patch.body).unwrap();
        assert_eq!(
            columns,
            json!({
                "in_node": "p1", "out_node": "c1", "relationship_type": "has_child",
                "properties": { "order": 2.5 }
            }),
            "every column of the edge but its id"
        );
    }

    /// The write over an existing row is judged like the upsert's update was: a row the
    /// person may not change (filtered out, which the INSERT sent once more finds still there,
    /// or refused with `42501`, which sends nothing more) is `NotApplied`, never "already
    /// there"; a fault is an error, so the edge stays owed.
    #[tokio::test]
    async fn a_refused_write_over_an_existing_edge_is_not_applied() {
        for (label, patch, statements) in [
            ("filtered out", (200, "[]"), 3),
            ("refused", (403, EDGE_RLS_BODY), 2),
        ] {
            let (writer, requests) = edge_writer((409, EDGE_PKEY_BODY), patch).await;
            let out = writer
                .insert_relationship("jwt", &has_child_edge(1.0))
                .await
                .unwrap();
            assert_eq!(out, WriteOutcome::NotApplied, "{label}");
            assert_eq!(requests.lock().unwrap().len(), statements, "{label}");
        }
        let (writer, _requests) = edge_writer((409, EDGE_PKEY_BODY), (503, "down")).await;
        writer
            .insert_relationship("jwt", &has_child_edge(1.0))
            .await
            .expect_err("a fault on the write over the row is an error");
    }

    /// The INSERT checks access before the unique key, so a refused edge is refused whether
    /// or not the row is there: `NotApplied` on every path, never "already there", and no
    /// write over a row follows.
    #[tokio::test]
    async fn a_refused_edge_insert_stays_a_refusal() {
        let (writer, requests) = edge_writer((403, EDGE_RLS_BODY), (500, "no patch")).await;
        let mention = json!({
            "id": "e1", "in_node": "n-1", "out_node": "n-2",
            "relationship_type": "mentions", "properties": {}
        });
        let outcomes = vec![
            writer
                .insert_relationship("jwt", &has_child_edge(1.0))
                .await,
            writer.ensure_member_of("jwt", "n1", "c1", None).await,
            writer.insert_immutable_relationship("jwt", &mention).await,
        ];
        for out in outcomes {
            assert_eq!(out.unwrap(), WriteOutcome::NotApplied);
        }
        let requests = requests.lock().unwrap();
        assert!(
            requests.iter().all(|r| r.head.starts_with("POST ")),
            "{requests:?}"
        );
    }

    /// A `23505` on a key other than the id means no row holds the edge's id, so there is no
    /// row to write over (the upsert on the id answered the same): `Applied`, one statement.
    #[tokio::test]
    async fn a_unique_violation_on_another_key_is_not_written_over() {
        const OTHER_KEY: &str = r#"{"code":"23505","details":null,"hint":null,"message":"duplicate key value violates unique constraint \"relationships_typed_unique\""}"#;
        let (writer, requests) = edge_writer((409, OTHER_KEY), (500, "no patch")).await;
        let out = writer
            .insert_relationship("jwt", &has_child_edge(1.0))
            .await
            .unwrap();
        assert!(matches!(out, WriteOutcome::Applied { .. }), "{out:?}");
        assert_eq!(requests.lock().unwrap().len(), 1);
    }

    #[test]
    fn a_unique_violation_is_told_on_the_id_from_the_constraint_its_message_names() {
        assert!(unique_violation_on_id(EDGE_PKEY_BODY));
        assert!(!unique_violation_on_id(
            r#"{"code":"23505","details":null,"hint":null,"message":"duplicate key value violates unique constraint \"relationships_typed_unique\""}"#
        ));
        // No constraint named: the id, the only unique key the old kinds have.
        assert!(unique_violation_on_id(
            r#"{"code":"23505","message":"dup key"}"#
        ));
        assert!(unique_violation_on_id(r#"{"code":"23505","details":null}"#));
    }

    /// A writer whose `POST relationships` answers the `n`-th insert with `posts[n - 1]` and
    /// whose `PATCH` of an edge row answers `[]` (it reached no row), recording every request.
    async fn deleted_between_writer(
        posts: Vec<(u16, &'static str)>,
    ) -> (
        PostgrestWriter,
        Arc<std::sync::Mutex<Vec<crate::push::test_server::Recorded>>>,
    ) {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(move |nth, path| match path {
            "/rest/v1/relationships" => posts
                .get(nth - 1)
                .map(|(status, body)| (*status, body.to_string()))
                .unwrap_or((500, "no further insert expected".to_string())),
            p if p.starts_with("/rest/v1/relationships?") => (200, "[]".to_string()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        (
            writer_with_level(base, crate::typed_wire::REQUIRED_LEVEL),
            requests,
        )
    }

    /// The row is deleted between the INSERT that found it and the write over it (another
    /// device moved or removed the node): the write reaches no row, so the INSERT is sent once
    /// more and the edge lands, as the upsert re-created it.
    #[tokio::test]
    async fn an_edge_deleted_between_insert_and_write_over_it_is_inserted_again() {
        let (writer, requests) =
            deleted_between_writer(vec![(409, EDGE_PKEY_BODY), (201, "")]).await;
        let out = writer
            .insert_relationship("jwt", &has_child_edge(3.5))
            .await
            .unwrap();
        assert!(matches!(out, WriteOutcome::Applied { .. }), "{out:?}");
        let requests = requests.lock().unwrap();
        let lines: Vec<&str> = requests
            .iter()
            .map(|r| r.head.lines().next().unwrap_or_default())
            .collect();
        assert_eq!(
            lines,
            vec![
                "POST /rest/v1/relationships HTTP/1.1",
                "PATCH /rest/v1/relationships?id=eq.e1&select=id HTTP/1.1",
                "POST /rest/v1/relationships HTTP/1.1",
            ]
        );
        let again: Value = serde_json::from_str(&requests[2].body).unwrap();
        assert_eq!(again, has_child_edge(3.5), "the row is sent whole again");
        assert_eq!(requests[2].header("Prefer"), Some("return=minimal"));
    }

    /// The second INSERT is judged like the first: a refusal is `NotApplied`, a missing end is
    /// the foreign-key error the heal reads, and a row that is there again while the write
    /// over it reached nothing is `NotApplied` (the policies hide it, which the upsert
    /// refused too). There is no third INSERT.
    #[tokio::test]
    async fn the_insert_after_a_write_that_reached_no_row_is_judged_like_the_first() {
        const FK: &str = r#"{"code":"23503","details":null,"hint":null,"message":"insert or update on table \"relationships\" violates foreign key constraint \"relationships_out_node_fkey\""}"#;
        for (label, second, want) in [
            (
                "refused",
                (403, EDGE_RLS_BODY),
                Some(WriteOutcome::NotApplied),
            ),
            (
                "there again",
                (409, EDGE_PKEY_BODY),
                Some(WriteOutcome::NotApplied),
            ),
            ("missing end", (409, FK), None),
        ] {
            let (writer, requests) =
                deleted_between_writer(vec![(409, EDGE_PKEY_BODY), second]).await;
            let out = writer
                .insert_relationship("jwt", &has_child_edge(1.0))
                .await;
            match want {
                Some(want) => assert_eq!(out.unwrap(), want, "{label}"),
                None => {
                    let e = out.expect_err(label);
                    assert!(e.downcast_ref::<FkViolation>().is_some(), "{label}: {e:#}");
                }
            }
            assert_eq!(requests.lock().unwrap().len(), 3, "{label}");
        }
    }

    /// A typed edge goes to a workspace at the edge level with its properties, and the
    /// request is an upsert that lets a change to the properties land.
    #[tokio::test]
    async fn a_typed_edge_is_sent_with_its_properties_at_the_edge_level() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
            "/rest/v1/relationships" => (201, String::new()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let writer = writer_with_level(base, crate::typed_wire::EDGE_LEVEL);
        let edge = crate::typed_edges::edge_row("p1", "t1", "tasks", &json!({ "role": "lead" }));
        let out = writer.upsert_typed_edge("jwt", &edge).await.unwrap();
        assert!(matches!(out, WriteOutcome::Applied { .. }), "{out:?}");
        let seen = sent(&requests);
        assert_eq!(seen.len(), 1, "{seen:?}");
        let body: Value = serde_json::from_str(&seen[0].1).unwrap();
        assert_eq!(body["relationship_type"], "tasks");
        assert_eq!(body["properties"], json!({ "role": "lead" }));
        let head = requests.lock().unwrap()[0].head.to_lowercase();
        assert!(head.contains("resolution=merge-duplicates"), "{head}");
    }

    /// A workspace below the edge level (the level of the release before this one) is sent
    /// no typed edge: nothing but the level question leaves, and the edge stays owed.
    #[tokio::test]
    async fn a_typed_edge_is_not_sent_to_a_workspace_below_the_edge_level() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
            "/rest/v1/rpc/typed_wire_level" => (200, "3".to_string()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let writer = writer_with_level(base, crate::typed_wire::REQUIRED_LEVEL);
        let edge = crate::typed_edges::edge_row("p1", "t1", "tasks", &json!({}));
        let err = writer.upsert_typed_edge("jwt", &edge).await.unwrap_err();
        assert!(
            err.downcast_ref::<WorkspaceNotUpgraded>().is_some(),
            "{err:#}"
        );
        assert_eq!(typed_edge_answer(&err), Some(EdgeAnswer::NotUpgraded));
        assert!(sent(&requests).is_empty(), "{:?}", sent(&requests));
        // The delete of such an edge is held the same way.
        let err = writer
            .delete_typed_edge("jwt", "p1", "t1", "tasks")
            .await
            .unwrap_err();
        assert!(err.downcast_ref::<WorkspaceNotUpgraded>().is_some());
        assert!(sent(&requests).is_empty());
        // The edges the previous release knew still go at the older level.
        let ok_script: Arc<test_server::Script> = Arc::new(|_, _| (201, String::new()));
        let (base, _seen, requests) = test_server::spawn_recording(ok_script).await;
        let writer = writer_with_level(base, crate::typed_wire::REQUIRED_LEVEL);
        writer
            .insert_immutable_relationship(
                "jwt",
                &json!({ "id": "m", "in_node": "a", "out_node": "b", "relationship_type": "mentions", "properties": {} }),
            )
            .await
            .unwrap();
        assert_eq!(sent(&requests).len(), 1);
    }

    /// A unique violation on a typed edge is an error, not "already there": the upsert merges
    /// on the id, so a 23505 is another constraint on the same two ends and the properties
    /// did not land.
    #[tokio::test]
    async fn a_unique_violation_on_a_typed_edge_is_a_fault_not_a_success() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|_, _| {
            (
                409,
                r#"{"code":"23505","message":"duplicate key value violates unique constraint"}"#
                    .to_string(),
            )
        });
        let (base, _seen, _requests) = test_server::spawn_recording(script).await;
        let writer = writer_with_level(base, crate::typed_wire::EDGE_LEVEL);
        let edge = crate::typed_edges::edge_row("p1", "t1", "tasks", &json!({ "a": 1 }));
        let err = writer.upsert_typed_edge("jwt", &edge).await.unwrap_err();
        assert_eq!(
            typed_edge_answer(&err),
            None,
            "a fault the retry timer hears about: {err:#}"
        );
    }

    /// What the workspace answers to a typed edge decides what is owed and what is shown:
    /// a CHECK refusal is final and shown, a foreign-key answer is held.
    #[test]
    fn a_typed_edge_refusal_is_final_and_a_missing_endpoint_is_held() {
        let check = anyhow::Error::new(CheckViolation {
            status: 400,
            body: "{}".into(),
        });
        assert!(matches!(
            typed_edge_answer(&check),
            Some(EdgeAnswer::Refused(_))
        ));
        let fk = anyhow::Error::new(FkViolation {
            status: 409,
            body: "{}".into(),
        });
        assert_eq!(typed_edge_answer(&fk), Some(EdgeAnswer::Held));
        assert_eq!(
            typed_edge_answer(&anyhow::anyhow!("connection reset")),
            None
        );
    }

    /// A workspace that answers a low level is not asked again within the time an answer is
    /// trusted, and one that was behind and is upgraded later is written to as soon as the
    /// answer is renewed (the probe answers the required level).
    #[tokio::test]
    async fn a_behind_answer_holds_for_the_ttl_and_an_upgrade_is_noticed_after_it() {
        use crate::push::test_server;
        let level = Arc::new(std::sync::atomic::AtomicI64::new(2));
        let served = level.clone();
        let script: Arc<test_server::Script> = Arc::new(move |_, path| match path {
            "/rest/v1/rpc/typed_wire_level" => (
                200,
                served.load(std::sync::atomic::Ordering::SeqCst).to_string(),
            ),
            "/rest/v1/nodes" => (201, String::new()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let writer = writer_with_level(base, 2);
        assert!(writer.insert_node("jwt", &owner_row(), 1).await.is_err());
        level.store(3, std::sync::atomic::Ordering::SeqCst);
        // Within the TTL the old answer stands: still refused, and no probe is made.
        assert!(writer.insert_node("jwt", &owner_row(), 1).await.is_err());
        assert!(sent(&requests).is_empty());
        // After it the workspace is asked again and the write goes.
        writer
            .typed_wire()
            .backdate_answer(crate::typed_wire::ANSWER_TTL + std::time::Duration::from_secs(1));
        writer.insert_node("jwt", &owner_row(), 1).await.unwrap();
        let seen = sent(&requests);
        assert_eq!(seen.len(), 2, "{seen:?}");
        assert!(seen[0].0.contains("typed_wire_level"));
        assert_eq!(seen[1].0, "POST /rest/v1/nodes");
    }

    /// A write that finds the answer stale asks the workspace; when it cannot be asked it
    /// refuses, and does not ask again for every write of a burst (one probe per gap).
    #[tokio::test]
    async fn a_burst_of_writes_with_the_workspace_unreachable_probes_once() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|_, _| (503, "down".to_string()));
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let writer = writer_unanswered(base);
        for _ in 0..5 {
            let err = writer
                .insert_node("jwt", &owner_row(), 1)
                .await
                .unwrap_err();
            assert!(err.downcast_ref::<WorkspaceNotUpgraded>().is_some());
        }
        assert_eq!(sent(&requests).len(), 1);
    }

    /// Writers that find the answer stale at the same moment share one probe: the others
    /// wait for it and find its answer, instead of failing or asking again.
    #[tokio::test]
    async fn concurrent_writers_that_find_the_answer_stale_share_one_probe() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
            "/rest/v1/rpc/typed_wire_level" => (200, "3".to_string()),
            "/rest/v1/nodes" => (201, String::new()),
            _ => (500, format!("unexpected request: {path}")),
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let writer = writer_unanswered(base);
        let row = owner_row();
        let results =
            futures::future::join_all((0..6).map(|_| writer.insert_node("jwt", &row, 1))).await;
        for result in results {
            assert!(matches!(result.unwrap(), WriteOutcome::Applied { .. }));
        }
        let probes = sent(&requests)
            .iter()
            .filter(|(l, _)| l.contains("typed_wire_level"))
            .count();
        assert_eq!(probes, 1);
    }

    /// A row in a shape this build no longer sends is refused by the writer even at the
    /// required level: a retired type name, a retired bucket, or a prefixed state key.
    #[tokio::test]
    async fn a_row_in_a_retired_shape_is_never_sent() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> =
            Arc::new(|_, path| (500, format!("a write was sent: {path}")));
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let writer = writer_with_level(base, crate::typed_wire::REQUIRED_LEVEL);
        let rows = [
            json!({ "id": "c1", "node_type": "sync-collection", "content": "", "version": 1, "properties": {} }),
            json!({ "id": "p1", "node_type": "sync-person", "content": "", "version": 1, "properties": {} }),
            json!({ "id": "c1", "node_type": "collection", "content": "", "version": 1,
                "properties": { "sync-collection": { "owner_person_id": "p-1" } } }),
            json!({ "id": "p1", "node_type": "person", "content": "", "version": 1,
                "properties": { "sync-person": { "auth_status": "bound" } } }),
            json!({ "id": "c1", "node_type": "collection", "content": "", "version": 1,
                "properties": { "collection": { "plugin:owner_person_id": "p-1" } } }),
            json!({ "id": "p1", "node_type": "person", "content": "", "version": 1,
                "properties": { "person": { "plugin:auth_status": "bound" } } }),
        ];
        for row in &rows {
            let err = writer.insert_node("jwt", row, 1).await.unwrap_err();
            assert!(
                err.downcast_ref::<RetiredRowShape>().is_some(),
                "{row}: {err:#}"
            );
            let err = writer
                .insert_node_with_member_of("jwt", row, "c", 1)
                .await
                .unwrap_err();
            assert!(
                err.downcast_ref::<RetiredRowShape>().is_some(),
                "{row}: {err:#}"
            );
            let err = writer
                .update_node("jwt", "c1", row, 1, 2)
                .await
                .unwrap_err();
            assert!(
                err.downcast_ref::<RetiredRowShape>().is_some(),
                "{row}: {err:#}"
            );
        }
        assert!(sent(&requests).is_empty(), "{:?}", sent(&requests));
    }

    /// A node that still holds a prefixed state key beside (or instead of) its bare key is
    /// pushed, on the insert and the update path, with the bare key alone: the row builder
    /// is what every push path sends, and the writer accepts what it builds.
    #[tokio::test]
    async fn a_node_holding_a_stale_prefixed_key_is_pushed_in_the_bare_shape() {
        use crate::push::test_server;
        let held = [
            (
                "collection",
                json!({ "collection": { "plugin:owner_person_id": "p-1", "owner_person_id": "p-1" } }),
            ),
            (
                "collection",
                json!({ "collection": { "plugin:owner_person_id": "p-1" } }),
            ),
            (
                "person",
                json!({ "person": { "plugin:auth_status": "bound", "auth_status": "bound" } }),
            ),
            (
                "person",
                json!({ "person": { "plugin:auth_status": "bound" } }),
            ),
        ];
        for (ty, props) in held {
            let script: Arc<test_server::Script> = Arc::new(move |_, path| match path {
                "/rest/v1/nodes" => (201, String::new()),
                // The conflict probe selects columns; the PATCH carries the OCC filter instead.
                p if p.starts_with("/rest/v1/nodes") && p.contains("select=") => {
                    (200, probe_body(1, ty, json!({})))
                }
                p if p.starts_with("/rest/v1/nodes") => (200, r#"[{"version":2}]"#.to_string()),
                _ => (500, format!("unexpected request: {path}")),
            });
            let (base, _seen, requests) = test_server::spawn_recording(script).await;
            let writer = writer_with_level(base, crate::typed_wire::REQUIRED_LEVEL);
            let node = nodespace_core::Node::new_with_id(
                "n1".into(),
                ty.into(),
                "x".into(),
                props.clone(),
            );
            let row = crate::migration::push::node_row(&node);
            writer.insert_node("jwt", &row, 1).await.unwrap();
            writer.update_node("jwt", "n1", &row, 1, 2).await.unwrap();
            let writes: Vec<String> = sent(&requests)
                .into_iter()
                .filter(|(l, _)| l.starts_with("POST") || l.starts_with("PATCH"))
                .map(|(_, b)| b)
                .collect();
            assert_eq!(writes.len(), 2, "{props}");
            for body in writes {
                assert!(!body.contains("plugin:"), "{props}: {body}");
            }
        }
    }

    /// Every public writer method that sends a row or an edge asks first whether the
    /// workspace is upgraded: a path added later without the check is caught here.
    #[test]
    fn every_row_and_edge_write_requires_an_upgraded_workspace() {
        let src = include_str!("postgrest.rs");
        let impl_start = src
            .find("impl PostgrestWriter {")
            .expect("the writer impl block");
        let impl_src = &src[impl_start..];
        let impl_src = &impl_src[..impl_src.find("\n}\n").expect("end of the impl block")];
        for name in [
            "insert_node",
            "update_node",
            "insert_node_with_member_of",
            "insert_plain_node",
            "post_relationship",
        ] {
            let marker = format!("fn {name}(");
            let from = impl_src
                .find(&marker)
                .unwrap_or_else(|| panic!("{name} not found"));
            let body = &impl_src[from..];
            let body = body.split("\n    pub async fn ").next().unwrap_or(body);
            let body = body.split("\n    async fn ").next().unwrap_or(body);
            assert!(
                body.contains("self.require_upgraded(jwt)"),
                "PostgrestWriter::{name} sends a row or an edge without asking whether the workspace is upgraded"
            );
        }
    }

    /// A PATCH replaces `properties` wholesale. The cloud row's
    /// Sync state (the owner above all) is put back, any other key this device removed
    /// stays removed, and a row that moved on (another version) is not merged.
    #[tokio::test]
    async fn a_patch_keeps_the_sync_state_of_the_cloud_bucket_and_nothing_else() {
        use crate::push::test_server;
        for (cloud_version, merged) in [(2, true), (9, false)] {
            let cloud = json!([{
                "content": "T", "node_type": "collection", "lifecycle_status": "active",
                "version": cloud_version, "is_deleted": false,
                "properties": { "collection": {
                    "owner_person_id": "p-1", "newer": 7, "description": "old" } },
            }])
            .to_string();
            let script: Arc<test_server::Script> = Arc::new(move |_, path| {
                if path.contains("select=") {
                    (200, cloud.clone())
                } else {
                    (200, r#"[{"version":3}]"#.to_string())
                }
            });
            let (base, _seen, requests) = test_server::spawn_recording(script).await;
            let writer = writer_with_level(base, crate::typed_wire::REQUIRED_LEVEL);
            // Ours lacks the owner and the newer key, and has dropped the description.
            writer
                .update_node(
                    "jwt",
                    "c1",
                    &json!({ "node_type": "collection", "content": "T2",
                        "properties": { "collection": { "name": "kept" } } }),
                    2,
                    3,
                )
                .await
                .unwrap();
            let seen = requests.lock().unwrap();
            let patch = seen.iter().find(|r| r.head.starts_with("PATCH")).unwrap();
            let body: Value = serde_json::from_str(&patch.body).unwrap();
            let bucket = &body["properties"]["collection"];
            assert_eq!(bucket["name"], "kept");
            assert_eq!(bucket.get("owner_person_id").is_some(), merged, "{bucket}");
            assert!(
                bucket.get("newer").is_none(),
                "only Sync's declared state is put back, not any other key: {bucket}"
            );
            assert!(
                bucket.get("description").is_none(),
                "a removed core field stays removed"
            );
            assert!(body["properties"].get("sync-collection").is_none());
        }
    }

    /// Our usable owner wins over the cloud's; an absent, null, blank or unusable owner of
    /// ours never replaces a usable one the cloud holds.
    #[tokio::test]
    async fn a_patch_never_replaces_a_usable_cloud_owner_with_an_unusable_one() {
        use crate::push::test_server;
        for (ours, expect) in [
            (json!({}), "p-1"),
            (json!({ "owner_person_id": null }), "p-1"),
            (json!({ "owner_person_id": "  " }), "p-1"),
            (json!({ "owner_person_id": 5 }), "p-1"),
            (json!({ "owner_person_id": "p-2" }), "p-2"),
        ] {
            let cloud = json!([{
                "content": "T", "node_type": "collection", "lifecycle_status": "active",
                "version": 2, "is_deleted": false,
                "properties": { "collection": { "owner_person_id": "p-1" } },
            }])
            .to_string();
            let script: Arc<test_server::Script> = Arc::new(move |_, path| {
                if path.contains("select=") {
                    (200, cloud.clone())
                } else {
                    (200, r#"[{"version":3}]"#.to_string())
                }
            });
            let (base, _seen, requests) = test_server::spawn_recording(script).await;
            let writer = writer_with_level(base, crate::typed_wire::REQUIRED_LEVEL);
            writer
                .update_node(
                    "jwt",
                    "c1",
                    &json!({ "node_type": "collection", "content": "T2",
                        "properties": { "collection": ours.clone() } }),
                    2,
                    3,
                )
                .await
                .unwrap();
            let seen = requests.lock().unwrap();
            let patch = seen.iter().find(|r| r.head.starts_with("PATCH")).unwrap();
            let body: Value = serde_json::from_str(&patch.body).unwrap();
            assert_eq!(
                body["properties"]["collection"]["owner_person_id"], expect,
                "ours {ours}"
            );
        }
    }

    /// A person carries no Sync state: a PATCH of one is sent as built, with no read of the
    /// cloud row first and nothing put back from it.
    #[tokio::test]
    async fn a_patch_of_a_person_is_sent_without_reading_the_cloud_row() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|_, path| {
            if path.contains("select=") {
                (500, format!("the cloud row was read: {path}"))
            } else {
                (200, r#"[{"version":3}]"#.to_string())
            }
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let writer = writer_with_level(base, crate::typed_wire::REQUIRED_LEVEL);
        let patch = json!({ "node_type": "person", "content": "Ann B",
            "properties": { "person": { "email": "a@x" } } });
        writer.update_node("jwt", "p1", &patch, 2, 3).await.unwrap();
        let seen = sent(&requests);
        let body: Value =
            serde_json::from_str(&seen.iter().find(|(l, _)| l.starts_with("PATCH")).unwrap().1)
                .unwrap();
        assert_eq!(body["properties"], json!({ "person": { "email": "a@x" } }));
    }

    /// Replies from the cloud may be compressed: the client asks for gzip and brotli,
    /// decodes both, and still reads a reply that arrives uncompressed.
    mod compressed_replies {
        use super::*;
        use std::io::Write;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        const BODY: &str = r#"[{"id":"n1","content":"hello"},{"id":"n2","content":"world"}]"#;

        fn gzip(raw: &[u8]) -> Vec<u8> {
            let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            enc.write_all(raw).unwrap();
            enc.finish().unwrap()
        }

        fn brotli(raw: &[u8]) -> Vec<u8> {
            let mut out = Vec::new();
            {
                let mut enc = ::brotli::CompressorWriter::new(&mut out, 4096, 5, 22);
                enc.write_all(raw).unwrap();
            }
            out
        }

        /// Answers one request with the given content encoding (or none) and body.
        /// Returns its URL and the request head it saw.
        async fn serve(
            encoding: Option<&'static str>,
            body: Vec<u8>,
        ) -> (String, tokio::sync::oneshot::Receiver<String>) {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let (tx, rx) = tokio::sync::oneshot::channel();
            tokio::spawn(async move {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 8192];
                let n = sock.read(&mut buf).await.unwrap();
                let _ = tx.send(String::from_utf8_lossy(&buf[..n]).to_string());
                let enc = encoding
                    .map(|e| format!("Content-Encoding: {e}\r\n"))
                    .unwrap_or_default();
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n{enc}Content-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                sock.write_all(head.as_bytes()).await.unwrap();
                sock.write_all(&body).await.unwrap();
                let _ = sock.shutdown().await;
            });
            (format!("http://{addr}"), rx)
        }

        async fn read_reply(encoding: Option<&'static str>, body: Vec<u8>) -> (String, String) {
            let (url, head) = serve(encoding, body).await;
            let http = PostgrestWriter::new(
                PostgrestConfig::new("http://unused", "anon", "tenant_test"),
                Arc::new(EchoGuard::new()),
            )
            .http;
            let text = http.get(&url).send().await.unwrap().text().await.unwrap();
            (text, head.await.unwrap().to_ascii_lowercase())
        }

        #[tokio::test]
        async fn the_client_asks_for_gzip_and_brotli_and_reads_a_gzip_reply() {
            let (text, head) = read_reply(Some("gzip"), gzip(BODY.as_bytes())).await;
            assert_eq!(text, BODY);
            let line = head
                .lines()
                .find(|l| l.starts_with("accept-encoding"))
                .unwrap_or("");
            assert!(line.contains("gzip") && line.contains("br"), "{head}");
        }

        #[tokio::test]
        async fn a_brotli_reply_is_read() {
            let (text, _) = read_reply(Some("br"), brotli(BODY.as_bytes())).await;
            assert_eq!(text, BODY);
        }

        #[tokio::test]
        async fn an_uncompressed_reply_is_still_read() {
            let (text, _) = read_reply(None, BODY.as_bytes().to_vec()).await;
            assert_eq!(text, BODY);
        }
    }
}
