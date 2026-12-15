//! Membership reconciliation primitives (T9).
//!
//! Realtime only delivers post-join changes and cursor replay only ever *adds*
//! rows (see [`super::replay`]). Neither catches a membership change that happened
//! while the daemon was offline: a collection the user **gained** has rows whose
//! `sync_seq` predates the cursor (so replay skips them), and a collection the
//! user **lost** leaves stale rows the user can no longer see (RLS hides them, so
//! they never appear to be deleted). Reconnect must therefore diff the user's
//! current collection set against the last-known one and act on the delta.
//!
//! The current set comes from the `my_collection_ids()` RPC — a SECURITY DEFINER
//! function that returns only the caller's own memberships (the tenant's
//! `collection_members` view is private). This module is
//! just the fetch + the pure set-diff; the daemon owns applying the delta (replay
//! gained collections, drop lost ones).

use std::collections::BTreeSet;

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Utc};

/// The user's current collection memberships, via `POST /rest/v1/rpc/my_collection_ids`.
///
/// RLS-gated to the acting user by the function body (`cm.user_id = auth.uid()`),
/// so it returns exactly the collections this JWT may see — nothing about other
/// users. Returns collection ids as strings (UUID text).
pub async fn fetch_my_collections(
    http: &reqwest::Client,
    base_url: &str,
    anon_key: &str,
    schema: &str,
    jwt: &str,
) -> Result<Vec<String>> {
    let url = format!(
        "{}/rest/v1/rpc/my_collection_ids",
        base_url.trim_end_matches('/')
    );
    let resp = http
        .post(&url)
        .header("apikey", anon_key)
        .header("Authorization", format!("Bearer {jwt}"))
        // RPC reads from the tenant schema; PostgREST resolves it via the profile.
        .header("Accept-Profile", schema)
        .header("Content-Profile", schema)
        .header("Content-Type", "application/json")
        .body("{}")
        .send()
        .await
        .context("rpc my_collection_ids")?;
    let status = resp.status().as_u16();
    let body = resp
        .text()
        .await
        .context("read my_collection_ids response body")?;
    if !(200..300).contains(&status) {
        bail!("my_collection_ids failed: HTTP {status}: {body}");
    }
    serde_json::from_str(&body).context("decode my_collection_ids response")
}

/// The RLS-visible subset of `ids` among the tenant's collection nodes, via
/// `GET /rest/v1/nodes?id=in.(...)&node_type=in.(collection)&is_deleted=eq.false`.
///
/// A collection's cloud row is typed `collection` (ADR-105).
///
/// `my_collection_ids()` returns raw MEMBERSHIPS, which a transitive access change
/// doesn't touch: a `has_child` re-parent that puts a sub-collection under a
/// now-restricted ancestor the user isn't a member of revokes access to its whole
/// subtree, yet the user's `member_of` edge — and so `my_collection_ids` — is
/// unchanged. RLS is the source of truth for *access*, so this probes it directly:
/// the returned ids are exactly the collections in `ids` the JWT can still see. The
/// reconcile keys "lost" on this (an inaccessible-but-still-member collection is
/// dropped) so the cursor catch-up's blind spot (it's upsert-only and never
/// re-pulls a now-hidden row) is closed. Chunked to keep the `in.(...)` URL bounded;
/// an empty input skips the call.
pub async fn fetch_accessible_collections(
    http: &reqwest::Client,
    base_url: &str,
    anon_key: &str,
    schema: &str,
    jwt: &str,
    ids: &[String],
) -> Result<Vec<String>> {
    /// Cap the `id=in.(...)` list per request so the URL stays well under server
    /// limits; a user's collection set is small, but chunk defensively.
    const CHUNK: usize = 100;
    let base = base_url.trim_end_matches('/');
    let mut accessible = Vec::new();
    for chunk in ids.chunks(CHUNK) {
        if chunk.is_empty() {
            continue;
        }
        let resp = http
            .get(format!("{base}/rest/v1/nodes"))
            .query(&accessible_collections_query(chunk))
            .header("apikey", anon_key)
            .header("Authorization", format!("Bearer {jwt}"))
            .header("Accept-Profile", schema)
            .send()
            .await
            .context("get accessible collections")?;
        let status = resp.status().as_u16();
        let body = resp
            .text()
            .await
            .context("read accessible collections response body")?;
        if !(200..300).contains(&status) {
            bail!("accessible collections fetch failed: HTTP {status}: {body}");
        }
        #[derive(serde::Deserialize)]
        struct Row {
            id: String,
        }
        let rows: Vec<Row> =
            serde_json::from_str(&body).context("decode accessible collections response")?;
        accessible.extend(rows.into_iter().map(|r| r.id));
    }
    Ok(accessible)
}

/// Query params for the accessible-collections probe. Passed through reqwest
/// `.query()` so the quoted `in.(...)` values are percent-encoded.
fn accessible_collections_query(chunk: &[String]) -> Vec<(&'static str, String)> {
    let collection_kinds: Vec<String> = crate::node_kinds::COLLECTION_KINDS
        .iter()
        .map(|kind| kind.to_string())
        .collect();
    vec![
        ("select", "id".to_string()),
        (
            "node_type",
            crate::postgrest_filter::in_filter(&collection_kinds),
        ),
        ("is_deleted", "eq.false".to_string()),
        ("id", crate::postgrest_filter::in_filter(chunk)),
    ]
}

/// The node ids reachable under the given collections, via
/// `POST /rest/v1/rpc/collection_reachable_node_ids` (cloud reachability RPC).
///
/// Used to SCOPE the gained-membership catch-up: instead of re-pulling the entire
/// RLS-visible `nodes` set from cursor 0 on every gain, the reconnect flow pulls
/// only the ids this returns. The server walks the gained collections' `has_child`
/// / `member_of` subtree (the downward inverse of `user_can_access_node`) and
/// returns a **superset** of the newly-visible nodes — the subsequent read is still
/// RLS-gated, so over-inclusion is harmless and under-inclusion is guarded by the
/// caller's fail-safe fallback to the full from-0 re-pull. The function gates on the
/// caller's own membership, so a tenant without it deployed simply 404s → the caller
/// falls back. Empty input skips the call.
pub async fn fetch_reachable_node_ids(
    http: &reqwest::Client,
    base_url: &str,
    anon_key: &str,
    schema: &str,
    jwt: &str,
    collection_ids: &[String],
) -> Result<Vec<String>> {
    if collection_ids.is_empty() {
        return Ok(Vec::new());
    }
    let url = format!(
        "{}/rest/v1/rpc/collection_reachable_node_ids",
        base_url.trim_end_matches('/')
    );
    let body = serde_json::json!({ "collection_ids": collection_ids });
    let resp = http
        .post(&url)
        .header("apikey", anon_key)
        .header("Authorization", format!("Bearer {jwt}"))
        .header("Accept-Profile", schema)
        .header("Content-Profile", schema)
        .header("Content-Type", "application/json")
        .body(body.to_string())
        .send()
        .await
        .context("rpc collection_reachable_node_ids")?;
    let status = resp.status().as_u16();
    let body = resp
        .text()
        .await
        .context("read collection_reachable_node_ids response body")?;
    if !(200..300).contains(&status) {
        bail!("collection_reachable_node_ids failed: HTTP {status}: {body}");
    }
    serde_json::from_str(&body).context("decode collection_reachable_node_ids response")
}

/// The most ids one `collection_restriction` call asks about. The server reads at most
/// 5000 and silently ignores the rest; asking for fewer keeps each request small.
pub const COLLECTION_RESTRICTION_CHUNK: usize = 200;

/// Which of `candidates` the cloud says are RESTRICTED, via `POST
/// /rest/v1/rpc/collection_restriction` (cloud migration 34), in chunks of
/// [`COLLECTION_RESTRICTION_CHUNK`].
///
/// The answer is for ONE decision: may a top-level collection the person has no
/// membership edge on be dropped from this device? Only an id the cloud answers
/// `is_restricted: true` is returned. Everything else means KEEP: `false` (open to
/// everyone), no row for the id (unreadable, past the server cap, inactive caller),
/// and ANY failure of a call (HTTP error incl. the 404 of a tenant without migration
/// 34, a timeout, a 5xx, an answer that does not parse). A failed chunk contributes
/// nothing and is logged at warn level without ids or tokens. This function never
/// falls back to a drop.
pub async fn fetch_restricted_collections(
    http: &reqwest::Client,
    base_url: &str,
    anon_key: &str,
    schema: &str,
    jwt: &str,
    candidates: &[String],
) -> BTreeSet<String> {
    fetch_collection_restrictions(http, base_url, anon_key, schema, jwt, candidates)
        .await
        .into_iter()
        .filter(|(_, restricted)| *restricted)
        .map(|(id, _)| id)
        .collect()
}

/// The cloud's answer of `collection_restriction` for each of `candidates` it answered:
/// `true` restricted, `false` open. An id with no row (unreadable, past the server cap,
/// inactive caller) and every id of a chunk whose call failed in any way (see
/// [`fetch_restricted_collections`]) is absent: unknown.
pub async fn fetch_collection_restrictions(
    http: &reqwest::Client,
    base_url: &str,
    anon_key: &str,
    schema: &str,
    jwt: &str,
    candidates: &[String],
) -> std::collections::BTreeMap<String, bool> {
    let mut answers = std::collections::BTreeMap::new();
    for chunk in candidates.chunks(COLLECTION_RESTRICTION_CHUNK) {
        let args = serde_json::json!({ "p_collections": chunk });
        let answer = match call_membership_rpc(
            http,
            base_url,
            anon_key,
            schema,
            jwt,
            "collection_restriction",
            &args,
        )
        .await
        {
            Ok((status, body)) if (200..300).contains(&status) => body,
            Ok((status, _)) => {
                tracing::warn!(
                    status,
                    "collection_restriction answered an error: keeping these collections"
                );
                continue;
            }
            Err(_) => {
                tracing::warn!("collection_restriction call failed: keeping these collections");
                continue;
            }
        };
        #[derive(serde::Deserialize)]
        struct Row {
            collection_id: String,
            is_restricted: bool,
        }
        let Ok(rows) = serde_json::from_str::<Vec<Row>>(&answer) else {
            tracing::warn!(
                "collection_restriction answer did not parse: keeping these collections"
            );
            continue;
        };
        answers.extend(
            rows.into_iter()
                .filter(|r| chunk.contains(&r.collection_id))
                .map(|r| (r.collection_id, r.is_restricted)),
        );
    }
    answers
}

/// Generic PostgREST call for a membership-operation RPC (M5): `POST
/// /rest/v1/rpc/<rpc>` with `args` as the JSON body, forwarding the caller's JWT
/// so the cloud RPC's own admin / last-admin / open-vs-restricted gates apply
/// (the daemon adds no authorization of its own).
///
/// Returns the raw `(http_status, body)` — a transport failure is `Err`, but an
/// HTTP error (incl. a gate rejection) is `Ok((status, body))` so the caller can
/// read the PostgREST error `code` and map it to a precise status (a `42501`
/// permission denial must NOT look like a retryable server fault). On 2xx the
/// body is what the RPC returned (`null`, a scalar, or rows).
pub async fn call_membership_rpc(
    http: &reqwest::Client,
    base_url: &str,
    anon_key: &str,
    schema: &str,
    jwt: &str,
    rpc: &str,
    args: &serde_json::Value,
) -> Result<(u16, String)> {
    let a = call_membership_rpc_detailed(http, base_url, anon_key, schema, jwt, rpc, args).await?;
    Ok((a.status, a.body))
}

/// What a membership RPC answered: the HTTP status, the body and the raw `Retry-After`
/// header value, when the server sent one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MembershipHttpAnswer {
    pub status: u16,
    pub body: String,
    pub retry_after: Option<String>,
}

/// [`call_membership_rpc`] returning the `Retry-After` header too. A failure to read the
/// body (the connection dropped mid-answer) is an `Err` like any other transport failure,
/// not an empty body: an answer that was cut off must not be read as an answer.
pub async fn call_membership_rpc_detailed(
    http: &reqwest::Client,
    base_url: &str,
    anon_key: &str,
    schema: &str,
    jwt: &str,
    rpc: &str,
    args: &serde_json::Value,
) -> Result<MembershipHttpAnswer> {
    let url = format!("{}/rest/v1/rpc/{}", base_url.trim_end_matches('/'), rpc);
    let resp = http
        .post(&url)
        .header("apikey", anon_key)
        .header("Authorization", format!("Bearer {jwt}"))
        .header("Accept-Profile", schema)
        .header("Content-Profile", schema)
        .header("Content-Type", "application/json")
        .body(args.to_string())
        .send()
        .await
        .with_context(|| format!("rpc {rpc}"))?;
    let status = resp.status().as_u16();
    let retry_after = resp
        .headers()
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let body = resp
        .text()
        .await
        .with_context(|| format!("rpc {rpc}: reading the answer"))?;
    Ok(MembershipHttpAnswer {
        status,
        body,
        retry_after,
    })
}

/// Registry membership status for a tenant (ADR-066). This is the control-plane
/// status carried on each tenant schema's `auth_identities` registry (there is no
/// separate cross-tenant membership table) and surfaced to the client through the
/// `my_tenant_memberships()` SECURITY DEFINER RPC. It is the **authoritative**
/// disambiguator between a real access change and a transient outage — the daemon
/// keys terminal sync states on this, never on guessing from RLS-empty reads or a
/// 42501 alone (those also fire on a network blip / half-applied server state).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MembershipStatus {
    /// Admitted and syncing normally.
    Active,
    /// The workspace is suspended (an operator act). Sync stops, nothing is deleted,
    /// and the status is read again until the row is `active`.
    Suspended,
    /// The person was removed from the workspace (deactivation; nothing is deleted
    /// in the cloud). The device wipes the workspace's data. Recovery is the owner
    /// or an admin adding the person again, then "Sign out and unbind" and a new bind.
    Removed,
    /// A status string the client doesn't recognize — treated as non-terminal
    /// (never evict on an unknown value; a newer server enum must not strand a
    /// client into a false terminal state).
    Unknown(String),
}

impl MembershipStatus {
    /// Parse the registry status string (`active|suspended|removed`). The design has
    /// no `pending` status, so one parses as [`MembershipStatus::Unknown`].
    /// Case-insensitive; anything else is [`MembershipStatus::Unknown`].
    pub fn parse(s: &str) -> Self {
        match s.trim().to_ascii_lowercase().as_str() {
            "active" => Self::Active,
            "suspended" => Self::Suspended,
            "removed" => Self::Removed,
            other => Self::Unknown(other.to_string()),
        }
    }

    /// The canonical status string (round-trips [`MembershipStatus::parse`] for the
    /// known variants; an `Unknown` yields its wrapped value). Used to surface the
    /// status over gRPC.
    pub fn as_str(&self) -> &str {
        match self {
            Self::Active => "active",
            Self::Suspended => "suspended",
            Self::Removed => "removed",
            Self::Unknown(s) => s,
        }
    }

    /// The terminal sync state this status maps to, if any: `removed → Removed`,
    /// `suspended → Suspended`. `active` / `pending` / an unknown value are **not**
    /// terminal (return `None`).
    pub fn terminal_state(&self) -> Option<TerminalState> {
        match self {
            Self::Removed => Some(TerminalState::Removed),
            Self::Suspended => Some(TerminalState::Suspended),
            Self::Active | Self::Unknown(_) => None,
        }
    }
}

/// A state that stops the sync session. The two share machinery and differ in what
/// they do to local data: a removal wipes the workspace's data, a suspension deletes
/// nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TerminalState {
    /// Removed from the workspace (`removed`).
    Removed,
    /// The workspace is suspended (`suspended`); sync resumes when it is `active`.
    Suspended,
}

/// A tenant the signed-in user belongs to, as returned by `my_tenant_memberships()`.
/// The `status` is the authoritative registry lifecycle value; `role` is the
/// user's role in that tenant (`owner`/`tenant-admin`/`member`, open set).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TenantMembership {
    /// The `tenant` column of `my_tenant_memberships()`: the workspace's schema
    /// name (`tenant_<id>`), which is what the daemon binds a database to.
    pub tenant: String,
    /// The schema name when the RPC returns it as a separate column; otherwise the
    /// `tenant` column (see [`Self::schema_name`]).
    pub schema: Option<String>,
    /// The workspace's display name (the schema comment, or the schema name).
    pub display_name: Option<String>,
    /// The person node to bind: the allowed-email entry's or the caller's own
    /// identity's. `None` for `source = owner`, whose person node does not exist
    /// yet (the owner's first bind creates it from the local person).
    pub person_node_id: Option<String>,
    /// Why the row is offered: `bound` (an `auth_identities` row exists), `entry`
    /// (an active allowed-email entry matches the verified email) or `owner` (the
    /// provisioner-designated owner, not yet bound).
    pub source: Option<String>,
    /// Registry lifecycle status.
    pub status: MembershipStatus,
    /// The user's role in this tenant, if returned.
    pub role: Option<String>,
}

impl TenantMembership {
    /// The workspace's schema name: the separate `schema` column when present,
    /// else the `tenant` column.
    pub fn schema_name(&self) -> &str {
        self.schema.as_deref().unwrap_or(&self.tenant)
    }
}

/// The caller's tenant memberships, via `POST /rest/v1/rpc/my_tenant_memberships`
/// (ADR-066 discovery). This is a **control-plane** RPC (SECURITY DEFINER; it scans each
/// tenant schema's `auth_identities`), so it resolves in the `public` schema — NOT a tenant
/// schema — and returns exactly this JWT's own tenant rows.
///
/// The row decode is deliberately tolerant (optional fields + column-name aliases)
/// so a benign server-side shape addition doesn't break the client; an unrecognized
/// `status` string decodes to [`MembershipStatus::Unknown`] (non-terminal) rather
/// than erroring. Used by discovery-driven sign-in (0/1/N selection) and by the
/// reconcile-time terminal-state check.
pub async fn fetch_my_tenant_memberships(
    http: &reqwest::Client,
    base_url: &str,
    anon_key: &str,
    jwt: &str,
) -> Result<Vec<TenantMembership>> {
    let url = format!(
        "{}/rest/v1/rpc/my_tenant_memberships",
        base_url.trim_end_matches('/')
    );
    let resp = http
        .post(&url)
        .header("apikey", anon_key)
        .header("Authorization", format!("Bearer {jwt}"))
        // Control-plane RPC lives in the public schema, not a tenant schema.
        .header("Accept-Profile", "public")
        .header("Content-Profile", "public")
        .header("Content-Type", "application/json")
        .body("{}")
        .send()
        .await
        .context("rpc my_tenant_memberships")?;
    let status = resp.status().as_u16();
    let body = resp
        .text()
        .await
        .context("read my_tenant_memberships response body")?;
    if !(200..300).contains(&status) {
        bail!("my_tenant_memberships failed: HTTP {status}: {body}");
    }
    parse_tenant_memberships(&body)
}

/// Decode the `my_tenant_memberships()` response body into [`TenantMembership`]s.
/// Split out from the fetch so the pure decode is unit-testable without a network.
pub fn parse_tenant_memberships(body: &str) -> Result<Vec<TenantMembership>> {
    #[derive(serde::Deserialize)]
    struct Row {
        #[serde(alias = "tenant_id")]
        tenant: Option<String>,
        #[serde(alias = "tenant_schema", alias = "schema_name")]
        schema: Option<String>,
        status: Option<String>,
        role: Option<String>,
        display_name: Option<String>,
        person_node_id: Option<String>,
        source: Option<String>,
    }
    let rows: Vec<Row> =
        serde_json::from_str(body).context("decode my_tenant_memberships response")?;
    Ok(rows
        .into_iter()
        .map(|r| TenantMembership {
            tenant: r.tenant.unwrap_or_default(),
            schema: r.schema,
            status: r
                .status
                .as_deref()
                .map(MembershipStatus::parse)
                .unwrap_or(MembershipStatus::Unknown(String::new())),
            role: r.role,
            display_name: r.display_name,
            person_node_id: r.person_node_id,
            source: r.source,
        })
        .collect())
}

/// The registry status for one specific tenant among the caller's memberships,
/// matched by tenant id **or** schema name. `None` when the tenant isn't in the
/// list at all. The caller treats absence as unverified, never as `removed`: a
/// shape mismatch or a half-applied server state must not wipe a database.
pub fn status_for_tenant<'a>(
    memberships: &'a [TenantMembership],
    tenant_or_schema: &str,
) -> Option<&'a MembershipStatus> {
    row_for_tenant(memberships, tenant_or_schema).map(|m| &m.status)
}

/// The caller's row for one specific tenant among their memberships, matched by tenant id
/// **or** schema name, as [`status_for_tenant`] matches it.
pub fn row_for_tenant<'a>(
    memberships: &'a [TenantMembership],
    tenant_or_schema: &str,
) -> Option<&'a TenantMembership> {
    memberships
        .iter()
        .find(|m| m.tenant == tenant_or_schema || m.schema.as_deref() == Some(tenant_or_schema))
}

/// The sign-in tenant-selection outcome (sync#409), derived from the caller's
/// **active** memberships. Drives discovery-driven sign-in: the UI renders no
/// workspace, auto-selects the single tenant, or shows a picker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TenantSelection {
    /// Zero active tenants — the user belongs to no syncable workspace (a
    /// removed/suspended tenant is not offered).
    NoWorkspace,
    /// Exactly one active tenant — auto-select it (no picker).
    AutoSelect(TenantMembership),
    /// More than one active tenant — the UI must show a picker over these.
    Picker(Vec<TenantMembership>),
}

/// Choose the sign-in tenant from the caller's memberships (sync#409). Only
/// `active` tenants are selectable — `suspended`/`removed` (terminal) are excluded: `0 → NoWorkspace`, `1 →
/// AutoSelect`, `N → Picker`.
pub fn select_tenant(memberships: &[TenantMembership]) -> TenantSelection {
    let mut active: Vec<TenantMembership> = memberships
        .iter()
        .filter(|m| m.status == MembershipStatus::Active)
        .cloned()
        .collect();
    match active.len() {
        0 => TenantSelection::NoWorkspace,
        1 => TenantSelection::AutoSelect(active.pop().expect("len checked == 1")),
        _ => TenantSelection::Picker(active),
    }
}

/// The membership delta between the last-known set and the current set.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct MembershipDelta {
    /// Collections now visible that weren't before — need a catch-up replay
    /// (their rows predate the cursor).
    pub gained: Vec<String>,
    /// Collections no longer visible — their local rows should be dropped.
    pub lost: Vec<String>,
}

impl MembershipDelta {
    /// `true` when nothing changed (no replay or drop needed).
    pub fn is_empty(&self) -> bool {
        self.gained.is_empty() && self.lost.is_empty()
    }
}

/// Minimum known-set size before the proportional wholesale-loss guard engages.
/// Below this, a majority drop is plausibly a real membership change (a user in
/// 1–3 collections leaving most of them), so we don't treat it as suspect.
const WHOLESALE_LOSS_MIN_SET: usize = 4;

/// `true` when a freshly-fetched membership set looks like a transient bad-but-200
/// RPC (RLS/JWT hiccup, half-applied server state, regression) rather than a real
/// change — so the caller holds destructive lost-handling (which would otherwise
/// `drop_collection_subtree` every dropped collection) until later reads corroborate
/// it ([`SuspectLoss`]).
///
/// Two cases:
/// 1. The fetch is **empty** but memberships were previously known.
/// 2. The fetch drops **more than half** of a reasonably-sized known set
///    (`>= WHOLESALE_LOSS_MIN_SET`). The old guard only covered the empty case, so
///    a flaky RPC returning a single stale collection passed it and wiped all the
///    others. Small known sets are exempt (a majority drop there is plausibly real).
pub fn is_suspicious_wholesale_loss(known: &[String], current: &[String]) -> bool {
    if known.is_empty() {
        return false;
    }
    if current.is_empty() {
        return true;
    }
    if known.len() < WHOLESALE_LOSS_MIN_SET {
        return false;
    }
    let retained = current.iter().filter(|c| known.contains(c)).count();
    let dropped = known.len() - retained;
    dropped * 2 > known.len()
}

/// How many reads in a row must show the same suspect loss before it is applied.
pub const SUSPECT_LOSS_SIGHTINGS: u32 = 3;

/// The least time, in minutes, between the first and the latest of those reads. The
/// reconcile runs on connect, on every token refresh and on a 5-minute timer, so a
/// burst of reconnects cannot corroborate a loss on its own.
pub const SUSPECT_LOSS_SPAN_MINUTES: i64 = 10;

/// A membership read that [`is_suspicious_wholesale_loss`] flagged, kept until later
/// reads either confirm it or end it. A transient bad-but-200 answer does not repeat
/// itself for ten minutes; a real loss does. Holding the loss forever instead would
/// keep the lost subtrees on the device and, because the known set then never
/// changes, flag every later read the same way.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SuspectLoss {
    /// The known collections the reads left out, sorted.
    pub dropped: Vec<String>,
    /// When a read first left out exactly these collections.
    pub first_seen: DateTime<Utc>,
    /// How many reads in a row have left out exactly these collections.
    pub sightings: u32,
}

impl SuspectLoss {
    /// Count one more suspect read that left out `dropped` at `now`. The same loss as
    /// `prev` adds a sighting; any other loss starts over.
    pub fn observe(prev: Option<&SuspectLoss>, dropped: Vec<String>, now: DateTime<Utc>) -> Self {
        match prev {
            Some(prev) if prev.dropped == dropped => SuspectLoss {
                dropped,
                first_seen: prev.first_seen,
                sightings: prev.sightings.saturating_add(1),
            },
            _ => SuspectLoss {
                dropped,
                first_seen: now,
                sightings: 1,
            },
        }
    }

    /// Seen often enough, and over long enough, to be taken as a real change.
    pub fn is_corroborated(&self, now: DateTime<Utc>) -> bool {
        self.sightings >= SUSPECT_LOSS_SIGHTINGS
            && now - self.first_seen >= chrono::Duration::minutes(SUSPECT_LOSS_SPAN_MINUTES)
    }
}

/// The collections of `known` that `current` leaves out, sorted and deduplicated.
pub fn dropped_collections(known: &[String], current: &[String]) -> Vec<String> {
    let current: BTreeSet<&String> = current.iter().collect();
    known
        .iter()
        .filter(|k| !current.contains(k))
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

/// Pure diff: what was gained / lost going from `known` to `current`. Order- and
/// duplicate-insensitive; results are sorted for determinism.
pub fn diff_membership(known: &[String], current: &[String]) -> MembershipDelta {
    let known: BTreeSet<&String> = known.iter().collect();
    let current: BTreeSet<&String> = current.iter().collect();
    MembershipDelta {
        gained: current.difference(&known).map(|s| (*s).clone()).collect(),
        lost: known.difference(&current).map(|s| (*s).clone()).collect(),
    }
}

/// Access-aware diff: keyed on ACCESSIBILITY plus the person's own membership
/// edges. `accessible` is the RLS-visible subset of `known ∪ current` (from
/// [`fetch_accessible_collections`]); `top_level` names the collections of `known`
/// that are roots on this device (filed under no other collection). Versus
/// [`diff_membership`]:
///
/// - **gained** = newly a member (`current − known`) AND actually accessible — so a
///   membership to a collection that's shadowed/invisible isn't replayed.
/// - **lost** = a known collection that is no longer accessible (`known − accessible`),
///   covering a collection still in `my_collection_ids` that a newly-restricted
///   ancestor has transitively hidden (the gap), and a removed membership of a
///   collection whose row is hidden too; PLUS a known TOP-LEVEL collection the person
///   is no longer a member of (`top_level − current`). The second part exists because a
///   collection is always a root in the cloud and the access walk covers only a
///   node's ancestors: the row of a top-level restricted collection stays readable by
///   the whole workspace, so the probe still returns it after a removal, and nothing
///   the cloud answers to a non-member tells it from an open collection. The person's
///   own membership edges (`my_collection_ids`) are what shows the removal. A
///   sub-collection is judged by the probe alone (its row is gated by its ancestors),
///   and the default open collection is never lost this way: it is open to everyone
///   whatever the edges say.
///
/// `new_known` therefore converges to `accessible ∩ (known ∪ current)` minus the
/// removed top-level collections, so a shadowed or removed collection neither
/// replays nor lingers (no flip-flop). Sorted for determinism.
pub fn diff_membership_with_access(
    known: &[String],
    current: &[String],
    accessible: &[String],
    top_level: &[String],
) -> MembershipDelta {
    let known: BTreeSet<&String> = known.iter().collect();
    let current: BTreeSet<&String> = current.iter().collect();
    let accessible: BTreeSet<&String> = accessible.iter().collect();
    let top_level: BTreeSet<&String> = top_level.iter().collect();
    MembershipDelta {
        gained: current
            .difference(&known)
            .filter(|c| accessible.contains(*c))
            .map(|s| (*s).clone())
            .collect(),
        lost: known
            .iter()
            .filter(|c| {
                !accessible.contains(*c)
                    || (top_level.contains(*c)
                        && !current.contains(*c)
                        && c.as_str() != crate::push::LEGACY_DEFAULT_COLLECTION_ID)
            })
            .map(|s| (**s).clone())
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn no_change_is_empty() {
        let d = diff_membership(&v(&["a", "b"]), &v(&["b", "a"]));
        assert!(d.is_empty(), "same set (any order) ⇒ no delta");
    }

    #[test]
    fn accessible_query_quotes_and_encodes_special_ids() {
        let chunk = v(&["a,b", r#"q"uote"#, "p(ar)en", r"back\slash"]);
        let params = accessible_collections_query(&chunk);
        assert_eq!(
            params[3],
            (
                "id",
                r#"in.("a,b","q\"uote","p(ar)en","back\\slash")"#.to_string()
            )
        );
        // Through the real reqwest builder: the value must be percent-encoded, and
        // decode back to exactly the quoted filter.
        let req = reqwest::Client::new()
            .get("http://h/rest/v1/nodes")
            .query(&params)
            .build()
            .unwrap();
        let url = req.url();
        let raw = url.query().unwrap();
        assert!(!raw.contains('"') && !raw.contains('\\') && !raw.contains(' '));
        assert!(raw.contains("%22") && raw.contains("%5C") && raw.contains("%2C"));
        let id = url.query_pairs().find(|(k, _)| k == "id").unwrap().1;
        assert_eq!(id, params[3].1);
    }

    /// A collection's cloud row is typed `collection` and nothing else.
    #[test]
    fn accessible_query_asks_for_the_collection_type_only() {
        let params = accessible_collections_query(&v(&["c"]));
        let node_type: Vec<&String> = params
            .iter()
            .filter(|(k, _)| *k == "node_type")
            .map(|(_, v)| v)
            .collect();
        assert_eq!(node_type, vec![&r#"in.("collection")"#.to_string()]);
    }

    /// A one-route HTTP mock for `collection_restriction`: answers `(status, body)` and
    /// records the `p_collections` of every call.
    async fn restriction_mock(
        status: u16,
        body: String,
    ) -> (String, std::sync::Arc<std::sync::Mutex<Vec<Vec<String>>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let calls: std::sync::Arc<std::sync::Mutex<Vec<Vec<String>>>> = Default::default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let recorded = calls.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let (recorded, body) = (recorded.clone(), body.clone());
                tokio::spawn(async move {
                    let mut raw = Vec::new();
                    let mut buf = vec![0u8; 8192];
                    loop {
                        let n = sock.read(&mut buf).await.unwrap_or(0);
                        raw.extend_from_slice(&buf[..n]);
                        let text = String::from_utf8_lossy(&raw).to_string();
                        if let Some((h, b)) = text.split_once("\r\n\r\n") {
                            let want = h
                                .lines()
                                .find_map(|l| {
                                    l.to_ascii_lowercase()
                                        .strip_prefix("content-length:")
                                        .and_then(|v| v.trim().parse::<usize>().ok())
                                })
                                .unwrap_or(0);
                            if b.len() >= want {
                                break;
                            }
                        }
                        if n == 0 {
                            break;
                        }
                    }
                    let text = String::from_utf8_lossy(&raw).to_string();
                    let (head, payload) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
                    assert!(head.starts_with("POST /rest/v1/rpc/collection_restriction "));
                    assert!(head
                        .to_ascii_lowercase()
                        .contains("accept-profile: tenant_x"));
                    assert!(head
                        .to_ascii_lowercase()
                        .contains("content-profile: tenant_x"));
                    assert!(head
                        .to_ascii_lowercase()
                        .contains("authorization: bearer jwt"));
                    assert!(head.to_ascii_lowercase().contains("apikey: k"));
                    let asked: Vec<String> = serde_json::from_str::<serde_json::Value>(payload)
                        .unwrap()["p_collections"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|v| v.as_str().unwrap().to_string())
                        .collect();
                    recorded.lock().unwrap().push(asked);
                    let resp = format!(
                        "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        (format!("http://{addr}"), calls)
    }

    async fn restricted_of(base: &str, ids: &[String]) -> BTreeSet<String> {
        fetch_restricted_collections(&reqwest::Client::new(), base, "k", "tenant_x", "jwt", ids)
            .await
    }

    #[tokio::test]
    async fn restriction_only_true_rows_are_returned() {
        let body = serde_json::json!([
            { "collection_id": "a", "is_restricted": true },
            { "collection_id": "b", "is_restricted": false },
            { "collection_id": "not-asked", "is_restricted": true },
        ])
        .to_string();
        let (base, calls) = restriction_mock(200, body).await;
        let got = restricted_of(&base, &v(&["a", "b", "c"])).await;
        assert_eq!(got, BTreeSet::from(["a".to_string()]), "c has no row: kept");
        assert_eq!(*calls.lock().unwrap(), vec![v(&["a", "b", "c"])]);
    }

    /// A membership answer cut off mid-read is a read failure, not an empty body that then
    /// "does not decode".
    #[tokio::test]
    async fn a_cut_off_membership_answer_names_the_read_failure() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let _ = sock.read(&mut buf).await;
                    let _ = sock
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 500\r\nConnection: close\r\n\r\n[\"a\"")
                        .await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        let err = fetch_my_collections(
            &reqwest::Client::new(),
            &format!("http://{addr}"),
            "k",
            "tenant_x",
            "jwt",
        )
        .await
        .unwrap_err();
        let full = format!("{err:#}");
        assert!(
            full.contains("read my_collection_ids response body"),
            "{full}"
        );
        assert!(!full.contains("decode"), "{full}");
    }

    #[tokio::test]
    async fn restriction_empty_input_makes_no_call() {
        let (base, calls) = restriction_mock(200, "[]".into()).await;
        assert!(restricted_of(&base, &[]).await.is_empty());
        assert!(calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn restriction_any_failure_returns_nothing() {
        let rows = r#"[{"collection_id":"a","is_restricted":true}]"#;
        for (name, status, body) in [
            ("404 no migration 34", 404, r#"{"code":"PGRST202"}"#),
            ("500", 500, rows),
            ("401", 401, rows),
            (
                "not an array",
                200,
                r#"{"collection_id":"a","is_restricted":true}"#,
            ),
            ("row missing a field", 200, r#"[{"collection_id":"a"}]"#),
            (
                "is_restricted not a bool",
                200,
                r#"[{"collection_id":"a","is_restricted":"true"}]"#,
            ),
            (
                "one bad row spoils the batch",
                200,
                r#"[{"collection_id":"a","is_restricted":true},{"x":1}]"#,
            ),
            ("empty body", 200, ""),
        ] {
            let (base, _) = restriction_mock(status, body.to_string()).await;
            assert!(restricted_of(&base, &v(&["a"])).await.is_empty(), "{name}");
        }
        // Nobody listening: a transport failure is a keep too.
        assert!(restricted_of("http://127.0.0.1:1", &v(&["a"]))
            .await
            .is_empty());
    }

    /// 200 ids are one call, 201 are two (200 + 1), 401 are three.
    #[tokio::test]
    async fn restriction_chunks_at_200_ids() {
        for (n, sizes) in [
            (200usize, vec![200usize]),
            (201, vec![200, 1]),
            (401, vec![200, 200, 1]),
        ] {
            let ids: Vec<String> = (0..n).map(|i| format!("id-{i}")).collect();
            let all_true: Vec<_> = ids
                .iter()
                .map(|i| serde_json::json!({ "collection_id": i, "is_restricted": true }))
                .collect();
            let (base, calls) =
                restriction_mock(200, serde_json::json!(all_true).to_string()).await;
            let got = restricted_of(&base, &ids).await;
            let seen: Vec<usize> = calls.lock().unwrap().iter().map(Vec::len).collect();
            assert_eq!(seen, sizes, "{n} ids");
            // The mock answers every id on each call; only ids of that chunk count.
            assert_eq!(got.len(), n, "{n} ids: every chunk's answer is read");
        }
    }

    /// A failed chunk keeps its own ids; another chunk's `true` still counts.
    #[tokio::test]
    async fn restriction_a_failed_chunk_does_not_cancel_the_others() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let ids: Vec<String> = (0..201).map(|i| format!("id-{i}")).collect();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let mut n = 0;
            while let Ok((mut sock, _)) = listener.accept().await {
                n += 1;
                let mut buf = vec![0u8; 65536];
                let _ = sock.read(&mut buf).await;
                let (code, body) = if n == 1 {
                    (500, "boom".to_string())
                } else {
                    (
                        200,
                        r#"[{"collection_id":"id-200","is_restricted":true}]"#.to_string(),
                    )
                };
                let resp = format!(
                    "HTTP/1.1 {code} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.shutdown().await;
            }
        });
        let got = restricted_of(&format!("http://{addr}"), &ids).await;
        assert_eq!(got, BTreeSet::from(["id-200".to_string()]));
    }

    #[tokio::test]
    async fn fetch_reachable_empty_input_skips_call() {
        // No gained collections ⇒ no RPC round trip (the unroutable URL would error
        // if the guard didn't short-circuit).
        let http = reqwest::Client::new();
        let r = fetch_reachable_node_ids(&http, "http://127.0.0.1:1", "k", "tenant_x", "jwt", &[])
            .await
            .expect("empty input returns Ok without calling out");
        assert!(r.is_empty());
    }

    #[test]
    fn detects_gained_and_lost() {
        let d = diff_membership(&v(&["a", "b"]), &v(&["b", "c"]));
        assert_eq!(d.gained, v(&["c"]));
        assert_eq!(d.lost, v(&["a"]));
    }

    #[test]
    fn first_sync_gains_everything() {
        let d = diff_membership(&[], &v(&["a", "b"]));
        assert_eq!(d.gained, v(&["a", "b"]));
        assert!(d.lost.is_empty());
    }

    #[test]
    fn losing_all_drops_everything() {
        let d = diff_membership(&v(&["a", "b"]), &[]);
        assert!(d.gained.is_empty());
        assert_eq!(d.lost, v(&["a", "b"]));
    }

    #[test]
    fn duplicates_collapse() {
        let d = diff_membership(&v(&["a", "a"]), &v(&["a", "b", "b"]));
        assert_eq!(d.gained, v(&["b"]));
        assert!(d.lost.is_empty());
    }

    #[test]
    fn access_diff_drops_shadowed_membership() {
        // `b` is still a member (in current) but no longer accessible
        // (transitively shadowed by a restricted ancestor) ⇒ lost, even though the
        // plain membership diff would keep it.
        let known = v(&["a", "b"]);
        let current = v(&["a", "b"]); // membership unchanged
        let accessible = v(&["a"]); // b now invisible to RLS
        let d = diff_membership_with_access(&known, &current, &accessible, &[]);
        assert!(d.gained.is_empty());
        assert_eq!(
            d.lost,
            v(&["b"]),
            "shadowed member collection must be dropped"
        );
        // Plain membership diff misses it (the bug being fixed).
        assert!(diff_membership(&known, &current).is_empty());
    }

    #[test]
    fn access_diff_gains_only_accessible() {
        // A newly-member collection that's accessible replays; one that's invisible
        // (shadowed at the moment of join) does not.
        let d = diff_membership_with_access(&v(&["a"]), &v(&["a", "b", "c"]), &v(&["a", "b"]), &[]);
        assert_eq!(
            d.gained,
            v(&["b"]),
            "only the accessible new member is gained"
        );
        assert!(
            d.lost.is_empty(),
            "a still-accessible known collection is kept"
        );
    }

    #[test]
    fn access_diff_no_flip_flop_for_shadowed() {
        // After `b` is dropped (no longer known) but still a member, the next pass
        // must NOT re-gain it while it stays inaccessible — else replay/drop churns
        // every reconnect.
        let d = diff_membership_with_access(&v(&["a"]), &v(&["a", "b"]), &v(&["a"]), &[]);
        assert!(
            d.gained.is_empty(),
            "a shadowed member must not be re-gained"
        );
        assert!(d.lost.is_empty());
    }

    #[test]
    fn access_diff_keeps_a_non_member_sub_collection_the_probe_still_returns() {
        // A sub-collection's row is gated by its ancestors, so the probe is
        // truthful for it: still returned ⇒ still reachable (here through the
        // parent) ⇒ kept, whatever its own membership edge says.
        let d =
            diff_membership_with_access(&v(&["a", "s"]), &v(&["a"]), &v(&["a", "s"]), &v(&["a"]));
        assert!(d.lost.is_empty());
        assert!(d.gained.is_empty());
    }

    #[test]
    fn access_diff_drops_a_removed_top_level_collection_the_probe_still_returns() {
        // The row of a top-level restricted collection stays readable by the whole
        // workspace, so the probe still returns it after the removal: the person's
        // own membership edges are what show it.
        let d = diff_membership_with_access(
            &v(&["a", "t"]),
            &v(&["a"]),
            &v(&["a", "t"]),
            &v(&["a", "t"]),
        );
        assert_eq!(d.lost, v(&["t"]));
    }

    #[test]
    fn access_diff_keeps_a_top_level_collection_the_person_is_still_a_member_of() {
        let d = diff_membership_with_access(
            &v(&["a", "t"]),
            &v(&["a", "t"]),
            &v(&["a", "t"]),
            &v(&["a", "t"]),
        );
        assert!(d.lost.is_empty());
    }

    #[test]
    fn access_diff_never_drops_the_default_open_collection_for_a_missing_edge() {
        let open = crate::push::LEGACY_DEFAULT_COLLECTION_ID;
        let d = diff_membership_with_access(&v(&[open]), &[], &v(&[open]), &v(&[open]));
        assert!(d.lost.is_empty());
    }

    #[test]
    fn wholesale_loss_guard() {
        // Empty fetch while memberships were known ⇒ suspect (skip destructive drop).
        assert!(is_suspicious_wholesale_loss(&v(&["a", "b"]), &[]));
        // A genuine single loss is NOT wholesale — handled normally.
        assert!(!is_suspicious_wholesale_loss(&v(&["a", "b"]), &v(&["a"])));
        // First sync (nothing known yet) into empty is not suspect.
        assert!(!is_suspicious_wholesale_loss(&[], &[]));
        // Empty known with a real current is a normal first-sync gain.
        assert!(!is_suspicious_wholesale_loss(&[], &v(&["a"])));
    }

    #[test]
    fn wholesale_loss_guard_is_proportional() {
        // A flaky-but-200 RPC returning ONE stale collection out of many must
        // be suspect (the old empty-only guard let this wipe all the others).
        assert!(is_suspicious_wholesale_loss(
            &v(&["a", "b", "c", "d", "e"]),
            &v(&["a"])
        ));
        // Dropping more than half of a large set ⇒ suspect.
        assert!(is_suspicious_wholesale_loss(
            &v(&["a", "b", "c", "d"]),
            &v(&["a"])
        ));
        // Dropping exactly half (or fewer) of a large set ⇒ a plausible real change.
        assert!(!is_suspicious_wholesale_loss(
            &v(&["a", "b", "c", "d"]),
            &v(&["a", "b"])
        ));
        // Small known sets are exempt — a majority drop there is plausibly real.
        assert!(!is_suspicious_wholesale_loss(
            &v(&["a", "b", "c"]),
            &v(&["a"])
        ));
        // A current containing only NEW (gained) collections still counts the known
        // ones as fully dropped ⇒ suspect for a large known set.
        assert!(is_suspicious_wholesale_loss(
            &v(&["a", "b", "c", "d"]),
            &v(&["z"])
        ));
    }

    #[test]
    fn dropped_collections_are_the_known_ones_left_out_sorted() {
        assert_eq!(
            dropped_collections(&v(&["d", "a", "c", "b", "a"]), &v(&["c", "z"])),
            v(&["a", "b", "d"])
        );
        assert!(dropped_collections(&v(&["a"]), &v(&["a", "b"])).is_empty());
    }

    fn at(minutes: i64) -> DateTime<Utc> {
        DateTime::<Utc>::from_timestamp(1_800_000_000, 0).unwrap()
            + chrono::Duration::minutes(minutes)
    }

    /// The same loss read again adds a sighting and keeps when it was first seen; any
    /// other loss starts the count over.
    #[test]
    fn a_suspect_loss_counts_only_the_same_loss_in_a_row() {
        let first = SuspectLoss::observe(None, v(&["b", "c"]), at(0));
        assert_eq!((first.sightings, first.first_seen), (1, at(0)));

        let again = SuspectLoss::observe(Some(&first), v(&["b", "c"]), at(5));
        assert_eq!((again.sightings, again.first_seen), (2, at(0)));

        let other = SuspectLoss::observe(Some(&again), v(&["b"]), at(7));
        assert_eq!((other.sightings, other.first_seen), (1, at(7)));
        assert_eq!(other.dropped, v(&["b"]));
    }

    /// Corroboration takes both: enough reads, and enough time between the first and
    /// the latest. A burst of reconnects is not enough, nor are two reads far apart.
    #[test]
    fn a_suspect_loss_is_corroborated_by_three_reads_over_ten_minutes() {
        let mut loss = SuspectLoss::observe(None, v(&["b"]), at(0));
        for minute in [1, 2] {
            loss = SuspectLoss::observe(Some(&loss), v(&["b"]), at(minute));
        }
        assert_eq!(loss.sightings, SUSPECT_LOSS_SIGHTINGS);
        assert!(!loss.is_corroborated(at(SUSPECT_LOSS_SPAN_MINUTES - 1)));
        assert!(loss.is_corroborated(at(SUSPECT_LOSS_SPAN_MINUTES)));

        let two_reads = SuspectLoss {
            dropped: v(&["b"]),
            first_seen: at(0),
            sightings: SUSPECT_LOSS_SIGHTINGS - 1,
        };
        assert!(!two_reads.is_corroborated(at(24 * 60)));
    }

    #[test]
    fn membership_status_parses_case_insensitively() {
        // The design has no pending status: it is just an unrecognised value.
        assert_eq!(
            MembershipStatus::parse("pending"),
            MembershipStatus::Unknown("pending".into())
        );
        assert_eq!(MembershipStatus::parse("ACTIVE"), MembershipStatus::Active);
        assert_eq!(
            MembershipStatus::parse(" Suspended "),
            MembershipStatus::Suspended
        );
        assert_eq!(
            MembershipStatus::parse("removed"),
            MembershipStatus::Removed
        );
        assert_eq!(
            MembershipStatus::parse("frozen"),
            MembershipStatus::Unknown("frozen".into())
        );
    }

    #[test]
    fn only_removed_and_suspended_are_terminal() {
        // removed → Removed, suspended → Suspended; everything else keeps
        // the session running (never wipe on active/unknown).
        assert_eq!(
            MembershipStatus::Removed.terminal_state(),
            Some(TerminalState::Removed)
        );
        assert_eq!(
            MembershipStatus::Suspended.terminal_state(),
            Some(TerminalState::Suspended)
        );
        assert_eq!(MembershipStatus::Active.terminal_state(), None);
        assert_eq!(
            MembershipStatus::Unknown("frozen".into()).terminal_state(),
            None,
            "an unrecognized server status must NOT strand the client into a terminal state"
        );
    }

    #[test]
    fn parse_tenant_memberships_is_tolerant() {
        // Canonical column names + aliases (tenant_id / tenant_schema) both decode;
        // a missing status → Unknown(""); extra fields are ignored.
        let body = r#"[
            {"tenant_id":"t1","tenant_schema":"tenant_t1","status":"active","role":"owner","extra":1},
            {"tenant":"t2","schema_name":"tenant_t2","status":"REMOVED"},
            {"tenant_id":"t3"}
        ]"#;
        let rows = parse_tenant_memberships(body).unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].tenant, "t1");
        assert_eq!(rows[0].schema.as_deref(), Some("tenant_t1"));
        assert_eq!(rows[0].status, MembershipStatus::Active);
        assert_eq!(rows[0].role.as_deref(), Some("owner"));
        assert_eq!(rows[1].tenant, "t2");
        assert_eq!(rows[1].schema.as_deref(), Some("tenant_t2"));
        assert_eq!(rows[1].status, MembershipStatus::Removed);
        assert_eq!(
            rows[2].status,
            MembershipStatus::Unknown(String::new()),
            "a row without a status decodes to a non-terminal Unknown, not an error"
        );
    }

    #[test]
    fn status_for_tenant_matches_id_or_schema_and_absent_is_none() {
        let rows = parse_tenant_memberships(
            r#"[{"tenant_id":"t1","tenant_schema":"tenant_t1","status":"suspended"}]"#,
        )
        .unwrap();
        assert_eq!(
            status_for_tenant(&rows, "t1"),
            Some(&MembershipStatus::Suspended),
            "matched by tenant id"
        );
        assert_eq!(
            status_for_tenant(&rows, "tenant_t1"),
            Some(&MembershipStatus::Suspended),
            "matched by schema name"
        );
        assert_eq!(
            status_for_tenant(&rows, "t-absent"),
            None,
            "a tenant not in the membership list yields None (the caller treats it as unverified)"
        );
    }

    #[test]
    fn membership_status_as_str_round_trips() {
        for s in ["active", "suspended", "removed"] {
            assert_eq!(MembershipStatus::parse(s).as_str(), s);
        }
        assert_eq!(
            MembershipStatus::Unknown("frozen".into()).as_str(),
            "frozen"
        );
    }

    /// The discovery function's six columns decode, and the `tenant` column is the
    /// workspace's schema name.
    #[test]
    fn discovery_rows_decode_every_column() {
        let rows = parse_tenant_memberships(
            r#"[
                {"tenant":"tenant_acme","display_name":"Acme Inc","person_node_id":"p-1",
                 "role":"member","status":"active","source":"entry"},
                {"tenant":"tenant_zed","display_name":"tenant_zed","person_node_id":null,
                 "role":"owner","status":"active","source":"owner"}
            ]"#,
        )
        .unwrap();
        assert_eq!(rows[0].schema_name(), "tenant_acme");
        assert_eq!(rows[0].display_name.as_deref(), Some("Acme Inc"));
        assert_eq!(rows[0].person_node_id.as_deref(), Some("p-1"));
        assert_eq!(rows[0].source.as_deref(), Some("entry"));
        assert_eq!(rows[0].role.as_deref(), Some("member"));
        assert_eq!(rows[0].status, MembershipStatus::Active);
        // The owner's first bind has no person node yet.
        assert_eq!(rows[1].person_node_id, None);
        assert_eq!(rows[1].source.as_deref(), Some("owner"));
    }

    #[test]
    fn select_tenant_zero_one_many() {
        // 0 active → NoWorkspace (a lone suspended/removed is not selectable).
        let rows = parse_tenant_memberships(
            r#"[{"tenant_id":"t1","status":"removed"},{"tenant_id":"t2","status":"suspended"}]"#,
        )
        .unwrap();
        assert_eq!(select_tenant(&rows), TenantSelection::NoWorkspace);

        // 1 active → AutoSelect that one (ignoring non-active siblings).
        let rows = parse_tenant_memberships(
            r#"[{"tenant_id":"t1","status":"removed"},{"tenant_id":"t2","tenant_schema":"tenant_t2","status":"active","role":"member"}]"#,
        )
        .unwrap();
        match select_tenant(&rows) {
            TenantSelection::AutoSelect(t) => {
                assert_eq!(t.tenant, "t2");
                assert_eq!(t.schema.as_deref(), Some("tenant_t2"));
            }
            other => panic!("expected AutoSelect, got {other:?}"),
        }

        // N active → Picker over exactly the active ones.
        let rows = parse_tenant_memberships(
            r#"[
                {"tenant_id":"a","status":"active"},
                {"tenant_id":"b","status":"active"},
                {"tenant_id":"c","status":"removed"}
            ]"#,
        )
        .unwrap();
        match select_tenant(&rows) {
            TenantSelection::Picker(ts) => {
                assert_eq!(ts.len(), 2, "removed tenant excluded from the picker");
                assert!(ts.iter().all(|t| t.status == MembershipStatus::Active));
            }
            other => panic!("expected Picker, got {other:?}"),
        }

        // Empty membership list → NoWorkspace.
        assert_eq!(select_tenant(&[]), TenantSelection::NoWorkspace);
    }

    /// Serve one canned raw HTTP response on a loopback port, then close.
    async fn serve_once(raw: &'static str) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 4096];
            let _ = sock.read(&mut buf).await;
            sock.write_all(raw.as_bytes()).await.unwrap();
            let _ = sock.shutdown().await;
        });
        format!("http://{addr}")
    }

    async fn call(base: &str) -> Result<MembershipHttpAnswer> {
        let http = reqwest::Client::new();
        call_membership_rpc_detailed(
            &http,
            base,
            "anon",
            "tenant_a",
            "jwt",
            "list_people",
            &serde_json::json!({}),
        )
        .await
    }

    #[tokio::test]
    async fn the_detailed_call_returns_the_status_body_and_retry_after() {
        let base = serve_once(
            "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 17\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
        )
        .await;
        let a = call(&base).await.unwrap();
        assert_eq!(a.status, 429);
        assert_eq!(a.body, "{}");
        assert_eq!(a.retry_after.as_deref(), Some("17"));
        let base =
            serve_once("HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nnull")
                .await;
        let a = call(&base).await.unwrap();
        assert_eq!((a.status, a.retry_after), (200, None));
        // The older call returns the same status and body.
        let base =
            serve_once("HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nnull")
                .await;
        let http = reqwest::Client::new();
        let (st, body) =
            call_membership_rpc(&http, &base, "a", "t", "j", "r", &serde_json::json!({}))
                .await
                .unwrap();
        assert_eq!((st, body.as_str()), (200, "null"));
    }

    #[tokio::test]
    async fn an_answer_cut_off_mid_body_is_a_failure_not_an_empty_body() {
        // The header promises 100 bytes and the connection closes after 3.
        let base =
            serve_once("HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\nabc")
                .await;
        assert!(call(&base).await.is_err());
        let base =
            serve_once("HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\nabc")
                .await;
        let http = reqwest::Client::new();
        assert!(
            call_membership_rpc(&http, &base, "a", "t", "j", "r", &serde_json::json!({}))
                .await
                .is_err()
        );
    }
}
