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
    let body = resp.text().await.unwrap_or_default();
    if !(200..300).contains(&status) {
        bail!("my_collection_ids failed: HTTP {status}: {body}");
    }
    serde_json::from_str(&body).context("decode my_collection_ids response")
}

/// The RLS-visible subset of `ids` among the tenant's collection nodes, via
/// `GET /rest/v1/nodes?id=in.(...)&node_type=eq.collection&is_deleted=eq.false`.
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
        let body = resp.text().await.unwrap_or_default();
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
/// `.query()` so the quoted `in.(...)` value is percent-encoded.
fn accessible_collections_query(chunk: &[String]) -> Vec<(&'static str, String)> {
    vec![
        ("select", "id".to_string()),
        ("node_type", "eq.collection".to_string()),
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
    let body = resp.text().await.unwrap_or_default();
    if !(200..300).contains(&status) {
        bail!("collection_reachable_node_ids failed: HTTP {status}: {body}");
    }
    serde_json::from_str(&body).context("decode collection_reachable_node_ids response")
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
    let body = resp.text().await.unwrap_or_default();
    Ok((status, body))
}

/// Registry membership status for a tenant (ADR-066). This is the control-plane
/// status carried on `platform.auth_links` and surfaced to the client through the
/// `my_tenant_memberships()` SECURITY DEFINER RPC. It is the **authoritative**
/// disambiguator between a real access change and a transient outage — the daemon
/// keys terminal sync states on this, never on guessing from RLS-empty reads or a
/// 42501 alone (those also fire on a network blip / half-applied server state).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MembershipStatus {
    /// Admitted and syncing normally.
    Active,
    /// Access paused — a lapsed subscription (billing) parks the workspace
    /// read-only/local-only until re-subscription within the retention window.
    Suspended,
    /// Removed from the tenant — the user's `auth_links` row is gone/removed.
    /// Recovery only by the owner or an admin adding the person again (re-runs the bind flow).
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

    /// The terminal sync state this status maps to, if any (see `TerminalState`):
    /// `removed → Evicted`, `suspended → SubscriptionExpired`. `active` / an unknown
    /// value are **not** terminal (return `None`) — the session keeps
    /// running / reconnecting.
    pub fn terminal_state(&self) -> Option<TerminalState> {
        match self {
            Self::Removed => Some(TerminalState::Evicted),
            Self::Suspended => Some(TerminalState::SubscriptionExpired),
            Self::Active | Self::Unknown(_) => None,
        }
    }
}

/// A terminal sync state: the session stops, ALL local data is retained, the
/// outbox is parked (no retry loop, no discard), and the sync pill shows distinct
/// copy. The two states share machinery and differ only in copy + recoverability.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TerminalState {
    /// Removed from the workspace (`removed`). Recovery only by the owner or an admin adding the person again.
    Evicted,
    /// Subscription lapsed (`suspended`). Cached data stays (local-only mode);
    /// re-subscription within the retention window drains the parked outbox and
    /// sync resumes automatically.
    SubscriptionExpired,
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
/// (ADR-066 discovery). This is a **control-plane** RPC (SECURITY DEFINER over
/// `platform.auth_links`), so it resolves in the `public` schema — NOT a tenant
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
    let body = resp.text().await.unwrap_or_default();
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
/// list at all — an absent `auth_links` row, which the caller treats exactly like
/// `removed` (the row was deleted, e.g. after full tenant deletion), NOT like an
/// outage (an outage is a fetch error, handled separately by the caller).
pub fn status_for_tenant<'a>(
    memberships: &'a [TenantMembership],
    tenant_or_schema: &str,
) -> Option<&'a MembershipStatus> {
    memberships
        .iter()
        .find(|m| m.tenant == tenant_or_schema || m.schema.as_deref() == Some(tenant_or_schema))
        .map(|m| &m.status)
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

/// The terminal sync state for the daemon's bound tenant, given the caller's
/// memberships (see `TerminalState`). `None` when the tenant is active, unknown, or
/// **not present** in the list. Absence is deliberately NON-terminal: a benign RPC
/// shape mismatch (e.g. the row is keyed by an id the daemon can't match against
/// its schema name) must never false-evict a user; only an explicit
/// `removed`/`suspended` status on the matched tenant is authoritative.
pub fn terminal_state_for(
    memberships: &[TenantMembership],
    tenant_or_schema: &str,
) -> Option<TerminalState> {
    status_for_tenant(memberships, tenant_or_schema).and_then(|s| s.terminal_state())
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
/// change — so the caller skips destructive lost-handling (which would otherwise
/// `drop_collection_subtree` every dropped collection) until corroborated.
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

/// Access-aware diff: keyed on ACCESSIBILITY, not raw membership.
/// `accessible` is the RLS-visible subset of `known ∪ current` (from
/// [`fetch_accessible_collections`]). Versus [`diff_membership`]:
///
/// - **gained** = newly a member (`current − known`) AND actually accessible — so a
///   membership to a collection that's shadowed/invisible isn't replayed.
/// - **lost** = any known collection no longer accessible (`known − accessible`) —
///   covering BOTH a removed membership AND a collection still in `my_collection_ids`
///   that a newly-restricted ancestor has transitively hidden (the gap).
///
/// `new_known` therefore converges to `accessible ∩ (known ∪ current)` = `accessible`,
/// so a shadowed collection neither replays nor lingers (no flip-flop). Sorted for
/// determinism.
pub fn diff_membership_with_access(
    known: &[String],
    current: &[String],
    accessible: &[String],
) -> MembershipDelta {
    let known: BTreeSet<&String> = known.iter().collect();
    let current: BTreeSet<&String> = current.iter().collect();
    let accessible: BTreeSet<&String> = accessible.iter().collect();
    MembershipDelta {
        gained: current
            .difference(&known)
            .filter(|c| accessible.contains(*c))
            .map(|s| (*s).clone())
            .collect(),
        lost: known
            .difference(&accessible)
            .map(|s| (*s).clone())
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
        let d = diff_membership_with_access(&known, &current, &accessible);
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
        let d = diff_membership_with_access(&v(&["a"]), &v(&["a", "b", "c"]), &v(&["a", "b"]));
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
        let d = diff_membership_with_access(&v(&["a"]), &v(&["a", "b"]), &v(&["a"]));
        assert!(
            d.gained.is_empty(),
            "a shadowed member must not be re-gained"
        );
        assert!(d.lost.is_empty());
    }

    #[test]
    fn access_diff_keeps_open_non_member() {
        // Membership to an OPEN collection removed, but it stays RLS-accessible
        // (open-by-default) ⇒ keep it (accessibility, not membership, is the gate).
        let d = diff_membership_with_access(&v(&["a", "o"]), &v(&["a"]), &v(&["a", "o"]));
        assert!(
            d.lost.is_empty(),
            "an open collection still accessible is not dropped"
        );
        assert!(d.gained.is_empty());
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
        // removed → Evicted, suspended → SubscriptionExpired; everything else keeps
        // the session running (never evict on active/unknown).
        assert_eq!(
            MembershipStatus::Removed.terminal_state(),
            Some(TerminalState::Evicted)
        );
        assert_eq!(
            MembershipStatus::Suspended.terminal_state(),
            Some(TerminalState::SubscriptionExpired)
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
            "a tenant not in the membership list yields None (caller treats as removed, not outage)"
        );
    }

    #[test]
    fn terminal_state_for_maps_bound_tenant_and_absent_is_non_terminal() {
        let rows = parse_tenant_memberships(
            r#"[
                {"tenant_id":"t-active","tenant_schema":"tenant_active","status":"active"},
                {"tenant_id":"t-gone","tenant_schema":"tenant_gone","status":"removed"},
                {"tenant_id":"t-lapsed","tenant_schema":"tenant_lapsed","status":"suspended"}
            ]"#,
        )
        .unwrap();
        assert_eq!(terminal_state_for(&rows, "tenant_active"), None);
        assert_eq!(
            terminal_state_for(&rows, "tenant_gone"),
            Some(TerminalState::Evicted)
        );
        assert_eq!(
            terminal_state_for(&rows, "t-lapsed"),
            Some(TerminalState::SubscriptionExpired),
            "matched by tenant id too"
        );
        assert_eq!(
            terminal_state_for(&rows, "tenant_never_heard_of"),
            None,
            "absence must be non-terminal — a shape mismatch must never false-evict"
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
}
