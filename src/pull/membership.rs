//! Membership reconciliation primitives (T9, epic NodeSpaceAI/nodespace-sync#88).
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
//! `collection_members` view is private; see nodespace-cloud#19). This module is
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
/// `GET /rest/v1/nodes?id=in.(...)&node_type=eq.collection&is_deleted=eq.false`
/// (cloud#47).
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
        let in_list = chunk.join(",");
        let url = format!(
            "{base}/rest/v1/nodes?select=id&node_type=eq.collection&is_deleted=eq.false&id=in.({in_list})"
        );
        let resp = http
            .get(&url)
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

/// Auto-redeem the caller's pending **email-bound** invites, via
/// `POST /rest/v1/rpc/redeem_my_invites` (M4, NodeSpaceAI/nodespace-sync#146).
///
/// The SECURITY DEFINER function matches `auth.email()` against pending invites,
/// creates the `member_of` edge for each, marks them accepted, and returns the
/// gained collection ids. Called once per reconnect right after identity bind;
/// the subsequent membership reconcile then replays the gained collections.
/// Returns the redeemed collection ids (often empty — the steady state).
pub async fn redeem_my_invites(
    http: &reqwest::Client,
    base_url: &str,
    anon_key: &str,
    schema: &str,
    jwt: &str,
) -> Result<Vec<String>> {
    let url = format!(
        "{}/rest/v1/rpc/redeem_my_invites",
        base_url.trim_end_matches('/')
    );
    let resp = http
        .post(&url)
        .header("apikey", anon_key)
        .header("Authorization", format!("Bearer {jwt}"))
        .header("Accept-Profile", schema)
        .header("Content-Profile", schema)
        .header("Content-Type", "application/json")
        .body("{}")
        .send()
        .await
        .context("rpc redeem_my_invites")?;
    let status = resp.status().as_u16();
    let body = resp.text().await.unwrap_or_default();
    if !(200..300).contains(&status) {
        bail!("redeem_my_invites failed: HTTP {status}: {body}");
    }
    serde_json::from_str(&body).context("decode redeem_my_invites response")
}

/// Generic PostgREST call for a membership-operation RPC (M5, #147): `POST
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
/// Two cases (#204):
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

/// Access-aware diff (cloud#47): keyed on ACCESSIBILITY, not raw membership.
/// `accessible` is the RLS-visible subset of `known ∪ current` (from
/// [`fetch_accessible_collections`]). Versus [`diff_membership`]:
///
/// - **gained** = newly a member (`current − known`) AND actually accessible — so a
///   membership to a collection that's shadowed/invisible isn't replayed.
/// - **lost** = any known collection no longer accessible (`known − accessible`) —
///   covering BOTH a removed membership AND a collection still in `my_collection_ids`
///   that a newly-restricted ancestor has transitively hidden (the #47 gap).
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
        // #47: `b` is still a member (in current) but no longer accessible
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
        // #204: a flaky-but-200 RPC returning ONE stale collection out of many must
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
}
