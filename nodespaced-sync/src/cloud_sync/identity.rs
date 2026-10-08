//! Identity bind (ADR-037): bind the local PersonNode to the signed-in
//! Supabase identity, adopting a cross-device cloud-bound person when the
//! account is already claimed. JWT-claim decoding lives here too — it exists
//! only to serve identity display/binding, never authorization.

use std::sync::Arc;

use nodespace_core::{NodeService, NodeServiceError, NodeUpdate};
use nodespace_sync::state::SyncStateManager;
use tokio::sync::Mutex;
use tracing::{info, warn};

use super::apply::apply_node_upsert;
use super::SyncConfig;

/// Decode the `sub` (subject = Supabase user uid) claim from a JWT without
/// verifying the signature — the token already passed GoTrue and drives RLS;
/// we only need the uid it asserts. Returns `None` if the token is malformed.
/// Decode a string claim from a JWT payload. Unverified — GoTrue already signed
/// the token; the daemon only reads non-authoritative fields (`sub`, `email`) for
/// identity display / binding, never for an authorization decision (RLS does that
/// server-side against the verified token).
fn jwt_claim(jwt: &str, key: &str) -> Option<String> {
    use base64::Engine as _;
    let payload_b64 = jwt.split('.').nth(1)?;
    // Trust boundary: the payload is decoded WITHOUT verifying the JWT signature.
    // This is safe ONLY because the token is the daemon's own GoTrue-minted access
    // token — Supabase re-verifies its signature server-side on every request, so a
    // forged/tampered claim cannot grant cloud access; the worst it could do is
    // mislabel the LOCAL person↔uid map (identity display / bind), never widen
    // authorization. If a CLIENT-supplied JWT ever flows through this path, verify it
    // against the GoTrue JWKS before trusting any claim here.
    // JWT payloads are base64url; GoTrue emits them unpadded, but tolerate both.
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload_b64)
        .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(payload_b64))
        .ok()?;
    let claims: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    claims.get(key).and_then(|v| v.as_str()).map(str::to_string)
}

/// The Supabase user id (`sub`) — the stable identity key for `auth_identities`.
pub fn jwt_subject(jwt: &str) -> Option<String> {
    jwt_claim(jwt, "sub")
}

/// The signed-in user's email (`email` claim), for the "signed in as <email>"
/// affordance (S6). `None` if absent or empty.
pub fn jwt_email(jwt: &str) -> Option<String> {
    jwt_claim(jwt, "email").filter(|s| !s.is_empty())
}

/// The signed-in user's display name for a profile-provisioned PersonNode.
/// GoTrue puts the OAuth-provider name under `user_metadata` (Google emits both
/// `full_name` and `name`); a top-level `name` is tolerated as a fallback. `None`
/// when no non-empty name claim is present (the person is then created email-only,
/// and `compute_display_name` falls back to the email).
fn jwt_name(jwt: &str) -> Option<String> {
    for key in ["full_name", "name"] {
        if let Some(v) = jwt_user_metadata_str(jwt, key).filter(|s| !s.is_empty()) {
            return Some(v);
        }
    }
    jwt_claim(jwt, "name").filter(|s| !s.is_empty())
}

/// Read a string field from the JWT's nested `user_metadata` object (where GoTrue
/// stashes OAuth-provider profile fields). Unverified, like [`jwt_claim`] — used
/// only for identity display, never authorization.
fn jwt_user_metadata_str(jwt: &str, key: &str) -> Option<String> {
    use base64::Engine as _;
    let payload_b64 = jwt.split('.').nth(1)?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload_b64)
        .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(payload_b64))
        .ok()?;
    let claims: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    claims
        .get("user_metadata")?
        .get(key)?
        .as_str()
        .map(str::to_string)
}

/// Create a fresh PersonNode from the OAuth/JWT profile for a brand-new user who has
/// **zero** local persons to bind — e.g. a device that never ran the core
/// install seed. Name/email come from the token claims; the node is seeded
/// `auth_status: "local"` so the very next line of the bind flow treats it exactly
/// like an install seed (push → `auth_identities` INSERT → flip to `"bound"`).
/// Returns the persisted node, or `None` if creation failed (caller retries next
/// reconnect). Only ever called when `local_person_to_bind` returned `None` (no local
/// person at all), so this never produces a duplicate for an existing user.
pub async fn create_person_from_profile(
    ns: &Arc<NodeService>,
    jwt: &str,
) -> Option<nodespace_core::Node> {
    let mut person_props = serde_json::Map::new();
    person_props.insert("auth_status".into(), serde_json::json!("local"));
    apply_profile_fields(&mut person_props, jwt);
    let node = nodespace_core::Node::new(
        "person".to_string(),
        String::new(),
        serde_json::json!({ "person": person_props }),
    );
    let id = match ns.create_node(node).await {
        Ok(id) => id,
        Err(e) => {
            warn!(error = %e, "identity bind: creating PersonNode from profile failed — will retry");
            return None;
        }
    };
    ns.get_node(&id).await.ok().flatten()
}

/// Stamp the OAuth/JWT profile (name + email) and `auth_status: "local"` onto an
/// EXISTING local person — the sole unbound person we adopt for a fresh OAuth
/// user, most commonly the empty-`{}` PersonNode core plants on install (which carries
/// no `auth_status`). Marking it `"local"` puts it in the exact shape the bind step
/// expects, so the very next line pushes it and flips it to `"bound"`. Adopting the
/// existing seed instead of minting a new node is what keeps "exactly one identity"
/// true. Returns the re-read node (fresh version), or the input unchanged if the
/// update failed (caller retries next reconnect).
///
/// Concurrency: two bind attempts can race this write (a boot-resume loop and an
/// OAuth-kicked loop both read the person at the same version). The stamp is an
/// idempotent field-merge, so the loser's version conflict is resolved by
/// re-reading the fresh version and re-applying the merge exactly once —
/// bounded, never a loop.
pub async fn stamp_profile_onto_person(
    ns: &Arc<NodeService>,
    person: &nodespace_core::Node,
    jwt: &str,
) -> nodespace_core::Node {
    let Some(update) = stamped_profile_update(person, jwt) else {
        warn!(person = %person.id, "identity bind: person properties not an object — cannot stamp profile, adopting as-is");
        return person.clone();
    };
    match ns.update_node(&person.id, person.version, update).await {
        Ok(_) => {}
        Err(NodeServiceError::VersionConflict { .. }) => {
            let Some(fresh) = ns.get_node(&person.id).await.ok().flatten() else {
                warn!(person = %person.id, "identity bind: person unreadable after a concurrent stamp — adopting as-is, will retry");
                return person.clone();
            };
            // On the retry the node was just re-read, so it already carries an
            // `auth_status` a concurrent bind attempt wrote. Merge ONLY the profile
            // fields here — re-asserting `auth_status: "local"` would either be a
            // pure no-op (a concurrent identical stamp already set "local") or, worse,
            // regress a concurrently-set "bound" back to "local". The initial stamp
            // above still sets "local" to put an unstamped seed into bind shape.
            let Some(update) = profile_fields_update(&fresh, jwt) else {
                warn!(person = %person.id, "identity bind: person properties not an object — cannot stamp profile, adopting as-is");
                return fresh;
            };
            if let Err(e) = ns.update_node(&fresh.id, fresh.version, update).await {
                warn!(person = %person.id, error = %e, "identity bind: stamping profile retry after version conflict failed — adopting as-is, will retry");
                return fresh;
            }
        }
        Err(e) => {
            warn!(person = %person.id, error = %e, "identity bind: stamping profile onto local person failed — adopting as-is, will retry");
            return person.clone();
        }
    }
    ns.get_node(&person.id)
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| person.clone())
}

/// The stamp write, built from a node's CURRENT properties: merge
/// `auth_status: "local"` + the JWT profile name/email into its `person`
/// namespace, leaving every other field as-is. `None` when the properties are
/// not a JSON object (nothing sane to merge onto).
fn stamped_profile_update(person: &nodespace_core::Node, jwt: &str) -> Option<NodeUpdate> {
    let mut props = person.properties.clone();
    let person_ns = props
        .as_object_mut()
        .map(|o| o.entry("person").or_insert_with(|| serde_json::json!({})))
        .and_then(|v| v.as_object_mut())?;
    person_ns.insert("auth_status".into(), serde_json::json!("local"));
    apply_profile_fields(person_ns, jwt);
    Some(NodeUpdate {
        properties: Some(props),
        ..Default::default()
    })
}

/// The version-conflict retry's stamp: merge ONLY the JWT profile fields
/// (name/email) into a node's CURRENT `person` namespace, leaving `auth_status`
/// exactly as the concurrent writer left it. Unlike [`stamped_profile_update`],
/// this does NOT re-assert `auth_status: "local"` — on the retry the node was just
/// re-read, so a concurrent bind attempt already set it: re-asserting "local"
/// would be a pure no-op against another identical stamp, or would regress a
/// concurrently-set "bound" back to "local". `None` when the properties are not a
/// JSON object (nothing sane to merge onto).
fn profile_fields_update(person: &nodespace_core::Node, jwt: &str) -> Option<NodeUpdate> {
    let mut props = person.properties.clone();
    let person_ns = props
        .as_object_mut()
        .map(|o| o.entry("person").or_insert_with(|| serde_json::json!({})))
        .and_then(|v| v.as_object_mut())?;
    apply_profile_fields(person_ns, jwt);
    Some(NodeUpdate {
        properties: Some(props),
        ..Default::default()
    })
}

/// Insert `name`/`email` from the JWT profile claims into a person property map,
/// omitting either field when the claim is absent.
fn apply_profile_fields(person_props: &mut serde_json::Map<String, serde_json::Value>, jwt: &str) {
    if let Some(name) = jwt_name(jwt) {
        person_props.insert("name".into(), serde_json::json!(name));
    }
    if let Some(email) = jwt_email(jwt) {
        person_props.insert("email".into(), serde_json::json!(email));
    }
}

/// The sole local PersonNode still awaiting bind — the one to adopt as this identity.
/// A person is "awaiting bind" unless it already carries `auth_status: "bound"`; that
/// deliberately includes both the empty-`{}` PersonNode core plants on install (no
/// `auth_status` at all — core keeps `auth_status` off the seed by contract) and a
/// prior `auth_status: "local"` seed. `None` only when there is NO local person at all
/// (every person is already bound, or the DB has none) — the genuinely-new-user case
/// that falls through to `create_person_from_profile`.
pub async fn local_person_to_bind(ns: &Arc<NodeService>) -> Option<nodespace_core::Node> {
    let people = ns.query_nodes_by_type("person", false).await.ok()?;
    people.into_iter().find(|n| {
        n.properties
            .get("person")
            .and_then(|p| p.get("auth_status"))
            .and_then(|v| v.as_str())
            != Some("bound")
    })
}

/// Identity bind (ADR-037 / ADR-066). On the first authenticated sync, bind the local
/// PersonNode to this Supabase identity via the `bind_identity` RPC — the server-side
/// controlled path that keys the row to `auth.uid()`, requires a person-node target, and
/// returns a distinguishable outcome (bound / already_bound / uid_conflict /
/// person_conflict / refused). On success flip the node to `auth_status: "bound"` and
/// record the bound id in local sync state. The **local record** is the guard, so once
/// bound we never re-attempt. Best-effort: any failure leaves the node `"local"` so the
/// next reconnect retries.
pub async fn ensure_identity_bound(
    config: &SyncConfig,
    jwt: &str,
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
) {
    let Some(uid) = jwt_subject(jwt) else {
        warn!("identity bind: JWT has no decodable `sub` claim — skipping");
        return;
    };

    // Re-evaluate identity when the signed-in uid changed. A device that
    // resumed a *prior* user's persisted session carries that user's cached
    // `bound_person_id`; without this, the `is_some()` guard below would
    // short-circuit and a brand-new OAuth user would never get a PersonNode →
    // a membership RPC fails "no bound identity". If the cached binding was for a
    // different uid, drop it so this user is (re-)bound / created below. An unknown
    // prior uid (older state that predates `bound_uid`) is treated as stale too, so
    // the current uid is authoritatively (re-)established.
    {
        let mut st = sync_state.lock().await;
        if st.bound_person_id().is_some() {
            let same_user = st.bound_uid() == Some(uid.as_str());
            if same_user {
                return; // already bound for THIS user on this device
            }
            info!(
                new_uid = %uid,
                "identity bind: signed-in uid differs from the cached binding — \
                 re-evaluating identity for the new user"
            );
            st.clear_bound_person_id();
            if let Err(e) = st.save() {
                warn!(error = %e, "identity bind: clearing stale binding failed — will retry");
                return;
            }
        }
    }

    let Ok(http) = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
    else {
        warn!("identity bind: HTTP client build failed — skipping this attempt");
        return;
    };
    let base = config.base_url.trim_end_matches('/');

    // Resolve the single PersonNode to bind to this uid — adopt an existing local
    // person whenever one exists, create only when there is none:
    //   * ADOPT the sole unbound local person and stamp the OAuth profile onto it.
    //     This is the common path for EVERY existing user: the empty-`{}` PersonNode
    //     core plants on install (no `auth_status` — core keeps it off the seed by
    //     contract), or a prior `auth_status: "local"` seed. Stamping name/email +
    //     `auth_status: "local"` puts it in bind shape; the next lines push it and
    //     flip it to `"bound"`.
    //   * CREATE from the OAuth/JWT profile ONLY when there is genuinely no local
    //     person at all (e.g. a device that never ran the core install seed), so
    //     the membership RPCs still have a bound identity.
    // Adopting rather than creating when a seed exists is what guarantees exactly ONE
    // person per user after bind — never a duplicate "who-am-I" split (1a).
    let person = match local_person_to_bind(ns).await {
        Some(seed) => stamp_profile_onto_person(ns, &seed, jwt).await,
        None => match create_person_from_profile(ns, jwt).await {
            Some(created) => {
                info!(person_node_id = %created.id, "identity bind: created PersonNode from OAuth profile for a new user");
                created
            }
            None => {
                warn!("identity bind: no local person and could not create one from profile — will retry");
                return;
            }
        },
    };

    // The `auth_identities.person_node_id` FK requires the PersonNode row to exist
    // in cloud.nodes first. The seed runs at NodeService construction — before the
    // live push consumer subscribes — so its create event is missed and the node is
    // never pushed; the bind would then 23503 on the FK. Push it here, idempotently,
    // before binding. A standalone person node (no restricted ancestor) passes
    // nodes_insert under open-default.
    let node_row = serde_json::json!({
        "id": person.id,
        "node_type": person.node_type,
        "content": person.content,
        "properties": person.properties,
        "version": person.version,
    });
    match http
        .post(format!("{base}/rest/v1/nodes"))
        .header("apikey", &config.anon_key)
        .header("Authorization", format!("Bearer {jwt}"))
        .header("Content-Profile", &config.schema)
        .header("Content-Type", "application/json")
        .header("Prefer", "return=minimal")
        .json(&node_row)
        .send()
        .await
    {
        Ok(r) if (200..300).contains(&r.status().as_u16()) => {}
        Ok(r) => {
            let s = r.status().as_u16();
            let b = r.text().await.unwrap_or_default();
            if !b.contains("23505") {
                // 23505 = already in cloud (fine). Anything else (RLS, etc.) → retry.
                warn!(
                    status = s,
                    body = b,
                    "identity bind: PersonNode push (pre-bind) rejected — will retry"
                );
                return;
            }
        }
        Err(e) => {
            warn!(error = %e, "identity bind: PersonNode push failed — will retry");
            return;
        }
    }

    // Bind through the controlled `bind_identity` RPC rather than a raw auth_identities
    // INSERT. The RPC returns a DISTINGUISHABLE outcome, so we branch authoritatively
    // instead of sniffing a 23505 body string (which could not tell "this person already
    // bound to US" apart from "claimed by SOMEONE ELSE"). It replicates the table guards
    // server-side (target must be a person node; row keyed to auth.uid()) and surfaces the
    // UNIQUE conflicts as outcomes.
    let url = format!("{base}/rest/v1/rpc/bind_identity");
    let resp = http
        .post(&url)
        .header("apikey", &config.anon_key)
        .header("Authorization", format!("Bearer {jwt}"))
        .header("Content-Profile", &config.schema)
        .header("Content-Type", "application/json")
        .json(&serde_json::json!({ "p_person": person.id }))
        .send()
        .await;
    let (status, body) = match resp {
        Ok(r) => (r.status().as_u16(), r.text().await.unwrap_or_default()),
        Err(e) => {
            warn!(error = %e, "identity bind: bind_identity RPC call failed — will retry");
            return;
        }
    };
    if !(200..300).contains(&status) {
        warn!(
            status,
            body, "identity bind: bind_identity RPC rejected — will retry"
        );
        return;
    }
    // PostgREST returns the function's JSONB result as the body: { outcome, ... }.
    let outcome = serde_json::from_str::<serde_json::Value>(&body)
        .ok()
        .and_then(|v| v.get("outcome").and_then(|o| o.as_str()).map(str::to_owned))
        .unwrap_or_default();
    match outcome.as_str() {
        // New bind, or the same uid already bound to this same person — both success.
        "bound" | "already_bound" => {
            mark_person_bound(ns, &person, sync_state, &uid).await;
            info!(person_node_id = %person.id, outcome = %outcome, "identity bound to Supabase uid");
        }
        // This Supabase account is already bound to a DIFFERENT person_node_id — a
        // cross-device seed conflict (each install seeds its own random local PersonNode,
        // and tenants pre-seed `person-<name>`). Reconcile (1a): adopt the cloud-bound
        // person as THIS device's identity and retire the local random seed, so exactly
        // one person claims the uid and "who-am-I" is correct. Best-effort: any failure
        // leaves the seed `"local"` so the next reconnect retries.
        "uid_conflict" => {
            let Some(bound_id) = fetch_bound_person_id(&http, config, jwt).await else {
                warn!(
                    "identity bind: account bound to another PersonNode, but its id was \
                     not readable — will retry"
                );
                return;
            };
            if bound_id == person.id {
                mark_person_bound(ns, &person, sync_state, &uid).await;
                info!(person_node_id = %person.id, "identity bind: already bound to this person (idempotent)");
                return;
            }
            let Some(cloud_person) = fetch_cloud_node(&http, config, jwt, &bound_id).await else {
                warn!(bound_id = %bound_id, "identity bind: cloud-bound PersonNode not yet readable — will retry");
                return;
            };
            match adopt_cloud_person(ns, sync_state, &cloud_person, &person, &uid).await {
                Ok(()) => info!(
                    adopted = %bound_id,
                    retired_seed = %person.id,
                    "identity bind: adopted the cloud-bound PersonNode as this device's identity"
                ),
                Err(e) => {
                    warn!(error = %e, "identity bind: adopting cloud person failed — will retry")
                }
            }
        }
        // Our local PersonNode is already claimed by a DIFFERENT Supabase account. Do NOT
        // mark bound — that would assert a false identity. Rare (person nodes are per-
        // install); surface and leave the seed `"local"` so a human/admin can reconcile.
        "person_conflict" => {
            warn!(
                person_node_id = %person.id,
                "identity bind: this PersonNode is already claimed by another account \
                 (person_conflict) — not binding"
            );
        }
        // Target isn't a person node — should not happen (we bind our own PersonNode).
        "refused" => {
            warn!(person_node_id = %person.id, body, "identity bind: bind_identity refused — will retry");
        }
        other => {
            warn!(outcome = %other, body, "identity bind: unexpected bind_identity outcome — will retry");
        }
    }
}

/// Mark the seeded PersonNode bound: flip `auth_status` → `"bound"` (a non-sensitive
/// marker) and record the bound id in **local** sync state. The private
/// `supabase_uid` is deliberately NOT written to the node's replicated properties —
/// a person node in an open collection is readable by any tenant user, so
/// the authoritative mapping stays server-side in `auth_identities`.
///
/// Concurrency: a concurrent bind attempt may have bumped the person between
/// this caller's read and its write. The bound marker is an idempotent
/// field-merge, so a version conflict is resolved by re-reading the fresh
/// version and re-applying the merge exactly once — merging onto the FRESH
/// properties, so whatever the concurrent writer stamped survives.
async fn mark_person_bound(
    ns: &Arc<NodeService>,
    person: &nodespace_core::Node,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    uid: &str,
) {
    match ns
        .update_node(&person.id, person.version, bound_marker_update(person))
        .await
    {
        Ok(_) => {}
        Err(NodeServiceError::VersionConflict { .. }) => {
            let Some(fresh) = ns.get_node(&person.id).await.ok().flatten() else {
                warn!(person = %person.id, "identity bind: person unreadable after a concurrent write — will retry");
                return;
            };
            if let Err(e) = ns
                .update_node(&fresh.id, fresh.version, bound_marker_update(&fresh))
                .await
            {
                warn!(error = %e, "identity bind: marking person bound failed after a version-conflict retry — will retry");
                return;
            }
        }
        Err(e) => {
            warn!(error = %e, "identity bind: marking person bound failed — will retry");
            return;
        }
    }
    let mut st = sync_state.lock().await;
    st.set_bound_person_id(&person.id, uid);
    if let Err(e) = st.save() {
        warn!(error = %e, "identity bind: persisting bound_person_id failed");
    }
}

/// The bound-marker write, built from a node's CURRENT properties: flip
/// `auth_status` → `"bound"` inside its `person` namespace, leaving every other
/// field as-is. Non-object properties are written back unchanged (the
/// pre-existing tolerance).
fn bound_marker_update(person: &nodespace_core::Node) -> NodeUpdate {
    let mut props = person.properties.clone();
    if let Some(person_ns) = props
        .as_object_mut()
        .map(|o| o.entry("person").or_insert_with(|| serde_json::json!({})))
        .and_then(|v| v.as_object_mut())
    {
        person_ns.insert("auth_status".into(), serde_json::json!("bound"));
    }
    NodeUpdate {
        properties: Some(props),
        ..Default::default()
    }
}

/// Read the PersonNode id this Supabase account is already bound to —
/// `auth_identities[uid].person_node_id`. RLS (`auth_identities_self`) returns
/// only the caller's own row, so a bare select yields the one bound id. `None`
/// on any transport/decode failure or an empty result, so the caller retries on
/// the next reconnect rather than acting on a half-read.
async fn fetch_bound_person_id(
    http: &reqwest::Client,
    config: &SyncConfig,
    jwt: &str,
) -> Option<String> {
    let base = config.base_url.trim_end_matches('/');
    let url = format!("{base}/rest/v1/auth_identities?select=person_node_id&limit=1");
    let resp = http
        .get(&url)
        .header("apikey", &config.anon_key)
        .header("Authorization", format!("Bearer {jwt}"))
        .header("Accept-Profile", &config.schema)
        .send()
        .await
        .ok()?;
    if !resp.status().is_success() {
        let s = resp.status().as_u16();
        let b = resp.text().await.unwrap_or_default();
        warn!(
            status = s,
            body = b,
            "identity bind: reading auth_identities failed"
        );
        return None;
    }
    let body = resp.text().await.ok()?;
    #[derive(serde::Deserialize)]
    struct Row {
        person_node_id: String,
    }
    let rows: Vec<Row> = serde_json::from_str(&body).ok()?;
    rows.into_iter().next().map(|r| r.person_node_id)
}

/// Fetch a single cloud `nodes` row by id, shaped for the local apply path. Used
/// to pull the cloud-bound PersonNode during identity adoption; `can_see_person`'s
/// self-branch grants the read once `auth_identities[uid]` points at it. `None` if
/// the row is absent / not visible / the fetch failed (→ caller retries).
async fn fetch_cloud_node(
    http: &reqwest::Client,
    config: &SyncConfig,
    jwt: &str,
    id: &str,
) -> Option<nodespace_core::Node> {
    let base = config.base_url.trim_end_matches('/');
    let url = format!("{base}/rest/v1/nodes?id=eq.{id}&limit=1");
    let resp = http
        .get(&url)
        .header("apikey", &config.anon_key)
        .header("Authorization", format!("Bearer {jwt}"))
        .header("Accept-Profile", &config.schema)
        .send()
        .await
        .ok()?;
    if !resp.status().is_success() {
        let s = resp.status().as_u16();
        let b = resp.text().await.unwrap_or_default();
        warn!(
            status = s,
            body = b,
            "identity bind: fetching cloud person failed"
        );
        return None;
    }
    let body = resp.text().await.ok()?;
    let rows: Vec<nodespace_sync::pull::supabase::SupabaseNode> =
        serde_json::from_str(&body).ok()?;
    rows.into_iter().next().map(|n| n.to_core_node())
}

/// Adopt the cloud-bound PersonNode as this device's local identity (1a).
/// Cross-device, each install seeds its OWN random PersonNode, so a user whose
/// Supabase account is already bound to a cloud person would otherwise leave two
/// persons claiming one uid. Resolve it by making the cloud-bound person THE local
/// identity and retiring the random local seed:
///   1. upsert the cloud person into the local DB (it may already be present via
///      open-collection sync — apply handles create-or-update);
///   2. flip it to `auth_status: "bound"` and record it as `bound_person_id`;
///   3. delete the local random seed (warn, don't fail, if it carried content — a
///      fresh install's seed is empty).
///
/// Idempotent: a second reconnect no-ops at the `bound_person_id` guard.
pub async fn adopt_cloud_person(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    cloud_person: &nodespace_core::Node,
    local_seed: &nodespace_core::Node,
    uid: &str,
) -> Result<(), NodeServiceError> {
    // 1. Land the adopted person locally (create, or update if already pulled).
    apply_node_upsert(ns, &cloud_person.id, cloud_person, cloud_person.version).await?;
    // 2. Mark it bound + persist it as this device's identity. Re-read to use the
    //    just-written version (apply_node_upsert may have created/updated it).
    let adopted = ns
        .get_node(&cloud_person.id)
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| cloud_person.clone());
    mark_person_bound(ns, &adopted, sync_state, uid).await;
    // 3. Retire the local random seed — exactly one identity must remain.
    if !local_seed.content.is_empty() {
        warn!(
            seed = %local_seed.id,
            "identity adopt: discarding non-empty local seed person while adopting cloud identity"
        );
    }
    if let Err(e) = ns.delete_node(&local_seed.id, local_seed.version).await {
        warn!(seed = %local_seed.id, error = %e, "identity adopt: deleting local seed person failed (left as orphan)");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodespace_core::{Node, SqliteStore};

    /// 1a: when the Supabase account is already bound to a cloud PersonNode,
    /// adoption makes THAT person the local identity and retires the random seed —
    /// exactly one person remains, marked bound, recorded in sync-state.
    #[tokio::test]
    #[ignore = "ADR-083 section 2: auth_status moves to the sync-person subtype, which the Sync data-model rebuild adds; core stores no such field on a person"]
    async fn adopt_cloud_person_replaces_local_seed() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap()
                .with_client("sync-service"),
        );
        let state_dir = tempfile::tempdir().unwrap();
        let sync_state = Arc::new(Mutex::new(
            SyncStateManager::load(state_dir.path().join("state.json")).unwrap(),
        ));

        // Clear the empty-`{}` person core auto-seeds at NodeService construction, so
        // this test models the cross-device case precisely: a single local random seed
        // this device planted, plus the cloud-bound person the account actually maps
        // to. (The empty auto-seed adoption path is covered separately.)
        for p in ns.query_nodes_by_type("person", false).await.unwrap() {
            ns.delete_node(&p.id, p.version).await.unwrap();
        }
        // Local random seed (auth_status: "local") — what the app stamps once bind
        // starts — plus the cloud-bound person the account actually maps to.
        let seed = Node::new_with_id(
            "local-random-uuid".into(),
            "person".into(),
            String::new(),
            serde_json::json!({ "person": { "auth_status": "local" } }),
        );
        ns.create_node(seed).await.unwrap();
        let cloud = Node::new_with_id(
            "person-michael".into(),
            "person".into(),
            String::new(),
            serde_json::json!({ "person": { "auth_status": "bound", "first_name": "Michael" } }),
        );
        let seed_local = ns.get_node("local-random-uuid").await.unwrap().unwrap();

        adopt_cloud_person(&ns, &sync_state, &cloud, &seed_local, "uid-michael")
            .await
            .unwrap();

        // Adopted person present; random seed gone; sync-state points at the adopted id.
        let adopted = ns.get_node("person-michael").await.unwrap();
        assert!(adopted.is_some(), "adopted cloud person should be local");
        assert!(
            ns.get_node("local-random-uuid").await.unwrap().is_none(),
            "the random local seed should be retired"
        );
        assert_eq!(
            sync_state.lock().await.bound_person_id(),
            Some("person-michael")
        );
        assert_eq!(
            sync_state.lock().await.bound_uid(),
            Some("uid-michael"),
            "adoption records the uid the person was bound for (the identity re-evaluation key)"
        );
        // Adopted node carries auth_status: "bound", and no "local" person lingers.
        assert_eq!(
            adopted
                .unwrap()
                .properties
                .get("person")
                .and_then(|p| p.get("auth_status"))
                .and_then(|v| v.as_str()),
            Some("bound")
        );
        assert!(
            local_person_to_bind(&ns).await.is_none(),
            "no unbound person should remain after adoption — the adopted person is \
             `bound` and the random seed was retired"
        );
    }

    /// The display name for a profile-provisioned PersonNode is read from the
    /// GoTrue `user_metadata` object (where OAuth-provider profile fields land),
    /// preferring `full_name`, and is `None` when no name claim is present.
    #[test]
    fn jwt_name_reads_user_metadata() {
        use base64::Engine as _;
        let enc = |raw: &[u8]| {
            let p = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(raw);
            format!("hdr.{p}.sig")
        };
        // Google shape: name under user_metadata.full_name.
        let jwt = enc(br#"{"sub":"u1","email":"a@b.com","user_metadata":{"full_name":"Ada Lovelace","name":"ada"}}"#);
        assert_eq!(jwt_name(&jwt).as_deref(), Some("Ada Lovelace"));
        // Falls back to user_metadata.name, then top-level name.
        let jwt2 = enc(br#"{"sub":"u1","user_metadata":{"name":"only-name"}}"#);
        assert_eq!(jwt_name(&jwt2).as_deref(), Some("only-name"));
        let jwt3 = enc(br#"{"sub":"u1","name":"top-level"}"#);
        assert_eq!(jwt_name(&jwt3).as_deref(), Some("top-level"));
        // No name claim anywhere → None (person created email-only).
        let jwt4 = enc(br#"{"sub":"u1","email":"a@b.com"}"#);
        assert_eq!(jwt_name(&jwt4), None);
    }

    #[test]
    fn jwt_subject_decodes_sub_claim() {
        use base64::Engine as _;
        // header.payload.signature; payload = base64url({"sub":"...","role":"authenticated"}).
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(br#"{"sub":"11111111-2222-3333-4444-555555555555","role":"authenticated"}"#);
        let jwt = format!("hdr.{payload}.sig");
        assert_eq!(
            jwt_subject(&jwt).as_deref(),
            Some("11111111-2222-3333-4444-555555555555")
        );
    }

    #[test]
    fn jwt_subject_rejects_malformed() {
        assert_eq!(jwt_subject("not-a-jwt"), None); // no second segment
        assert_eq!(jwt_subject("a.@@@.c"), None); // payload not base64
        assert_eq!(jwt_subject("hdr.e30.sig"), None); // payload {} has no `sub`
    }

    #[test]
    fn jwt_email_decodes_email_claim() {
        use base64::Engine as _;
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(br#"{"sub":"u1","email":"mayank@nodespace.dev","role":"authenticated"}"#);
        assert_eq!(
            jwt_email(&format!("hdr.{payload}.sig")).as_deref(),
            Some("mayank@nodespace.dev")
        );
        // No `email` claim → None (UI shows nothing rather than an empty affordance).
        let no_email = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(br#"{"sub":"u1"}"#);
        assert_eq!(jwt_email(&format!("hdr.{no_email}.sig")), None);
        assert_eq!(jwt_email("not-a-jwt"), None);
    }

    /// (regression for the duplicate-PersonNode bug): a normal user's only local
    /// person is the empty-`{}` PersonNode core plants on install — it carries NO
    /// `auth_status` (core keeps `auth_status` off the seed by contract). The bind
    /// resolver must ADOPT that seed (stamp the OAuth profile onto it), NOT create a
    /// second person. This leaves EXACTLY ONE person after resolve — the same node id,
    /// now name/email-stamped and `auth_status: "local"` (which the next bind step
    /// flips to `"bound"`). Guards against re-introducing the two-person "who-am-I"
    /// split (1a) for the common existing-user case.
    #[tokio::test]
    #[ignore = "ADR-083 section 2: auth_status moves to the sync-person subtype, which the Sync data-model rebuild adds; core stores no such field on a person"]
    async fn empty_core_seed_is_adopted_not_duplicated() {
        use base64::Engine as _;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        // Fresh NodeService seeds exactly one empty-`{}` local person — the real core
        // install seed (properties `{}`, no `person` namespace, no `auth_status`). Left
        // in place, exactly as production has it.
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap()
                .with_client("sync-service"),
        );
        let seed_ids: Vec<String> = ns
            .query_nodes_by_type("person", false)
            .await
            .unwrap()
            .into_iter()
            .map(|p| p.id)
            .collect();
        assert_eq!(
            seed_ids.len(),
            1,
            "core seeds exactly one person on install"
        );
        let seed_id = seed_ids[0].clone();

        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
            br#"{"sub":"new-uid","email":"new@user.dev","user_metadata":{"full_name":"New User"}}"#,
        );
        let jwt = format!("hdr.{payload}.sig");

        // Resolve: an unbound local person exists (the empty seed) → adopt + stamp it.
        // This is exactly what `ensure_identity_bound` does before pushing/binding.
        let seed = local_person_to_bind(&ns)
            .await
            .expect("the empty-`{}` core seed is unbound and must be adopted");
        assert_eq!(
            seed.id, seed_id,
            "the empty seed itself is the adoption target"
        );
        let resolved = stamp_profile_onto_person(&ns, &seed, &jwt).await;

        // Single-person invariant: still exactly ONE person — the seed, now stamped.
        let people = ns.query_nodes_by_type("person", false).await.unwrap();
        assert_eq!(
            people.len(),
            1,
            "adopting the empty seed must NOT create a second person"
        );
        assert_eq!(
            resolved.id, seed_id,
            "the adopted node IS the original seed"
        );

        let person = resolved.properties.get("person").unwrap();
        assert_eq!(
            person.get("name").and_then(|v| v.as_str()),
            Some("New User")
        );
        assert_eq!(
            person.get("email").and_then(|v| v.as_str()),
            Some("new@user.dev")
        );
        assert_eq!(
            person.get("auth_status").and_then(|v| v.as_str()),
            Some("local"),
            "stamped local so the immediately-following bind step pushes + binds it"
        );
    }

    /// For a genuinely brand-NEW OAuth user with ZERO local persons (a device
    /// that never ran the core install seed), the bind flow creates a PersonNode from
    /// the JWT profile — name + email populated, seeded `auth_status: "local"` so the
    /// very next bind step treats it like an install seed. This is the create branch;
    /// it fires ONLY when `local_person_to_bind` returns `None`, so no duplicate.
    #[tokio::test]
    #[ignore = "ADR-083 section 2: auth_status moves to the sync-person subtype, which the Sync data-model rebuild adds; core stores no such field on a person"]
    async fn create_person_from_profile_populates_name_and_email() {
        use base64::Engine as _;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        // Fresh NodeService seeds one empty local person. Delete it so this test
        // exercises the genuinely-zero-person create path in isolation, and assert the
        // resolver agrees there is nothing to adopt.
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap()
                .with_client("sync-service"),
        );
        for p in ns.query_nodes_by_type("person", false).await.unwrap() {
            ns.delete_node(&p.id, p.version).await.unwrap();
        }
        assert!(
            local_person_to_bind(&ns).await.is_none(),
            "no local person → the create branch (not adopt) is taken"
        );

        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
            br#"{"sub":"new-uid","email":"new@user.dev","user_metadata":{"full_name":"New User"}}"#,
        );
        let jwt = format!("hdr.{payload}.sig");

        let created = create_person_from_profile(&ns, &jwt)
            .await
            .expect("a person is created from the profile");
        let person = created.properties.get("person").unwrap();
        assert_eq!(
            person.get("name").and_then(|v| v.as_str()),
            Some("New User")
        );
        assert_eq!(
            person.get("email").and_then(|v| v.as_str()),
            Some("new@user.dev")
        );
        assert_eq!(
            person.get("auth_status").and_then(|v| v.as_str()),
            Some("local"),
            "seeded local so the immediately-following bind step pushes + binds it"
        );
        // Exactly one person, and it IS the one the bind step will pick up next.
        assert_eq!(
            ns.query_nodes_by_type("person", false).await.unwrap().len(),
            1
        );
        assert_eq!(
            local_person_to_bind(&ns).await.map(|n| n.id),
            Some(created.id)
        );
    }

    /// Identity re-evaluation key. A device that resumed a PRIOR user's session
    /// carries that user's `bound_person_id` + `bound_uid`. The bind guard must
    /// short-circuit only when the signed-in uid MATCHES the cached uid; a different
    /// (or unknown) uid means the cached binding is stale and must be cleared so the
    /// new user is bound/created. This asserts the pure-state decision the guard makes
    /// (no network).
    #[test]
    fn stale_binding_detected_on_uid_change() {
        let dir = tempfile::tempdir().unwrap();
        let mut st = SyncStateManager::load(dir.path().join("state.json")).unwrap();
        st.set_bound_person_id("person-prev", "uid-prev");

        // Same uid → binding is current, guard would short-circuit (no re-eval).
        assert_eq!(st.bound_uid(), Some("uid-prev"));
        assert!(st.bound_person_id().is_some());
        // A different signed-in uid → stale; clearing returns to un-provisioned so
        // the new user gets bound/created.
        assert_ne!(st.bound_uid(), Some("uid-new"));
        st.clear_bound_person_id();
        assert!(st.bound_person_id().is_none());
        assert!(st.bound_uid().is_none());
    }

    /// Two orchestrator loops (a boot-resume racing an OAuth kick) can run the
    /// bind concurrently: both read the person at the same version, so the
    /// loser's stamp hits a version conflict. The retry must re-read the fresh
    /// version and re-apply the idempotent merge — both callers converge on ONE
    /// stamped person, and neither falls back to the unstamped seed.
    #[tokio::test]
    #[ignore = "ADR-083 section 2: auth_status moves to the sync-person subtype, which the Sync data-model rebuild adds; core stores no such field on a person"]
    async fn concurrent_profile_stamps_converge_via_version_conflict_retry() {
        use base64::Engine as _;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap()
                .with_client("sync-service"),
        );
        let seed = local_person_to_bind(&ns)
            .await
            .expect("core seeds one unbound person");

        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
            br#"{"sub":"u1","email":"racer@user.dev","user_metadata":{"full_name":"Racer"}}"#,
        );
        let jwt = format!("hdr.{payload}.sig");

        // Both attempts hold the SAME snapshot (same version) — exactly one
        // write wins; the other must resolve its version conflict by retrying.
        let (a, b) = tokio::join!(
            stamp_profile_onto_person(&ns, &seed, &jwt),
            stamp_profile_onto_person(&ns, &seed, &jwt),
        );

        // Exactly one person node remains — the seed, stamped.
        let people = ns.query_nodes_by_type("person", false).await.unwrap();
        assert_eq!(
            people.len(),
            1,
            "concurrent stamps must not mint a second person"
        );
        let persisted = ns.get_node(&seed.id).await.unwrap().unwrap();
        for (label, node) in [("first", &a), ("second", &b), ("persisted", &persisted)] {
            assert_eq!(node.id, seed.id, "{label}: same identity node");
            let person = node
                .properties
                .get("person")
                .unwrap_or_else(|| panic!("{label}: missing person namespace"));
            assert_eq!(
                person.get("auth_status").and_then(|v| v.as_str()),
                Some("local"),
                "{label}: stamped"
            );
            assert_eq!(
                person.get("email").and_then(|v| v.as_str()),
                Some("racer@user.dev"),
                "{label}: profile email present"
            );
        }
        // Both writes landed (the winner's + the loser's retry at the fresh
        // version): version advanced twice. Without the retry the loser bails
        // and the node only advances once.
        assert_eq!(
            persisted.version,
            seed.version + 2,
            "the losing stamp retried at the fresh version instead of giving up"
        );
    }

    /// The stamp retry must NOT re-assert `auth_status: "local"` (F3). If a
    /// concurrent bind attempt advanced the person to `"bound"` between this
    /// caller's read and its write, forcing "local" back on the retry would regress
    /// the binding and churn it back through a re-bind. The retry merges only the
    /// profile fields, so the concurrently-set "bound" survives while name/email are
    /// still merged idempotently onto the fresh row.
    #[tokio::test]
    #[ignore = "ADR-083 section 2: auth_status moves to the sync-person subtype, which the Sync data-model rebuild adds; core stores no such field on a person"]
    async fn stamp_retry_preserves_concurrently_advanced_auth_status() {
        use base64::Engine as _;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap()
                .with_client("sync-service"),
        );
        let seed = local_person_to_bind(&ns)
            .await
            .expect("core seeds one unbound person");

        // A concurrent bind attempt advanced the person to `auth_status: "bound"`
        // after this caller captured `seed` — the held snapshot's version is now
        // stale, so the stamp below hits a VersionConflict and takes the retry path.
        ns.update_node(
            &seed.id,
            seed.version,
            NodeUpdate {
                properties: Some(serde_json::json!({ "person": { "auth_status": "bound" } })),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
            br#"{"sub":"u1","email":"racer@user.dev","user_metadata":{"full_name":"Racer"}}"#,
        );
        let jwt = format!("hdr.{payload}.sig");

        let stamped = stamp_profile_onto_person(&ns, &seed, &jwt).await;

        let person = stamped.properties.get("person").unwrap();
        assert_eq!(
            person.get("auth_status").and_then(|v| v.as_str()),
            Some("bound"),
            "the retry must not regress a concurrently-set `bound` back to `local`"
        );
        assert_eq!(
            person.get("email").and_then(|v| v.as_str()),
            Some("racer@user.dev"),
            "profile fields are still merged on the retry"
        );
        assert_eq!(person.get("name").and_then(|v| v.as_str()), Some("Racer"));
    }

    /// The bound-marker write races the same way: a concurrent stamp bumped the
    /// person after this caller read it. The version-conflict retry re-reads and
    /// merges onto the FRESH properties — the concurrent write's fields survive
    /// and the bind still lands + records local sync state.
    #[tokio::test]
    #[ignore = "ADR-083 section 2: auth_status moves to the sync-person subtype, which the Sync data-model rebuild adds; core stores no such field on a person"]
    async fn mark_person_bound_retries_on_version_conflict() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap()
                .with_client("sync-service"),
        );
        let state_dir = tempfile::tempdir().unwrap();
        let sync_state = Arc::new(Mutex::new(
            SyncStateManager::load(state_dir.path().join("state.json")).unwrap(),
        ));
        let seed = local_person_to_bind(&ns)
            .await
            .expect("core seeds one unbound person");

        // Concurrent stamp: another bind loop wrote name + auth_status after
        // this caller read the person — the held snapshot is now stale.
        ns.update_node(
            &seed.id,
            seed.version,
            NodeUpdate {
                properties: Some(
                    serde_json::json!({ "person": { "auth_status": "local", "name": "Racer" } }),
                ),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        // Without the retry this warned and returned: person left unbound,
        // sync state left empty.
        mark_person_bound(&ns, &seed, &sync_state, "uid-1").await;

        assert_eq!(
            sync_state.lock().await.bound_person_id(),
            Some(seed.id.as_str())
        );
        assert_eq!(sync_state.lock().await.bound_uid(), Some("uid-1"));
        let fresh = ns.get_node(&seed.id).await.unwrap().unwrap();
        let person = fresh.properties.get("person").unwrap();
        assert_eq!(
            person.get("auth_status").and_then(|v| v.as_str()),
            Some("bound")
        );
        assert_eq!(
            person.get("name").and_then(|v| v.as_str()),
            Some("Racer"),
            "the retry merges onto the fresh properties — the concurrent stamp survives"
        );
    }
}
