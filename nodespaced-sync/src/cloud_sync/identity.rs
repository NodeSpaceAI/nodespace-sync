//! JWT claim decoding for the signed-in identity display and the bind step
//! (never authorization). The explicit bind itself lives in `bind.rs`. The rest of
//! this file is compiled for tests only: it is the retired local-person adoption
//! scaffolding (stamp the profile onto the seeded person, flip the `auth_status`
//! marker, adopt the cloud person on a conflict). `auth_status` is a field of
//! `sync-person` (`properties["sync-person"].auth_status`), so every write here makes
//! the person a `sync-person`; name and email stay in the `person` bucket.

#[cfg(test)]
use std::sync::Arc;

#[cfg(test)]
use nodespace_core::{NodeService, NodeServiceError, NodeUpdate};
#[cfg(test)]
use nodespace_sync::state::SyncStateManager;
#[cfg(test)]
use tokio::sync::Mutex;
#[cfg(test)]
use tracing::warn;

#[cfg(test)]
use super::apply::apply_node_upsert;
#[cfg(test)]
use crate::sync_types::{AUTH_BOUND, AUTH_LOCAL, AUTH_STATUS_FIELD, SYNC_PERSON_TYPE};

/// The `sync-person` bucket of `props`, created when absent; `None` when `props` is
/// not an object or the bucket is not.
#[cfg(test)]
fn sync_person_bucket(
    props: &mut serde_json::Value,
) -> Option<&mut serde_json::Map<String, serde_json::Value>> {
    props
        .as_object_mut()
        .map(|o| {
            o.entry(SYNC_PERSON_TYPE)
                .or_insert_with(|| serde_json::json!({}))
        })
        .and_then(|v| v.as_object_mut())
}

/// The `auth_status` a person carries in its `sync-person` bucket.
#[cfg(test)]
fn auth_status_of(person: &nodespace_core::Node) -> Option<&str> {
    person
        .properties
        .get(SYNC_PERSON_TYPE)
        .and_then(|b| b.get(AUTH_STATUS_FIELD))
        .and_then(|v| v.as_str())
}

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
#[cfg(test)]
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
#[cfg(test)]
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
#[cfg(test)]
pub async fn create_person_from_profile(
    ns: &Arc<NodeService>,
    jwt: &str,
) -> Option<nodespace_core::Node> {
    if let Err(e) = crate::sync_types::ensure_schemas(ns).await {
        warn!(error = %e, "identity bind: the sync-person schema is not there — will retry");
        return None;
    }
    let mut person_props = serde_json::Map::new();
    apply_profile_fields(&mut person_props, jwt);
    let node = nodespace_core::Node::new(
        SYNC_PERSON_TYPE.to_string(),
        String::new(),
        serde_json::json!({
            "person": person_props,
            SYNC_PERSON_TYPE: { AUTH_STATUS_FIELD: AUTH_LOCAL },
        }),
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
#[cfg(test)]
pub async fn stamp_profile_onto_person(
    ns: &Arc<NodeService>,
    person: &nodespace_core::Node,
    jwt: &str,
) -> nodespace_core::Node {
    if let Err(e) = crate::sync_types::ensure_schemas(ns).await {
        warn!(person = %person.id, error = %e, "identity bind: the sync-person schema is not there — adopting as-is, will retry");
        return person.clone();
    }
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
#[cfg(test)]
fn stamped_profile_update(person: &nodespace_core::Node, jwt: &str) -> Option<NodeUpdate> {
    let mut props = person.properties.clone();
    let person_ns = props
        .as_object_mut()
        .map(|o| o.entry("person").or_insert_with(|| serde_json::json!({})))
        .and_then(|v| v.as_object_mut())?;
    apply_profile_fields(person_ns, jwt);
    sync_person_bucket(&mut props)?.insert(AUTH_STATUS_FIELD.into(), serde_json::json!(AUTH_LOCAL));
    Some(NodeUpdate {
        properties: Some(props),
        ..NodeUpdate::new().with_node_type(SYNC_PERSON_TYPE.to_string())
    })
}

/// The version-conflict retry's stamp: merge ONLY the JWT profile fields
/// (first_name/last_name/email) into a node's CURRENT `person` namespace, leaving `auth_status`
/// exactly as the concurrent writer left it. Unlike [`stamped_profile_update`],
/// this does NOT re-assert `auth_status: "local"` — on the retry the node was just
/// re-read, so a concurrent bind attempt already set it: re-asserting "local"
/// would be a pure no-op against another identical stamp, or would regress a
/// concurrently-set "bound" back to "local". `None` when the properties are not a
/// JSON object (nothing sane to merge onto).
#[cfg(test)]
fn profile_fields_update(person: &nodespace_core::Node, jwt: &str) -> Option<NodeUpdate> {
    let mut props = person.properties.clone();
    let person_ns = props
        .as_object_mut()
        .map(|o| o.entry("person").or_insert_with(|| serde_json::json!({})))
        .and_then(|v| v.as_object_mut())?;
    apply_profile_fields(person_ns, jwt);
    Some(NodeUpdate {
        properties: Some(props),
        ..NodeUpdate::new().with_node_type(SYNC_PERSON_TYPE.to_string())
    })
}

/// Fill `first_name`/`last_name`/`email` from the JWT profile claims into a person
/// property map (the fields core's `person` declares), omitting a field when its claim
/// is absent. A name field the person already holds non-empty (set by the user) is never
/// overwritten. The display name is taken as given and split at its first space: the
/// first word is the first name and the rest, whole, the last name ("Ada King Lovelace"
/// is "Ada" and "King Lovelace"); a single word is a first name only.
#[cfg(test)]
fn apply_profile_fields(person_props: &mut serde_json::Map<String, serde_json::Value>, jwt: &str) {
    let empty = |props: &serde_json::Map<String, serde_json::Value>, key: &str| {
        props
            .get(key)
            .and_then(|v| v.as_str())
            .is_none_or(|s| s.trim().is_empty())
    };
    if let Some(name) = jwt_name(jwt) {
        let (first, last) = match name.trim().split_once(' ') {
            Some((first, last)) => (first, last.trim()),
            None => (name.trim(), ""),
        };
        if !first.is_empty() && empty(person_props, "first_name") {
            person_props.insert("first_name".into(), serde_json::json!(first));
        }
        if !last.is_empty() && empty(person_props, "last_name") {
            person_props.insert("last_name".into(), serde_json::json!(last));
        }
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
#[cfg(test)]
pub async fn local_person_to_bind(ns: &Arc<NodeService>) -> Option<nodespace_core::Node> {
    let people = ns.query_nodes_by_type("person", false).await.ok()?;
    people
        .into_iter()
        .find(|n| auth_status_of(n) != Some(AUTH_BOUND))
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
#[cfg(test)]
async fn mark_person_bound(
    ns: &Arc<NodeService>,
    person: &nodespace_core::Node,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    uid: &str,
) {
    if let Err(e) = crate::sync_types::ensure_schemas(ns).await {
        warn!(error = %e, "identity bind: the sync-person schema is not there — will retry");
        return;
    }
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
/// `auth_status` → `"bound"` inside its `sync-person` bucket and make the
/// node a `sync-person`, leaving every other field as-is. Non-object properties are written back unchanged (the
/// pre-existing tolerance).
#[cfg(test)]
fn bound_marker_update(person: &nodespace_core::Node) -> NodeUpdate {
    let mut props = person.properties.clone();
    if let Some(bucket) = sync_person_bucket(&mut props) {
        bucket.insert(AUTH_STATUS_FIELD.into(), serde_json::json!(AUTH_BOUND));
    }
    NodeUpdate {
        properties: Some(props),
        ..NodeUpdate::new().with_node_type(SYNC_PERSON_TYPE.to_string())
    }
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
#[cfg(test)]
pub async fn adopt_cloud_person(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    cloud_person: &nodespace_core::Node,
    local_seed: &nodespace_core::Node,
    uid: &str,
) -> Result<(), NodeServiceError> {
    // 1. Land the adopted person locally (create, or update if already pulled).
    apply_node_upsert(
        ns,
        &cloud_person.id,
        cloud_person,
        cloud_person.version,
        None,
    )
    .await?;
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

    const SEED_ID: &str = "5eed0000-0000-4000-8000-000000000001";
    const CLOUD_ID: &str = "c10d0000-0000-4000-8000-000000000002";

    /// A node service with the daemon's extensions and the Sync schemas (so `sync-person` is a known type),
    /// wrapped the way the pull path writes, over a fresh database. Core seeds one empty
    /// `person` into it.
    async fn typed_service(dir: &std::path::Path) -> Arc<NodeService> {
        let mut store = Arc::new(SqliteStore::new(dir.join("db")).await.unwrap());
        let ns = NodeService::new_with_extensions(
            &mut store,
            crate::sync_settings::daemon_extensions().data(),
        )
        .await
        .unwrap();
        let ns = Arc::new(nodespace_sync::echo::replicated_apply_service(&ns));
        crate::sync_types::ensure_schemas(&ns).await.unwrap();
        ns
    }

    /// 1a: when the Supabase account is already bound to a cloud PersonNode,
    /// adoption makes THAT person the local identity and retires the random seed —
    /// exactly one person remains, marked bound, recorded in sync-state.
    #[tokio::test]
    async fn adopt_cloud_person_replaces_local_seed() {
        let dir = tempfile::tempdir().unwrap();
        let ns = typed_service(dir.path()).await;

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
        // starts — plus the cloud-bound person the account actually maps to. The cloud
        // row is a plain `person` (a person goes by that name on the wire); the
        // `auth_status` marker is this device's, written by the adoption.
        let seed = Node::new_with_id(
            SEED_ID.to_string(),
            SYNC_PERSON_TYPE.into(),
            String::new(),
            serde_json::json!({ "sync-person": { "auth_status": "local" } }),
        );
        ns.create_node(seed).await.unwrap();
        let cloud = Node::new_with_id(
            CLOUD_ID.to_string(),
            "person".into(),
            String::new(),
            serde_json::json!({ "person": { "first_name": "Michael" } }),
        );
        let seed_local = ns.get_node(SEED_ID).await.unwrap().unwrap();

        adopt_cloud_person(&ns, &sync_state, &cloud, &seed_local, "uid-michael")
            .await
            .unwrap();

        // Adopted person present; random seed gone; sync-state points at the adopted id.
        let adopted = ns.get_node(CLOUD_ID).await.unwrap();
        assert!(adopted.is_some(), "adopted cloud person should be local");
        assert!(
            ns.get_node(SEED_ID).await.unwrap().is_none(),
            "the random local seed should be retired"
        );
        assert_eq!(sync_state.lock().await.bound_person_id(), Some(CLOUD_ID));
        assert_eq!(
            sync_state.lock().await.account_uid(),
            Some("uid-michael"),
            "adoption records the account the person was bound for"
        );
        // Adopted node is a sync-person carrying auth_status: "bound", with the cloud
        // row's own fields kept, and no "local" person lingers.
        let adopted = adopted.unwrap();
        assert_eq!(adopted.node_type, SYNC_PERSON_TYPE);
        assert_eq!(auth_status_of(&adopted), Some("bound"));
        assert_eq!(adopted.properties["person"]["first_name"], "Michael");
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
    /// now name- and email-stamped and `auth_status: "local"` (which the next bind step
    /// flips to `"bound"`). Guards against re-introducing the two-person "who-am-I"
    /// split (1a) for the common existing-user case.
    #[tokio::test]
    async fn empty_core_seed_is_adopted_not_duplicated() {
        use base64::Engine as _;

        let dir = tempfile::tempdir().unwrap();
        let ns = typed_service(dir.path()).await;
        // Fresh NodeService seeds exactly one empty-`{}` local person — the real core
        // install seed (properties `{}`, no `person` namespace, no `auth_status`). Left
        // in place, exactly as production has it.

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
        assert_eq!(resolved.node_type, SYNC_PERSON_TYPE);
        assert_eq!(
            auth_status_of(&resolved),
            Some("local"),
            "stamped local so the immediately-following bind step pushes + binds it"
        );
        assert_eq!(
            person.get("first_name").and_then(|v| v.as_str()),
            Some("New")
        );
        assert_eq!(
            person.get("last_name").and_then(|v| v.as_str()),
            Some("User")
        );
        assert_eq!(
            person.get("email").and_then(|v| v.as_str()),
            Some("new@user.dev")
        );
    }

    /// For a genuinely brand-NEW OAuth user with ZERO local persons (a device
    /// that never ran the core install seed), the bind flow creates a PersonNode from
    /// the JWT profile — name + email populated, seeded `auth_status: "local"` so the
    /// very next bind step treats it like an install seed. This is the create branch;
    /// it fires ONLY when `local_person_to_bind` returns `None`, so no duplicate.
    #[tokio::test]
    async fn create_person_from_profile_populates_name_and_email() {
        use base64::Engine as _;

        let dir = tempfile::tempdir().unwrap();
        let ns = typed_service(dir.path()).await;
        // Fresh NodeService seeds one empty local person. Delete it so this test
        // exercises the genuinely-zero-person create path in isolation, and assert the
        // resolver agrees there is nothing to adopt.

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
        assert_eq!(created.node_type, SYNC_PERSON_TYPE);
        assert_eq!(
            auth_status_of(&created),
            Some("local"),
            "seeded local so the immediately-following bind step pushes + binds it"
        );
        assert_eq!(
            person.get("first_name").and_then(|v| v.as_str()),
            Some("New")
        );
        assert_eq!(
            person.get("last_name").and_then(|v| v.as_str()),
            Some("User")
        );
        assert_eq!(
            person.get("email").and_then(|v| v.as_str()),
            Some("new@user.dev")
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

    /// A later sign-in is told apart by the account the database is bound for: the
    /// same uid is the same account, another uid is not. A sign-out ends the
    /// session's person but keeps that account (it belongs to the binding), so the
    /// comparison still holds after it; only an unbind forgets the account.
    #[test]
    fn a_sign_in_is_told_apart_by_the_bound_account_across_a_sign_out() {
        let dir = tempfile::tempdir().unwrap();
        let mut st = SyncStateManager::load(dir.path().join("state.json")).unwrap();
        st.set_bound_person_id("person-prev", "uid-prev");
        assert_eq!(st.account_uid(), Some("uid-prev"));
        assert_ne!(st.account_uid(), Some("uid-new"));
        st.clear_bound_person_id();
        assert!(st.bound_person_id().is_none());
        assert_eq!(
            st.account_uid(),
            Some("uid-prev"),
            "a sign-out keeps the account"
        );
        st.clear_workspace_binding();
        assert_eq!(st.account_uid(), None, "an unbind forgets it");
    }

    /// Two orchestrator loops (a boot-resume racing an OAuth kick) can run the
    /// bind concurrently: both read the person at the same version, so the
    /// loser's stamp hits a version conflict. The retry must re-read the fresh
    /// version and re-apply the idempotent merge — both callers converge on ONE
    /// stamped person, and neither falls back to the unstamped seed.
    #[tokio::test]
    async fn concurrent_profile_stamps_converge_via_version_conflict_retry() {
        use base64::Engine as _;

        let dir = tempfile::tempdir().unwrap();
        let ns = typed_service(dir.path()).await;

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
            assert_eq!(auth_status_of(node), Some("local"), "{label}: stamped");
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
    async fn stamp_retry_preserves_concurrently_advanced_auth_status() {
        use base64::Engine as _;

        let dir = tempfile::tempdir().unwrap();
        let ns = typed_service(dir.path()).await;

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
                properties: Some(serde_json::json!({ "sync-person": { "auth_status": "bound" } })),
                ..NodeUpdate::new().with_node_type(SYNC_PERSON_TYPE.to_string())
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
            auth_status_of(&stamped),
            Some("bound"),
            "the retry must not regress a concurrently-set `bound` back to `local`"
        );
        assert_eq!(
            person.get("email").and_then(|v| v.as_str()),
            Some("racer@user.dev"),
            "profile fields are still merged on the retry"
        );
        assert_eq!(
            person.get("first_name").and_then(|v| v.as_str()),
            Some("Racer")
        );
    }

    /// The bound-marker write races the same way: a concurrent stamp bumped the
    /// person after this caller read it. The version-conflict retry re-reads and
    /// merges onto the FRESH properties — the concurrent write's fields survive
    /// and the bind still lands + records local sync state.
    #[tokio::test]
    async fn mark_person_bound_retries_on_version_conflict() {
        let dir = tempfile::tempdir().unwrap();
        let ns = typed_service(dir.path()).await;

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
                properties: Some(serde_json::json!({
                    "person": { "first_name": "Racer" },
                    "sync-person": { "auth_status": "local" }
                })),
                ..NodeUpdate::new().with_node_type(SYNC_PERSON_TYPE.to_string())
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
        assert_eq!(sync_state.lock().await.account_uid(), Some("uid-1"));
        let fresh = ns.get_node(&seed.id).await.unwrap().unwrap();
        let person = fresh.properties.get("person").unwrap();
        assert_eq!(fresh.node_type, SYNC_PERSON_TYPE);
        assert_eq!(auth_status_of(&fresh), Some("bound"));
        assert_eq!(
            person.get("first_name").and_then(|v| v.as_str()),
            Some("Racer"),
            "the retry merges onto the fresh properties — the concurrent stamp survives"
        );
    }

    /// A cloud person row carries `auth_status` under the `sync-person` bucket and the
    /// name `person`. Applied onto the local `sync-person` it keeps the subtype, lands
    /// the status, and an unusable status is cut instead of refusing the row or demoting
    /// the node to `person`: the local value stays.
    #[tokio::test]
    async fn a_pulled_person_row_lands_its_auth_status_on_the_local_sync_person() {
        let dir = tempfile::tempdir().unwrap();
        let ns = typed_service(dir.path()).await;
        for p in ns.query_nodes_by_type("person", false).await.unwrap() {
            ns.delete_node(&p.id, p.version).await.unwrap();
        }
        let local = Node::new_with_id(
            CLOUD_ID.to_string(),
            SYNC_PERSON_TYPE.to_string(),
            String::new(),
            serde_json::json!({ "sync-person": { "auth_status": "local" } }),
        );
        ns.create_node(local).await.unwrap();

        // The "weird" status is cut, so the row carries no status to apply; the local
        // `bound` survives only because core deep-merges the row's properties onto the
        // node's (it is not restored by the apply path itself).
        for (status, expected) in [("bound", Some("bound")), ("weird", Some("bound"))] {
            let current = ns.get_node(CLOUD_ID).await.unwrap().unwrap();
            let cloud = Node::new_with_id(
                CLOUD_ID.to_string(),
                "person".to_string(),
                String::new(),
                serde_json::json!({
                    "person": { "first_name": "Ada" },
                    "sync-person": { "auth_status": status }
                }),
            );
            apply_node_upsert(&ns, CLOUD_ID, &cloud, current.version + 10, None)
                .await
                .unwrap();
            let after = ns.get_node(CLOUD_ID).await.unwrap().unwrap();
            assert_eq!(after.node_type, SYNC_PERSON_TYPE, "{status}");
            assert_eq!(after.properties["person"]["first_name"], "Ada", "{status}");
            assert_eq!(auth_status_of(&after), expected, "{status}");
        }
    }

    /// Another user's person arrives as a plain `person` row that may carry their
    /// `sync-person` bucket. A device that holds it as a plain `person` takes the row
    /// whole: the extra bucket does not make core refuse it, and the row stays a person.
    #[tokio::test]
    async fn a_pulled_person_row_with_a_sync_person_bucket_is_held_as_a_plain_person() {
        let dir = tempfile::tempdir().unwrap();
        let ns = typed_service(dir.path()).await;
        let cloud = Node::new_with_id(
            CLOUD_ID.to_string(),
            "person".to_string(),
            String::new(),
            serde_json::json!({
                "person": { "first_name": "Grace" },
                "sync-person": { "auth_status": "bound" }
            }),
        );
        apply_node_upsert(&ns, CLOUD_ID, &cloud, 3, None)
            .await
            .unwrap();
        let held = ns.get_node(CLOUD_ID).await.unwrap().unwrap();
        assert_eq!(held.node_type, "person");
        assert_eq!(held.properties["person"]["first_name"], "Grace");
    }

    /// The profile never overwrites a name the user set, fills the empty ones, and
    /// keeps a multi-word name whole after the first word.
    #[test]
    fn profile_fields_fill_empty_names_and_keep_user_set_ones() {
        use base64::Engine as _;
        let jwt = |name: &str| {
            let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(format!(
                r#"{{"sub":"u","email":"e@x.dev","user_metadata":{{"full_name":"{name}"}}}}"#
            ));
            format!("hdr.{payload}.sig")
        };
        let apply = |props: serde_json::Value, name: &str| {
            let mut m = props.as_object().unwrap().clone();
            apply_profile_fields(&mut m, &jwt(name));
            serde_json::Value::Object(m)
        };
        assert_eq!(
            apply(serde_json::json!({}), "Ada King Lovelace"),
            serde_json::json!({ "first_name": "Ada", "last_name": "King Lovelace", "email": "e@x.dev" })
        );
        assert_eq!(
            apply(
                serde_json::json!({ "first_name": "Countess" }),
                "Ada Lovelace"
            ),
            serde_json::json!({ "first_name": "Countess", "last_name": "Lovelace", "email": "e@x.dev" })
        );
        assert_eq!(
            apply(
                serde_json::json!({ "first_name": "A", "last_name": "L" }),
                "Ada Lovelace"
            ),
            serde_json::json!({ "first_name": "A", "last_name": "L", "email": "e@x.dev" })
        );
        assert_eq!(
            apply(serde_json::json!({ "first_name": " " }), "Ada"),
            serde_json::json!({ "first_name": "Ada", "email": "e@x.dev" })
        );
    }

    /// A plain `collection` cloud row with a valid owner and an unknown key, applied onto
    /// a local `sync-collection`, keeps the type and the owner and drops the key.
    #[tokio::test]
    async fn a_plain_collection_row_with_an_owner_and_an_unknown_key_keeps_owner_and_type() {
        let dir = tempfile::tempdir().unwrap();
        let ns = typed_service(dir.path()).await;
        let local = Node::new_with_id(
            CLOUD_ID.to_string(),
            "sync-collection".to_string(),
            "Old".to_string(),
            serde_json::json!({}),
        );
        ns.create_node(local).await.unwrap();
        let cloud = Node::new_with_id(
            CLOUD_ID.to_string(),
            "collection".to_string(),
            "New".to_string(),
            serde_json::json!({ "sync-collection": { "owner_person_id": "p-1", "unknown": 1 } }),
        );
        apply_node_upsert(&ns, CLOUD_ID, &cloud, 10, None)
            .await
            .unwrap();
        let after = ns.get_node(CLOUD_ID).await.unwrap().unwrap();
        assert_eq!(after.node_type, "sync-collection");
        assert_eq!(after.content, "New");
        assert_eq!(
            after.properties["sync-collection"]["owner_person_id"],
            "p-1"
        );
        assert!(after.properties["sync-collection"].get("unknown").is_none());
    }

    /// The same for a person row: a valid `auth_status` and an extra key land as the
    /// valid status only, and the local node stays a `sync-person`.
    #[tokio::test]
    async fn a_person_row_with_a_valid_status_and_an_extra_key_keeps_status_and_type() {
        let dir = tempfile::tempdir().unwrap();
        let ns = typed_service(dir.path()).await;
        let local = Node::new_with_id(
            CLOUD_ID.to_string(),
            SYNC_PERSON_TYPE.to_string(),
            String::new(),
            serde_json::json!({ "sync-person": { "auth_status": "local" } }),
        );
        ns.create_node(local).await.unwrap();
        let cloud = Node::new_with_id(
            CLOUD_ID.to_string(),
            "person".to_string(),
            String::new(),
            serde_json::json!({
                "person": { "first_name": "Ada" },
                "sync-person": { "auth_status": "bound", "extra": 1 }
            }),
        );
        apply_node_upsert(&ns, CLOUD_ID, &cloud, 10, None)
            .await
            .unwrap();
        let after = ns.get_node(CLOUD_ID).await.unwrap().unwrap();
        assert_eq!(after.node_type, SYNC_PERSON_TYPE);
        assert_eq!(auth_status_of(&after), Some("bound"));
        assert!(after.properties["sync-person"].get("extra").is_none());
    }
}
