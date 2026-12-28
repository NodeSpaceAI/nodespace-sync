//! The explicit bind step (ADR-096 section 5).
//!
//! After the browser sign-in the daemon holds the person's own session and the
//! workspace the token response named. This module turns that into a bound
//! database, in the order the docs give:
//!
//! 1. **Discovery.** `public.my_tenant_memberships()`, called with the person's own
//!    session, yields the row for the workspace the token named. Its `source` says
//!    which person node to bind and how:
//!    - `owner`: the workspace's designated owner binds for the first time. The
//!      daemon passes its database's own person (the holder of the device-local
//!      `has_role` edge) as `p_person` together with `p_person_fields` (a jsonb of
//!      that node's row), and `bind_identity` creates
//!      the person node and the `owner`/`active` identity in one transaction.
//!    - `entry` / `bound`: the person node already exists in the workspace (`add_person`
//!      created it, or this account bound it before). The daemon passes discovery's
//!      `person_node_id` and **no** fields. The member's own seeded local person is
//!      never bound and never pushed.
//! 2. **Local bind.** The database is bound to that workspace (no landing collection)
//!    and nothing is opted in to pushing.
//! 3. **`bind_identity`.** One explicit RPC, one typed outcome. `bound`,
//!    `already_bound` and `readmitted` proceed. `uid_conflict`, `person_conflict` and
//!    `refused` unbind the database again, push nothing and surface the exact texts
//!    below. Nothing is pushed before this step: the person node and identity row the
//!    owner's bind creates are the only write before the user confirms the first sync.
//!
//! Whether anything is pushed after a successful bind is not decided here: the first
//! sync needs the person's confirmation (`ConfirmFirstSync`).

use std::collections::HashSet;
use std::sync::Arc;

use anyhow::{anyhow, bail, Context};
use nodespace_core::{Node, NodeService};
use nodespace_daemon::DatabaseManager;
use nodespace_sync::chat_policy::ChatGate;
use nodespace_sync::migration::push::is_migratable_id;
use nodespace_sync::pull::membership::{fetch_my_tenant_memberships, TenantMembership};
use nodespace_sync::state::SyncStateManager;
use serde_json::{json, Value};
use tokio::sync::Mutex;
use tracing::{info, warn};

use super::identity::jwt_subject;

/// What the app shows when `bind_identity` reports `uid_conflict`.
pub(crate) const TEXT_UID_CONFLICT: &str =
    "This account is already linked to another person in this workspace.";
/// What the app shows when `bind_identity` reports `person_conflict`.
pub(crate) const TEXT_PERSON_CONFLICT: &str = "This person is already linked to another account.";
/// What the app shows when `bind_identity` reports `refused`.
pub(crate) const TEXT_REFUSED: &str =
    "This account cannot join this workspace. Contact your admin or owner.";

/// The typed outcome of `bind_identity`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Outcome {
    Bound,
    AlreadyBound,
    Readmitted,
    UidConflict,
    PersonConflict,
    Refused,
}

impl Outcome {
    /// Parse the `outcome` string of the function's jsonb result. An unknown value
    /// is `None`: the caller must not proceed on an outcome it does not know.
    pub(crate) fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "bound" => Self::Bound,
            "already_bound" => Self::AlreadyBound,
            "readmitted" => Self::Readmitted,
            "uid_conflict" => Self::UidConflict,
            "person_conflict" => Self::PersonConflict,
            "refused" => Self::Refused,
            _ => return None,
        })
    }

    /// The text to show for a failing outcome; `None` for the outcomes that proceed.
    /// These are the only strings the app shows for a failed bind: the database's
    /// own `reason` is never forwarded.
    pub(crate) fn failure_text(self) -> Option<&'static str> {
        match self {
            Self::Bound | Self::AlreadyBound | Self::Readmitted => None,
            Self::UidConflict => Some(TEXT_UID_CONFLICT),
            Self::PersonConflict => Some(TEXT_PERSON_CONFLICT),
            Self::Refused => Some(TEXT_REFUSED),
        }
    }

    /// The typed reason the status stream carries for a failing outcome; the app acts
    /// on this, never on the text.
    pub(crate) fn status_reason(self) -> crate::pb::sync_status_event::Reason {
        use crate::pb::sync_status_event::Reason;
        match self {
            Self::Bound | Self::AlreadyBound | Self::Readmitted => Reason::Unspecified,
            Self::UidConflict => Reason::BindUidConflict,
            Self::PersonConflict => Reason::BindPersonConflict,
            Self::Refused => Reason::BindRefused,
        }
    }

    #[cfg(test)]
    pub(crate) fn to_pb(self) -> crate::pb::BindOutcome {
        use crate::pb::BindOutcome as Pb;
        match self {
            Self::Bound => Pb::Bound,
            Self::AlreadyBound => Pb::AlreadyBound,
            Self::Readmitted => Pb::Readmitted,
            Self::UidConflict => Pb::UidConflict,
            Self::PersonConflict => Pb::PersonConflict,
            Self::Refused => Pb::Refused,
        }
    }
}

/// The decoded jsonb result of `bind_identity`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BindIdentityResult {
    pub outcome: Outcome,
    pub status: Option<String>,
    pub role: Option<String>,
}

/// Decode the body PostgREST returns for `bind_identity`: the function's jsonb
/// `{outcome, person_node_id?, status?, role?, reason?}`.
pub(crate) fn parse_bind_identity_body(body: &str) -> anyhow::Result<BindIdentityResult> {
    let v: Value = serde_json::from_str(body).context("decode bind_identity result")?;
    let name = v
        .get("outcome")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("bind_identity returned no outcome"))?;
    let outcome =
        Outcome::parse(name).ok_or_else(|| anyhow!("bind_identity returned outcome {name:?}"))?;
    let text = |k: &str| v.get(k).and_then(Value::as_str).map(str::to_string);
    Ok(BindIdentityResult {
        outcome,
        status: text("status"),
        role: text("role"),
    })
}

/// Call `bind_identity` in the workspace's schema with the person's own session.
/// `fields` is sent as `p_person_fields` only when given: only the workspace
/// owner's first bind passes it.
pub(crate) async fn call_bind_identity(
    http: &reqwest::Client,
    base_url: &str,
    anon_key: &str,
    schema: &str,
    jwt: &str,
    person: &str,
    fields: Option<&Value>,
) -> anyhow::Result<BindIdentityResult> {
    let mut args = json!({ "p_person": person });
    if let Some(fields) = fields {
        args["p_person_fields"] = fields.clone();
    }
    let resp = http
        .post(format!(
            "{}/rest/v1/rpc/bind_identity",
            base_url.trim_end_matches('/')
        ))
        .header("apikey", anon_key)
        .header("Authorization", format!("Bearer {jwt}"))
        .header("Content-Profile", schema)
        .header("Accept-Profile", schema)
        .header("Content-Type", "application/json")
        .json(&args)
        .send()
        .await
        .context("rpc bind_identity")?;
    let status = resp.status().as_u16();
    let body = resp.text().await.unwrap_or_default();
    if !(200..300).contains(&status) {
        bail!("bind_identity failed: HTTP {status}: {body}");
    }
    parse_bind_identity_body(&body)
}

/// `p_person_fields` for the owner's first bind: the local person node's row.
/// Only the keys `bind_identity` reads are sent; `node_type` is always `person`.
pub(crate) fn owner_person_fields(node: &Node) -> Value {
    json!({
        "node_type": "person",
        "content": node.content,
        "properties": node.properties,
        "version": node.version,
        "lifecycle_status": node.lifecycle_status,
        "created_at": node.created_at.to_rfc3339(),
        "modified_at": node.modified_at.to_rfc3339(),
    })
}

/// The database's own person: the one holding the device-local `has_role` edge to the
/// settings node, which core seeds with the database and which never syncs (core's
/// `get_local_person`). For the workspace owner it is the node `bind_identity` creates
/// in the workspace; for a member it is the seed that is never bound or pushed.
///
/// Never the oldest person by creation time: a person pulled from a workspace keeps the
/// time it was created on the device that made it, which is usually before this
/// database was seeded.
pub(crate) async fn local_person(ns: &NodeService) -> anyhow::Result<Option<Node>> {
    ns.get_local_person()
        .await
        .map_err(|e| anyhow!("read the database's own person: {e}"))
}

/// May the sweep (and the first-sync count) push this node? The settings node and
/// symbolic ids never leave the device; neither does the local seeded person a
/// member never binds (`seed`).
pub(crate) fn is_pushable(id: &str, seed: Option<&str>) -> bool {
    // The retired default collection's local row is never pushed: the cloud no longer has it,
    // and a push would show a "Default Collection" again.
    is_migratable_id(id)
        && seed != Some(id)
        && id != nodespace_sync::push::LEGACY_DEFAULT_COLLECTION_ID
}

/// The ids in `all` that stay on the device (ADR-106), as `gate` judges them: see
/// [`nodespace_sync::built_in_policy::BuiltInGate::withheld_among`]. Pass the gate the
/// writer asks, so a node the batch passes count as owed is one the writer sends.
pub(crate) async fn built_in_node_ids(
    gate: &nodespace_sync::built_in_policy::BuiltInGate,
    ns: &NodeService,
    all: &[Node],
) -> anyhow::Result<HashSet<String>> {
    gate.withheld_among(ns, all)
        .await
        .map_err(|e| anyhow!("read what is filed under the built-in items: {e}"))
}

/// How many nodes the first push would share with the workspace: exactly the set the
/// push sweep would send (seeded roots included, bodies and device-only items not), so
/// the number the person confirms is the number pushed.
pub(crate) async fn count_nodes_to_share(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
) -> anyhow::Result<u64> {
    let all = ns
        .query_nodes(nodespace_sync::built_in_policy::every_local_node())
        .await
        .map_err(|e| anyhow!("read local nodes: {e}"))?;
    let (seed, gate, unconfirmed) = {
        let st = sync_state.lock().await;
        (
            st.local_seed_person_id().map(str::to_string),
            ChatGate::new(st.chat_sync_setting(), ns.clone()),
            st.unconfirmed_roots_handle(),
        )
    };
    let built_in = built_in_node_ids(
        &nodespace_sync::built_in_policy::BuiltInGate::new(ns.clone())
            .with_unconfirmed_roots(unconfirmed),
        ns,
        &all,
    )
    .await?;
    let mut local_versions = std::collections::HashMap::new();
    for n in all
        .iter()
        .filter(|n| is_pushable(&n.id, seed.as_deref()) && !built_in.contains(&n.id))
    {
        // AI chats stay on the device while chat sync is off, so the person is not
        // told they will be shared (ADR-085 §3). The sweep applies the same predicate.
        if gate.permits_node(n).await {
            local_versions.insert(n.id.clone(), n.version.max(0) as u64);
        }
    }
    let st = sync_state.lock().await;
    Ok(st.find_unsynced_nodes(&local_versions).len() as u64)
}

/// Everything the bind step needs from the daemon.
pub(crate) struct BindContext<'a> {
    pub manager: &'a DatabaseManager,
    pub db_id: &'a str,
    pub ns: &'a Arc<NodeService>,
    pub sync_state: &'a Arc<Mutex<SyncStateManager>>,
    /// Where the person's unsynced notes are saved when a removal wipe is finished.
    pub journal: &'a Arc<nodespace_sync::conflict_journal::ConflictJournal>,
    pub base_url: &'a str,
    pub anon_key: &'a str,
    /// The database is one this sign-in created for the workspace and holds nothing but
    /// core's seed (ADR-106): there is no local content to confirm, so the bind records
    /// the first sync as confirmed. Every other database keeps the consent rule below.
    pub fresh_database: bool,
}

/// A successful bind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Bound {
    pub outcome: Outcome,
    /// The person node recorded for this database (its person).
    pub person_node_id: String,
    pub workspace_name: String,
    pub role: Option<String>,
    /// `suspended` when the workspace was suspended at bind time.
    pub status: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BindResult {
    Bound(Bound),
    /// `bind_identity` refused the bind. The database is unbound again and nothing
    /// was pushed; `text` is the exact string to show.
    Failed {
        outcome: Outcome,
        text: &'static str,
    },
}

/// What discovery says about a workspace the person is about to bind (ADR-106).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WorkspaceKind {
    pub workspace_name: String,
    /// The owner's first bind of the workspace: the only bind that may publish a local
    /// database. Everyone else, and the owner on another device or after unbinding
    /// (`bound`), gets a copy of the workspace's database.
    pub owner_first_bind: bool,
}

/// Read discovery with the person's own session and say what kind of bind `workspace` is.
pub(crate) async fn discover_workspace_kind(
    base_url: &str,
    anon_key: &str,
    jwt: &str,
    workspace: &str,
) -> anyhow::Result<WorkspaceKind> {
    let http = nodespace_sync::device_registry::workspace_client_builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .context("http client")?;
    let rows = fetch_my_tenant_memberships(&http, base_url, anon_key, jwt)
        .await
        .context("workspace discovery")?;
    let row = pick_row(&rows, workspace)?;
    let owner_first_bind = match row.source.as_deref() {
        Some("owner") => true,
        Some("entry" | "bound") => false,
        _ => bail!("discovery returned an unknown source for this workspace"),
    };
    Ok(WorkspaceKind {
        workspace_name: row
            .display_name
            .clone()
            .filter(|n| !n.is_empty())
            .unwrap_or_else(|| row.schema_name().to_string()),
        owner_first_bind,
    })
}

/// What discovery said to bind and how.
#[derive(Debug)]
struct Plan {
    person: String,
    /// `Some` only for the owner's first bind.
    fields: Option<Value>,
    workspace_name: String,
    /// A member's seeded local person, never pushed.
    local_seed: Option<String>,
    /// The owner's person, which `bind_identity` creates in the workspace at the
    /// local row's version.
    owner_version: Option<i64>,
}

fn pick_row<'a>(
    rows: &'a [TenantMembership],
    workspace: &str,
) -> anyhow::Result<&'a TenantMembership> {
    rows.iter()
        .find(|m| m.schema_name() == workspace)
        .ok_or_else(|| anyhow!("workspace {workspace} is not offered to this account by discovery"))
}

async fn plan(
    ctx: &BindContext<'_>,
    row: &TenantMembership,
    hint: Option<&str>,
) -> anyhow::Result<Plan> {
    let workspace_name = row
        .display_name
        .clone()
        .filter(|n| !n.is_empty())
        .unwrap_or_else(|| row.schema_name().to_string());
    let own_person = local_person(ctx.ns).await?;
    if row.source.as_deref() == Some("owner") {
        // The owner's first bind: the person does not exist in the workspace yet, so
        // the daemon offers its own person and its row.
        let local = match hint {
            Some(h) => ctx
                .ns
                .get_node(h)
                .await
                .map_err(|e| anyhow!("read person {h}: {e}"))?
                .filter(|n| nodespace_sync::node_kinds::is_person(&n.node_type))
                .ok_or_else(|| anyhow!("person {h} is not a local person node"))?,
            None => own_person
                .ok_or_else(|| anyhow!("this database has no local person to bind as the owner"))?,
        };
        return Ok(Plan {
            person: local.id.clone(),
            fields: Some(owner_person_fields(&local)),
            workspace_name,
            local_seed: None,
            owner_version: Some(local.version),
        });
    }
    if !matches!(row.source.as_deref(), Some("entry" | "bound")) {
        bail!("discovery returned an unknown source for this workspace");
    }
    // A member, or a later device of anyone: the workspace's own person node.
    let person = row
        .person_node_id
        .clone()
        .filter(|p| !p.is_empty())
        .ok_or_else(|| anyhow!("discovery returned no person node for this workspace"))?;
    if let Some(h) = hint {
        if h != person {
            bail!("person {h} does not match the person node discovery returned for this account");
        }
    }
    let local_seed = own_person.map(|n| n.id).filter(|id| *id != person);
    Ok(Plan {
        person,
        fields: None,
        workspace_name,
        local_seed,
        owner_version: None,
    })
}

/// Unbind the database again after a failed bind and forget what the bind recorded,
/// including the workspace's synced-state map and cursors: left behind, they would make
/// the next workspace skip notes marked as already synced and start its catch-up from
/// this one's cursor. The account and a removed or suspended state stay, as the removal
/// rules need them; only an explicit unbind ends those. With such a marker set the map
/// and cursors stay too, because a later removal wipe is driven by the map.
pub(super) async fn roll_back(ctx: &BindContext<'_>) {
    let unbound = match super::write_tenant_binding(ctx.manager, ctx.db_id, "", "", false).await {
        Ok(_) => true,
        Err(e) => {
            warn!(error = %e, "bind: could not unbind the database after a failed bind");
            false
        }
    };
    let mut st = ctx.sync_state.lock().await;
    st.clear_bind_record();
    // The reset is exactly what an unbind does, so it only runs once the unbind write
    // succeeded: if that write failed the database is still bound to the new workspace,
    // and wiping its map and queued deletes would let locally deleted notes come back.
    // A suspended or removed marker keeps the map: a removal wipe is driven by it.
    let reset = unbound && st.workspace_terminal().is_none();
    if reset {
        st.reset_workspace_data();
    }
    match st.save() {
        // The reset dropped the held removals, so nothing waits on the protection of
        // their journaled text any more (only once the reset is persisted: a state that
        // could not be saved still lists them).
        Ok(()) if reset => st.release_dropped_held_removals(ctx.journal),
        Ok(()) => {}
        Err(e) => warn!(error = %e, "bind: could not persist the cleared bind record"),
    }
}

/// Whether the person status `bind_identity` reported allows lifting a removal. Only
/// an explicit `active` (or none, which the function sends for an active person) does;
/// anything else keeps the marker.
fn lifts_removal(status: Option<&str>) -> bool {
    status == Some("active")
}

/// Bind `ctx.db_id` to `workspace` with the person's own session `jwt`: discovery,
/// local bind, `bind_identity`, outcome handling. On a failing outcome (or any
/// error after the local bind) the database is unbound again, except when
/// `bind_identity` gives no answer at all for a database that was already bound to
/// this workspace: that binding stays as it was. Nothing is pushed.
///
/// `person_hint` is the `person_node_id` a `BindTenant` caller named; it must agree
/// with discovery (members) or be a local person (the owner).
pub(crate) async fn bind_workspace(
    ctx: &BindContext<'_>,
    jwt: &str,
    workspace: &str,
    person_hint: Option<&str>,
) -> anyhow::Result<BindResult> {
    let http = nodespace_sync::device_registry::workspace_client_builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .context("http client")?;
    let rows = fetch_my_tenant_memberships(&http, ctx.base_url, ctx.anon_key, jwt)
        .await
        .context("workspace discovery")?;
    let row = pick_row(&rows, workspace)?;
    // A removal whose wipe was cut short is finished before anything is bound again:
    // the bind below must not strand leftovers or run on a half-wiped database.
    super::status::complete_pending_wipe(ctx.ns, ctx.sync_state, ctx.journal)
        .await
        .context("finish the removal wipe before binding again")?;
    // A finished removal is lifted only by a bind the cloud accepts as active (below).
    // The data is gone from this device, so the first sync is confirmed again.
    let was_removed = ctx.sync_state.lock().await.workspace_terminal()
        == Some(nodespace_sync::state::WorkspaceTerminal::Removed);

    let plan = plan(ctx, row, person_hint).await?;
    let uid = jwt_subject(jwt).ok_or_else(|| anyhow!("the session token carries no user id"))?;

    // Consent belongs to one account on one workspace: a database that was not
    // bound to this workspace by this same account has not confirmed its first sync
    // here, whatever an earlier binding recorded. The account is the binding's, not
    // the session's: a plain sign-out ends the session and keeps the binding, so the
    // same account signing in again to the same workspace keeps its consent. An
    // unbind, a removal, another account or another workspace asks again.
    // The landing collection it carries, kept when a failed bind leaves the binding as it was.
    let prior_collection = match crate::sync_settings::get_bound_tenant(ctx.ns).await {
        Ok(Some((bound, collection))) if bound == workspace => Some(collection),
        _ => None,
    };
    let bound_here = prior_collection.is_some();
    let same_account = ctx.sync_state.lock().await.account_uid() == Some(uid.as_str());
    if was_removed || !(bound_here && same_account) {
        // A database created by this sign-in has nothing to confirm; any other starts unconfirmed.
        crate::sync_settings::set_sync_enabled(ctx.ns, ctx.fresh_database)
            .await
            .map_err(|e| anyhow!("reset sync consent: {e}"))?;
    }
    // The local bind: the named workspace, no landing collection, no consent.
    super::write_tenant_binding(ctx.manager, ctx.db_id, workspace, "", false)
        .await
        .with_context(|| format!("bind workspace {workspace}"))?;

    let result = match call_bind_identity(
        &http,
        ctx.base_url,
        ctx.anon_key,
        workspace,
        jwt,
        &plan.person,
        plan.fields.as_ref(),
    )
    .await
    {
        Ok(r) => r,
        Err(e) => {
            // No answer from the cloud (transport error, any non-2xx reply, an unreadable one) proves
            // nothing about the person's access. A database that already carried this
            // workspace keeps its binding: unbinding it would send the next sign-in to a
            // new, duplicate database while this one holds the person's unsynced notes.
            // A database bound by this attempt is unbound again.
            if let Some(collection) = &prior_collection {
                warn!(workspace, error = %e, "bind: no answer from bind_identity, the database keeps its binding");
                // The local bind above cleared the landing collection: put it back.
                if let Err(restore) = super::write_tenant_binding(
                    ctx.manager,
                    ctx.db_id,
                    workspace,
                    collection,
                    false,
                )
                .await
                {
                    warn!(error = %restore, "bind: could not restore the landing collection");
                }
            } else {
                roll_back(ctx).await;
            }
            return Err(e);
        }
    };
    if let Some(text) = result.outcome.failure_text() {
        info!(workspace, outcome = ?result.outcome, "bind: refused, unbinding");
        roll_back(ctx).await;
        return Ok(BindResult::Failed {
            outcome: result.outcome,
            text,
        });
    }

    // Success: record the bound person and the connected state. The person id lives
    // in the daemon's sync state.
    // The recorded seed outlives an unbind, but one whose row is gone withholds nothing
    // and would keep the freshly planned seed from being recorded. A read that fails
    // leaves it alone.
    let recorded_seed = ctx
        .sync_state
        .lock()
        .await
        .local_seed_person_id()
        .map(str::to_string);
    let recorded_seed_gone = match &recorded_seed {
        Some(id) => matches!(ctx.ns.get_node(id).await, Ok(None)),
        None => false,
    };
    // A member's new database holds core's seeded roots, created by this build. The
    // workspace's copies replace them on the first pull and the member never sends
    // them (ADR-106): they count as already synced, at the version they hold.
    let seeded_baseline: Vec<(String, u64, String)> =
        if ctx.fresh_database && plan.owner_version.is_none() {
            match ctx
                .ns
                .query_nodes(nodespace_sync::built_in_policy::every_local_node())
                .await
            {
                Ok(all) => all
                    .into_iter()
                    .filter(nodespace_sync::built_in_policy::is_seed_root)
                    .map(|n| {
                        let fingerprint = nodespace_sync::merge::fingerprint_of_node(&n);
                        (n.id, n.version.max(0) as u64, fingerprint)
                    })
                    .collect(),
                Err(e) => {
                    roll_back(ctx).await;
                    return Err(anyhow!("read the seeded roots of the new database: {e}"));
                }
            }
        } else {
            Vec::new()
        };
    let saved = {
        let mut st = ctx.sync_state.lock().await;
        for (id, version, fingerprint) in &seeded_baseline {
            st.mark_synced(id, *version);
            st.confirm_local(id, *version);
            // The row's content at bind is the base: while the member has not edited it,
            // the workspace's copy replaces it on the first pull (roots only).
            st.record_synced_content(id, fingerprint.clone(), *version);
        }
        // Until a pull lands the workspace's copy nothing points at these roots: the
        // cloud may not hold one (a root this build ships and the owner's did not).
        st.hold_unconfirmed_roots(seeded_baseline.iter().map(|(id, _, _)| id));
        if recorded_seed_gone && st.local_seed_person_id() == recorded_seed.as_deref() {
            st.clear_local_seed();
        }
        st.set_bound_person_id(&plan.person, &uid);
        let prior_removal_at = st.removal_at();
        // Only the account the removal was applied to can be re-admitted from it,
        // whether or not it signed out in between (the account survives a sign-out).
        let lifted = was_removed && same_account && lifts_removal(result.status.as_deref());
        if lifted {
            // The cloud takes this person as active again: the removal is over. The
            // gate still reads the person's row before any session runs, so a person
            // who is removed again is wiped again rather than resumed.
            st.clear_workspace_terminal();
        }
        if plan.owner_version.is_some() {
            // The owner binds their own first person: no seed survives from an earlier
            // member bind of this database, or that person would be withheld.
            st.clear_local_seed();
        }
        st.set_bind_record(&plan.workspace_name, plan.local_seed.as_deref());
        if let (Some(version), Outcome::Bound) = (plan.owner_version, result.outcome) {
            // `bind_identity` created the owner's person in the workspace at this
            // version, so the sweep has nothing to send for it.
            st.mark_synced(&plan.person, version.max(0) as u64);
        }
        let r = st.save();
        if r.is_err() && lifted {
            st.set_workspace_terminal(nodespace_sync::state::WorkspaceTerminal::Removed);
            st.restore_removal_at(prior_removal_at);
        }
        r
    };
    if let Err(e) = saved {
        // Without the record the member's seeded person would not stay protected.
        roll_back(ctx).await;
        return Err(anyhow!("persist the bind record: {e}"));
    }
    if let Err(e) =
        crate::sync_settings::set_auth_status(ctx.ns, crate::sync_settings::AUTH_CONNECTED).await
    {
        roll_back(ctx).await;
        return Err(anyhow!("record auth_status: {e}"));
    }
    info!(workspace, outcome = ?result.outcome, "bind: identity bound");
    Ok(BindResult::Bound(Bound {
        outcome: result.outcome,
        person_node_id: plan.person,
        workspace_name: plan.workspace_name,
        role: result.role,
        status: result.status,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cloud_sync::fake_postgrest::FakePostgrest;
    use nodespace_core::NodeFilter;
    use nodespace_core::SqliteStore;

    #[test]
    fn the_failure_texts_are_exact_and_only_failures_have_one() {
        assert_eq!(
            Outcome::UidConflict.failure_text(),
            Some("This account is already linked to another person in this workspace.")
        );
        assert_eq!(
            Outcome::PersonConflict.failure_text(),
            Some("This person is already linked to another account.")
        );
        assert_eq!(
            Outcome::Refused.failure_text(),
            Some("This account cannot join this workspace. Contact your admin or owner.")
        );
        for ok in [Outcome::Bound, Outcome::AlreadyBound, Outcome::Readmitted] {
            assert_eq!(ok.failure_text(), None, "{ok:?} proceeds");
        }
    }

    #[test]
    fn every_outcome_the_database_can_return_parses_and_nothing_else_does() {
        for (name, outcome) in [
            ("bound", Outcome::Bound),
            ("already_bound", Outcome::AlreadyBound),
            ("readmitted", Outcome::Readmitted),
            ("uid_conflict", Outcome::UidConflict),
            ("person_conflict", Outcome::PersonConflict),
            ("refused", Outcome::Refused),
        ] {
            assert_eq!(Outcome::parse(name), Some(outcome));
        }
        for unknown in ["pending", "Bound", "", "ok"] {
            assert_eq!(Outcome::parse(unknown), None, "{unknown:?}");
        }
    }

    #[test]
    fn the_result_body_is_decoded_and_a_bad_one_is_an_error() {
        let r = parse_bind_identity_body(
            r#"{"outcome":"bound","person_node_id":"p","status":"suspended","role":"member"}"#,
        )
        .unwrap();
        assert_eq!(r.outcome, Outcome::Bound);
        assert_eq!(r.status.as_deref(), Some("suspended"));
        assert_eq!(r.role.as_deref(), Some("member"));
        for bad in [
            "",
            "[]",
            "{}",
            r#"{"outcome":"pending"}"#,
            r#"{"outcome":3}"#,
        ] {
            assert!(parse_bind_identity_body(bad).is_err(), "{bad:?}");
        }
    }

    #[tokio::test]
    async fn bind_identity_is_called_in_the_workspace_schema_with_the_callers_session() {
        let pg = FakePostgrest::start().await;
        pg.rpc("bind_identity", "200 OK", r#"{"outcome":"already_bound"}"#);
        let http = reqwest::Client::new();

        let member = call_bind_identity(&http, &pg.url, "anon-k", "tenant_x", "jwt-1", "p-1", None)
            .await
            .unwrap();
        assert_eq!(member.outcome, Outcome::AlreadyBound);
        let fields = json!({"node_type": "person", "version": 2});
        call_bind_identity(
            &http,
            &pg.url,
            "anon-k",
            "tenant_x",
            "jwt-1",
            "p-2",
            Some(&fields),
        )
        .await
        .unwrap();

        let calls = pg.rpc_calls("bind_identity");
        assert_eq!(calls.len(), 2);
        // A member's call carries p_person alone: the key itself is absent.
        assert_eq!(calls[0].json(), json!({"p_person": "p-1"}));
        assert!(calls[0].json().get("p_person_fields").is_none());
        // The owner's first bind adds the fields.
        assert_eq!(
            calls[1].json(),
            json!({"p_person": "p-2", "p_person_fields": fields})
        );
        for c in &calls {
            assert_eq!(c.header("content-profile"), Some("tenant_x"));
            assert_eq!(c.header("authorization"), Some("Bearer jwt-1"));
            assert_eq!(c.header("apikey"), Some("anon-k"));
        }
    }

    #[tokio::test]
    async fn a_rejected_bind_identity_call_is_an_error() {
        let pg = FakePostgrest::start().await;
        pg.rpc("bind_identity", "403 Forbidden", r#"{"message":"no"}"#);
        let err = call_bind_identity(
            &reqwest::Client::new(),
            &pg.url,
            "k",
            "tenant_x",
            "j",
            "p",
            None,
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("403"), "{err}");
    }

    async fn test_ns(dir: &std::path::Path) -> Arc<NodeService> {
        let mut store = Arc::new(SqliteStore::new(dir.join("db")).await.unwrap());
        Arc::new(NodeService::new(&mut store).await.unwrap())
    }

    async fn note(ns: &Arc<NodeService>, text: &str) -> String {
        ns.create_node_with_parent(nodespace_core::services::CreateNodeParams {
            id: None,
            node_type: "text".into(),
            content: text.into(),
            parent_id: None,
            position: nodespace_core::services::InsertPositionOwned::End,
            properties: json!({}),
            lifecycle_status: None,
        })
        .await
        .unwrap()
    }

    #[test]
    fn only_a_pushable_id_that_is_not_the_seed_is_counted() {
        assert!(is_pushable("n-1", None));
        assert!(is_pushable("n-1", Some("seed")));
        assert!(!is_pushable("seed", Some("seed")));
        assert!(!is_pushable("", None));
        assert!(!is_pushable(
            nodespace_sync::push::LEGACY_DEFAULT_COLLECTION_ID,
            None
        ));
        assert!(!is_pushable(
            nodespace_sync::device_local::SETTINGS_NODE_ID,
            None
        ));
    }

    #[tokio::test]
    async fn the_count_is_what_the_sweep_would_send() {
        let dir = tempfile::tempdir().unwrap();
        let ns = test_ns(dir.path()).await;
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("s.json")).unwrap(),
        ));
        let base = count_nodes_to_share(&ns, &state).await.unwrap();

        let a = note(&ns, "a").await;
        note(&ns, "b").await;
        assert_eq!(count_nodes_to_share(&ns, &state).await.unwrap(), base + 2);

        // A node already synced at its current version is not shared again.
        let version = ns.get_node(&a).await.unwrap().unwrap().version.max(0) as u64;
        state.lock().await.mark_synced(&a, version);
        assert_eq!(count_nodes_to_share(&ns, &state).await.unwrap(), base + 1);

        // A member's seeded person is never shared.
        let seed = local_person(&ns).await.unwrap().unwrap().id;
        let with_seed = count_nodes_to_share(&ns, &state).await.unwrap();
        state.lock().await.set_bind_record("Acme", Some(&seed));
        assert_eq!(
            count_nodes_to_share(&ns, &state).await.unwrap(),
            with_seed - 1
        );
    }

    /// An archived note is shared like any other (archiving crosses devices), so the
    /// number the person confirms includes it.
    #[tokio::test]
    async fn the_count_includes_an_archived_note() {
        let dir = tempfile::tempdir().unwrap();
        let ns = test_ns(dir.path()).await;
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("s.json")).unwrap(),
        ));
        let base = count_nodes_to_share(&ns, &state).await.unwrap();
        ns.create_node_with_parent(nodespace_core::services::CreateNodeParams {
            id: None,
            node_type: "text".into(),
            content: "archived".into(),
            parent_id: None,
            position: nodespace_core::services::InsertPositionOwned::End,
            properties: json!({}),
            lifecycle_status: Some("archived".into()),
        })
        .await
        .unwrap();
        assert_eq!(count_nodes_to_share(&ns, &state).await.unwrap(), base + 1);
    }

    /// A built-in item the way core seeds one: a root carrying `_seed`, with an
    /// unmarked text child beneath it.
    async fn seeded_item(ns: &Arc<NodeService>, node_type: &str) -> (String, String) {
        let root = ns
            .create_node_with_parent(nodespace_core::services::CreateNodeParams {
                id: None,
                node_type: node_type.into(),
                content: format!("built-in {node_type}"),
                parent_id: None,
                position: nodespace_core::services::InsertPositionOwned::End,
                properties: json!({"_seed": {"key": "k", "config_version": "v"}}),
                lifecycle_status: None,
            })
            .await
            .unwrap();
        let child = ns
            .create_node_with_parent(nodespace_core::services::CreateNodeParams {
                id: None,
                node_type: "text".into(),
                content: "guidance".into(),
                parent_id: Some(root.clone()),
                position: nodespace_core::services::InsertPositionOwned::End,
                properties: json!({}),
                lifecycle_status: None,
            })
            .await
            .unwrap();
        (root, child)
    }

    /// How many seeded roots the database holds: they are shared like any node (ADR-106).
    async fn seeded_roots(ns: &Arc<NodeService>) -> u64 {
        ns.query_nodes(NodeFilter::default())
            .await
            .unwrap()
            .iter()
            .filter(|n| nodespace_sync::built_in_policy::is_seed_root(n))
            .count() as u64
    }

    async fn fresh_state(dir: &std::path::Path) -> Arc<Mutex<SyncStateManager>> {
        Arc::new(Mutex::new(
            SyncStateManager::load(dir.join("s.json")).unwrap(),
        ))
    }

    #[test]
    fn a_built_in_root_carries_the_seed_marker_or_is_a_core_schema() {
        use nodespace_sync::built_in_policy::is_built_in_root;
        let seeded = Node::new("skill".into(), "s".into(), json!({"_seed": {"key": "k"}}));
        assert!(is_built_in_root(&seeded));
        let core_schema = Node::new("schema".into(), "t".into(), json!({"isCore": true}));
        assert!(is_built_in_root(&core_schema));
        // Anything a person writes, a schema of their own included, is not.
        assert!(!is_built_in_root(&Node::new(
            "text".into(),
            "t".into(),
            json!({})
        )));
        let own_schema = Node::new("schema".into(), "t".into(), json!({"isCore": false}));
        assert!(!is_built_in_root(&own_schema));
        let not_an_object = Node::new("text".into(), "t".into(), json!({"_seed": "x"}));
        assert!(!is_built_in_root(&not_an_object));
    }

    #[test]
    fn a_seeded_root_syncs_and_a_device_only_root_does_not() {
        use nodespace_sync::built_in_policy::{is_device_only_root, is_seed_root};
        let skill = Node::new("skill".into(), "s".into(), json!({"_seed": {"key": "k"}}));
        assert!(is_seed_root(&skill) && !is_device_only_root(&skill));
        // A native tool is seeded too, but is bound to this build's handler.
        let tool = Node::new(
            "tool-native".into(),
            "t".into(),
            json!({"_seed": {"key": "k"}}),
        );
        assert!(is_device_only_root(&tool) && !is_seed_root(&tool));
        let core_schema = Node::new("schema".into(), "t".into(), json!({"isCore": true}));
        assert!(is_device_only_root(&core_schema) && !is_seed_root(&core_schema));
        let erased = Node::new("deleted_person".into(), "d".into(), json!({}));
        assert!(is_device_only_root(&erased));
    }

    #[tokio::test]
    async fn a_database_with_no_content_counts_only_the_person_and_never_core_schemas() {
        let dir = tempfile::tempdir().unwrap();
        let ns = test_ns(dir.path()).await;
        let state = fresh_state(dir.path()).await;
        let all = ns.query_nodes(NodeFilter::default()).await.unwrap();
        let schemas = all.iter().filter(|n| n.node_type == "schema").count();
        assert!(schemas > 10, "core seeds its schemas: {schemas}");
        // The seeded person and core's seeded roots (ADR-106) remain: the settings node never
        // leaves the device and the schemas are device-only.
        let roots = seeded_roots(&ns).await;
        assert!(roots > 0, "core seeds roots too");
        assert_eq!(count_nodes_to_share(&ns, &state).await.unwrap(), 1 + roots);
    }

    /// The body of a seeded root is everything beneath it, grandchildren included; a seeded
    /// root nested under another syncs and so does nothing else of the outer one's body.
    #[tokio::test]
    async fn the_whole_body_of_a_seeded_root_stays_on_the_device_and_a_nested_root_syncs() {
        let dir = tempfile::tempdir().unwrap();
        let ns = test_ns(dir.path()).await;
        let state = fresh_state(dir.path()).await;
        let make = |parent: Option<&str>, props: serde_json::Value| {
            nodespace_core::services::CreateNodeParams {
                id: None,
                node_type: "text".into(),
                content: "x".into(),
                parent_id: parent.map(str::to_string),
                position: nodespace_core::services::InsertPositionOwned::End,
                properties: props,
                lifecycle_status: None,
            }
        };
        let seed = json!({"_seed": {"key": "k", "config_version": "v"}});
        let outer = ns
            .create_node_with_parent(make(None, seed.clone()))
            .await
            .unwrap();
        let child = ns
            .create_node_with_parent(make(Some(&outer), json!({})))
            .await
            .unwrap();
        let grandchild = ns
            .create_node_with_parent(make(Some(&child), json!({})))
            .await
            .unwrap();
        let nested = ns
            .create_node_with_parent(make(Some(&child), seed))
            .await
            .unwrap();
        let nested_body = ns
            .create_node_with_parent(make(Some(&nested), json!({})))
            .await
            .unwrap();
        let all = ns.query_nodes(NodeFilter::default()).await.unwrap();

        let withheld = built_in_node_ids(
            &nodespace_sync::built_in_policy::BuiltInGate::default(),
            &ns,
            &all,
        )
        .await
        .unwrap();
        for id in [&child, &grandchild, &nested_body] {
            assert!(withheld.contains(id), "{id} is body");
        }
        assert!(!withheld.contains(&outer) && !withheld.contains(&nested));

        // The count agrees: the grandchild adds nothing.
        let before = count_nodes_to_share(&ns, &state).await.unwrap();
        ns.create_node_with_parent(make(Some(&grandchild), json!({})))
            .await
            .unwrap();
        assert_eq!(count_nodes_to_share(&ns, &state).await.unwrap(), before);
    }

    #[tokio::test]
    async fn seeded_roots_are_counted_but_their_body_and_device_only_items_are_not() {
        let dir = tempfile::tempdir().unwrap();
        let ns = test_ns(dir.path()).await;
        let state = fresh_state(dir.path()).await;
        let base = count_nodes_to_share(&ns, &state).await.unwrap();
        let roots_before = seeded_roots(&ns).await;

        // Core's real seeded plays, and a seeded root with text beneath it.
        nodespace_core::playbook::core_plays::seed_core_plays(&ns)
            .await
            .unwrap();
        let (root, child) = seeded_item(&ns, "text").await;
        let all = ns.query_nodes(NodeFilter::default()).await.unwrap();
        let plays = all.iter().filter(|n| n.node_type == "play").count();
        assert!(plays > 0, "core seeded its plays");
        assert!(all.len() > 20, "seeded content is in the database");
        // Every seeded root is shared (ADR-106); the text beneath one is not, and neither
        // are core's schemas.
        let seeded_roots = seeded_roots(&ns).await - roots_before;
        assert!(seeded_roots > 0, "the plays and the item are roots");
        assert_eq!(
            count_nodes_to_share(&ns, &state).await.unwrap(),
            base + seeded_roots,
            "seeded roots add to the count, their text adds nothing"
        );
        let counted = all.iter().filter(|n| n.id == child).count();
        assert_eq!(counted, 1, "the body exists locally");

        // The person's own nodes of several types all count, even filed beside a
        // seeded item.
        note(&ns, "a note").await;
        for t in ["task", "collection"] {
            ns.create_node(Node::new(t.into(), format!("own {t}"), json!({})))
                .await
                .unwrap();
        }
        ns.create_node(Node::new("person".into(), String::new(), json!({})))
            .await
            .unwrap();
        assert_eq!(
            count_nodes_to_share(&ns, &state).await.unwrap(),
            base + seeded_roots + 4
        );
        assert!(ns.get_node(&root).await.unwrap().is_some());
    }

    /// A contact (a person node nobody bound) uploads like any other node, so the
    /// confirmed number includes it. This pins the count only; that the sweep really
    /// sends the contact is `push_sweep_uploads_a_contact_as_a_plain_row_and_reports_a_refusal_once`.
    #[tokio::test]
    async fn a_contact_is_counted_because_it_uploads() {
        let dir = tempfile::tempdir().unwrap();
        let ns = test_ns(dir.path()).await;
        let state = fresh_state(dir.path()).await;
        let seed = local_person(&ns).await.unwrap().unwrap().id;
        state.lock().await.set_bind_record("Acme", Some(&seed));
        let before = count_nodes_to_share(&ns, &state).await.unwrap();
        ns.create_node(Node::new("person".into(), String::new(), json!({})))
            .await
            .unwrap();
        assert_eq!(count_nodes_to_share(&ns, &state).await.unwrap(), before + 1);
    }

    #[tokio::test]
    async fn a_member_seeded_person_and_a_readmission_are_counted_on_top_of_the_exclusion() {
        let dir = tempfile::tempdir().unwrap();
        let ns = test_ns(dir.path()).await;
        let state = fresh_state(dir.path()).await;
        seeded_item(&ns, "text").await;
        let roots = seeded_roots(&ns).await;
        let a = note(&ns, "a").await;
        note(&ns, "b").await;
        let seed = local_person(&ns).await.unwrap().unwrap().id;
        state.lock().await.set_bind_record("Acme", Some(&seed));
        // Member: the seeded person is out, so the two notes and the seeded roots remain.
        assert_eq!(count_nodes_to_share(&ns, &state).await.unwrap(), 2 + roots);

        // Readmission: the notes the device already synced are not counted again, and a
        // seeded item's body still is not.
        let version = ns.get_node(&a).await.unwrap().unwrap().version.max(0) as u64;
        state.lock().await.mark_synced(&a, version);
        assert_eq!(count_nodes_to_share(&ns, &state).await.unwrap(), 1 + roots);
    }

    /// The number the person confirms is what the sweep would send: an AI chat, its
    /// messages and a note filed under it are not counted, because they are not shared
    /// (ADR-085 §3). Turning chat sync on counts them.
    #[tokio::test]
    async fn the_count_leaves_out_chats_and_what_is_under_them() {
        use nodespace_core::{CreateNodeParams, InsertPositionOwned};

        let dir = tempfile::tempdir().unwrap();
        let ns = test_ns(dir.path()).await;
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("s.json")).unwrap(),
        ));
        let base = count_nodes_to_share(&ns, &state).await.unwrap();

        let mk = |id: &str, ty: &str, parent: Option<&str>| CreateNodeParams {
            id: Some(id.to_string()),
            node_type: ty.to_string(),
            content: "x".to_string(),
            parent_id: parent.map(str::to_string),
            position: InsertPositionOwned::End,
            properties: if ty == "ai-chat-native" {
                json!({ "agent": "nodespace" })
            } else {
                json!({})
            },
            lifecycle_status: None,
        };
        let chat = "cccccccc-0000-0000-0000-000000000001";
        ns.create_node_with_parent(mk(chat, "ai-chat-native", None))
            .await
            .unwrap();
        ns.create_node_with_parent(mk(
            "cccccccc-0000-0000-0000-000000000002",
            "ai-chat-message",
            Some(chat),
        ))
        .await
        .unwrap();
        ns.create_node_with_parent(mk(
            "cccccccc-0000-0000-0000-000000000003",
            "text",
            Some(chat),
        ))
        .await
        .unwrap();
        ns.create_node_with_parent(mk("bbbbbbbb-0000-0000-0000-000000000001", "text", None))
            .await
            .unwrap();

        assert_eq!(
            count_nodes_to_share(&ns, &state).await.unwrap(),
            base + 1,
            "only the ordinary note is shared"
        );
        state.lock().await.set_sync_ai_chats(true);
        state
            .lock()
            .await
            .chat_sync_setting()
            .set_private_collection(Some("eeeeeeee-0000-0000-0000-00000000000a"));
        assert_eq!(
            count_nodes_to_share(&ns, &state).await.unwrap(),
            base + 1,
            "on, but no chat was created here (they are not recorded): still not shared"
        );
        {
            let st = state.lock().await;
            let cell = st.chat_sync_setting();
            for id in [
                chat,
                "cccccccc-0000-0000-0000-000000000002",
                "cccccccc-0000-0000-0000-000000000003",
            ] {
                cell.record_created_here(id);
            }
        }
        assert!(
            count_nodes_to_share(&ns, &state).await.unwrap() >= base + 3,
            "with chat sync on the chat and the note under it are shared too"
        );
    }

    #[tokio::test]
    async fn the_local_person_is_the_seeded_one_and_its_fields_are_its_row() {
        let dir = tempfile::tempdir().unwrap();
        let ns = test_ns(dir.path()).await;
        let seeded = local_person(&ns).await.unwrap().expect("seeded");
        // A person created later here never displaces the seeded one.
        let later = nodespace_core::Node::new("person".into(), String::new(), json!({}));
        ns.create_node(later).await.unwrap();
        // Nor does a colleague's person pulled from the workspace, which keeps the
        // creation time it has there, long before this database was seeded.
        let mut colleague = nodespace_core::Node::new_with_id(
            "00000000-0000-4000-8000-00000000abcd".into(),
            "person".into(),
            String::new(),
            json!({}),
        );
        colleague.created_at = "2026-01-01T00:00:00Z".parse().unwrap();
        colleague.modified_at = colleague.created_at;
        nodespace_sync::echo::replicated_apply_service(&ns)
            .create_node(colleague.clone())
            .await
            .unwrap();
        let pulled = ns.get_node(&colleague.id).await.unwrap().unwrap();
        assert!(pulled.created_at < seeded.created_at, "{pulled:?}");
        assert_eq!(local_person(&ns).await.unwrap().unwrap().id, seeded.id);

        let f = owner_person_fields(&seeded);
        assert_eq!(f["node_type"], "person");
        assert_eq!(f["version"], seeded.version);
        assert_eq!(f["properties"], seeded.properties);
        assert_eq!(f["lifecycle_status"], seeded.lifecycle_status.as_str());
        assert_eq!(f["created_at"], seeded.created_at.to_rfc3339());
        assert_eq!(f["modified_at"], seeded.modified_at.to_rfc3339());
        assert!(f.get("id").is_none(), "the id travels as p_person");
    }

    #[tokio::test]
    async fn discovery_tells_the_owners_first_bind_from_everyone_else_and_fails_closed_on_an_unknown_source(
    ) {
        let kind = |source: serde_json::Value| async move {
            let pg = FakePostgrest::start().await;
            pg.rpc(
                "my_tenant_memberships",
                "200 OK",
                &json!([{"tenant": "tenant_x", "display_name": "X", "person_node_id": "p",
                         "role": "member", "status": "active", "source": source}])
                .to_string(),
            );
            discover_workspace_kind(&pg.url, "anon", "jwt", "tenant_x").await
        };
        assert!(kind(json!("owner")).await.unwrap().owner_first_bind);
        for joining in ["entry", "bound"] {
            assert!(
                !kind(json!(joining)).await.unwrap().owner_first_bind,
                "{joining}"
            );
        }
        for unknown in [json!("admin"), json!(""), json!(null)] {
            assert!(kind(unknown.clone()).await.is_err(), "{unknown}");
        }
        // A workspace discovery does not offer is not bound.
        let pg = FakePostgrest::start().await;
        pg.rpc("my_tenant_memberships", "200 OK", "[]");
        assert!(discover_workspace_kind(&pg.url, "anon", "jwt", "tenant_x")
            .await
            .is_err());
    }
}
