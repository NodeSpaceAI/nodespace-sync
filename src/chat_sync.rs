//! The cloud half of the "Sync AI chats" setting and the local bookkeeping around it
//! (ADR-085 §2, §4, §5).
//!
//! - [`PreferenceClient`] reads and writes the member's own `member_sync_preferences`
//!   row. The cloud row is the source of truth; the daemon never trusts a cached copy to
//!   let a chat leave the device. A row that cannot be read is an error, and the caller
//!   treats an error as "chat sync is off" (fail-closed).
//! - [`ensure_private_collection`] creates the member's private collection in the
//!   cloud, or finds it. Its id is derived from the member's person node, so two devices
//!   of one member converge on one collection without coordinating.
//! - [`fetch_chat_rows`] reads every chat row (and the edges and children under them)
//!   the member can see, without a cursor, for the switch from off to on.
//! - [`record_local_chats`], [`uploadable_chats`] and [`lift_chats_to_root`] keep the
//!   record of chats created in this database and prepare the first upload.
//!
//! None of the network calls here is a push path of the chat gate: they carry no chat
//! content (the preference row, a collection node) or only read.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use nodespace_core::services::InsertPosition;
use nodespace_core::{Node, NodeFilter, NodeService};
use serde_json::{json, Value};
use tokio::sync::Mutex;

use crate::chat_policy::{chat_family_types, is_chat_family_type, AI_CHAT_MESSAGE};
use crate::postgrest_filter::in_filter;
use crate::pull::replay::{replay_nodes_by_ids, NODE_SELECT, REL_SELECT};
use crate::pull::supabase::{RemoteApply, SupabaseNode, SupabaseRelationship};
use crate::push::postgrest::{PostgrestWriter, WriteOutcome, SQLSTATE_UNIQUE_VIOLATION};
use crate::state::SyncStateManager;

/// Bound on every request of this module.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Rows per page when listing the chat rows.
const PAGE: usize = 500;

/// Chat ids per relationship query, so the URL stays well under server limits.
const REL_ID_CHUNK: usize = 50;

/// Namespace of the private collection ids (UUIDv5 of the owner's person node id).
const PRIVATE_COLLECTION_NAMESPACE: uuid::Uuid =
    uuid::Uuid::from_u128(0x6c2f_41a9_5d3e_4b7a_9a52_0e17_c3d8_f604);

/// Why a preference could not be read or written.
#[derive(Debug)]
pub enum PreferenceError {
    /// The request did not complete (offline, timeout, TLS).
    Transport(String),
    /// The cloud answered with an error status.
    Status { status: u16, body: String },
    /// The answer was not a preference row.
    Malformed(String),
}

impl std::fmt::Display for PreferenceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Transport(e) => write!(f, "the preference could not be reached: {e}"),
            Self::Status { status, body } => {
                write!(
                    f,
                    "the cloud refused the preference (HTTP {status}): {body}"
                )
            }
            Self::Malformed(e) => {
                write!(f, "the cloud's preference answer was not understood: {e}")
            }
        }
    }
}

impl std::error::Error for PreferenceError {}

/// Reads and writes the member's `member_sync_preferences` row as the member (their
/// own JWT; the row-level rules allow nothing else).
#[derive(Clone)]
pub struct PreferenceClient {
    http: reqwest::Client,
    base_url: String,
    anon_key: String,
    schema: String,
}

impl PreferenceClient {
    pub fn new(base_url: &str, anon_key: &str, schema: &str) -> Result<Self, PreferenceError> {
        let http = reqwest::Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(|e| PreferenceError::Transport(e.to_string()))?;
        Ok(Self {
            http,
            base_url: base_url.trim_end_matches('/').to_string(),
            anon_key: anon_key.to_string(),
            schema: schema.to_string(),
        })
    }

    fn table(&self) -> String {
        format!("{}/rest/v1/member_sync_preferences", self.base_url)
    }

    /// The member's "Sync AI chats" value. A missing row is `Ok(false)` (the default,
    /// off). Anything that is not a clear answer is an error: the caller must treat it
    /// as off.
    pub async fn read(&self, jwt: &str, uid: &str) -> Result<bool, PreferenceError> {
        let resp = self
            .http
            .get(self.table())
            .query(&[
                ("supabase_uid", format!("eq.{uid}")),
                ("select", "sync_ai_chats".to_string()),
            ])
            .header("apikey", &self.anon_key)
            .header("Authorization", format!("Bearer {jwt}"))
            .header("Accept-Profile", &self.schema)
            .send()
            .await
            .map_err(|e| PreferenceError::Transport(e.to_string()))?;
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        parse_read(status, &body)
    }

    /// Set the member's value (insert or update their own row). The cloud refuses it
    /// for an identity that is not active; the error is the cloud's answer.
    pub async fn write(&self, jwt: &str, uid: &str, on: bool) -> Result<(), PreferenceError> {
        let resp = self
            .http
            .post(self.table())
            .header("apikey", &self.anon_key)
            .header("Authorization", format!("Bearer {jwt}"))
            .header("Content-Profile", &self.schema)
            .header("Prefer", "resolution=merge-duplicates,return=minimal")
            .json(&json!({
                "supabase_uid": uid,
                "sync_ai_chats": on,
                "modified_at": chrono::Utc::now(),
            }))
            .send()
            .await
            .map_err(|e| PreferenceError::Transport(e.to_string()))?;
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        if (200..300).contains(&status) {
            Ok(())
        } else {
            Err(PreferenceError::Status { status, body })
        }
    }
}

/// The author and owner of a collection row, as the cloud holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CollectionRow {
    pub node_type: Option<String>,
    pub version: Option<i64>,
    pub created_by: Option<String>,
    pub is_deleted: bool,
    pub owner_person_id: Option<String>,
}

impl PreferenceClient {
    /// The collection row `id`, when the member can read it. Used to accept an existing
    /// private collection only when the member authored it: the cloud's chat rule requires
    /// the collection's author to be its owner.
    pub async fn collection_row(
        &self,
        jwt: &str,
        id: &str,
    ) -> Result<Option<CollectionRow>, PreferenceError> {
        let resp = self
            .http
            .get(format!("{}/rest/v1/nodes", self.base_url))
            .query(&[
                ("id", format!("eq.{id}")),
                (
                    "select",
                    "node_type,version,created_by,is_deleted,properties".to_string(),
                ),
            ])
            .header("apikey", &self.anon_key)
            .header("Authorization", format!("Bearer {jwt}"))
            .header("Accept-Profile", &self.schema)
            .send()
            .await
            .map_err(|e| PreferenceError::Transport(e.to_string()))?;
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        if !(200..300).contains(&status) {
            return Err(PreferenceError::Status { status, body });
        }
        let rows: Vec<Value> =
            serde_json::from_str(&body).map_err(|e| PreferenceError::Malformed(e.to_string()))?;
        Ok(rows.first().map(|r| CollectionRow {
            node_type: r
                .get("node_type")
                .and_then(Value::as_str)
                .map(str::to_string),
            version: r.get("version").and_then(Value::as_i64),
            created_by: r
                .get("created_by")
                .and_then(Value::as_str)
                .map(str::to_string),
            is_deleted: r
                .get("is_deleted")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            // The owner as the workspace holds it: the state field of the `collection`
            // bucket (a workspace that reads the shape a device holds), or the field of
            // the legacy `sync-collection` bucket. A row never names both at once: the
            // workspace refuses a legacy-shaped write once it reads the other shape.
            owner_person_id: r
                .pointer("/properties/collection/owner_person_id")
                .or_else(|| r.pointer("/properties/sync-collection/owner_person_id"))
                .and_then(Value::as_str)
                .map(str::to_string),
        }))
    }
}

/// Decode the GET answer: no row is off; one row with a boolean is that value; anything
/// else is an error (never a guess).
pub fn parse_read(status: u16, body: &str) -> Result<bool, PreferenceError> {
    if !(200..300).contains(&status) {
        return Err(PreferenceError::Status {
            status,
            body: body.to_string(),
        });
    }
    let rows: Vec<Value> =
        serde_json::from_str(body).map_err(|e| PreferenceError::Malformed(e.to_string()))?;
    match rows.as_slice() {
        [] => Ok(false),
        [row] => row
            .get("sync_ai_chats")
            .and_then(Value::as_bool)
            .ok_or_else(|| PreferenceError::Malformed("sync_ai_chats is not a boolean".into())),
        _ => Err(PreferenceError::Malformed(
            "more than one preference row".into(),
        )),
    }
}

/// The id of the private collection of the member whose person node is `person_node_id`.
pub fn private_collection_id(person_node_id: &str) -> String {
    uuid::Uuid::new_v5(
        &PRIVATE_COLLECTION_NAMESPACE,
        format!("private-collection:{person_node_id}").as_bytes(),
    )
    .to_string()
}

/// The collection node row for `owner_name`'s private collection: a `sync-collection`
/// naming its owner. The owner is what makes it private (the cloud restricts a
/// collection that has one) and what the cloud's chat rule reads.
///
/// The cloud reads `properties.sync-collection.owner_person_id` on a node whose type is
/// `collection` or `sync-collection` (`is_collection_type`); the legacy
/// `restrictedToMembers` flag drives nothing there. A workspace that has not applied that
/// schema (the capability probe is absent or unreachable, level 0) reads the flag instead,
/// so a row carrying only the owner would be open to every member there.
/// [`ensure_private_collection`] therefore never creates the row below
/// [`crate::typed_wire::REQUIRED_LEVEL`].
pub fn private_collection_row(person_node_id: &str, owner_name: &str) -> Value {
    let name = owner_name.trim();
    let content = if name.is_empty() {
        "Private Collection".to_string()
    } else {
        format!("{name}'s Private Collection")
    };
    json!({
        "id": private_collection_id(person_node_id),
        "node_type": crate::node_kinds::WIRE_SYNC_COLLECTION,
        "content": content,
        "properties": {
            "sync-collection": { "owner_person_id": person_node_id },
        },
        "version": 1,
    })
}

/// Create the member's private collection in the cloud, or find it, and return its id.
///
/// It is a plain row insert; the cloud's `auto_admin_on_restrict` trigger makes the
/// inserting member the collection's admin in the same statement. An existing row (this member's other device made it first) is
/// accepted when it is live; a tombstoned one is an error (nothing here resurrects it).
pub async fn ensure_private_collection(
    writer: &PostgrestWriter,
    reader: &PreferenceClient,
    jwt: &str,
    uid: &str,
    person_node_id: &str,
    owner_name: &str,
) -> Result<String> {
    // Fail closed: below the required level the cloud may not read the owner field, and
    // the collection would be open to all members. The caller retries once a probe
    // has answered.
    if !writer.typed_wire().is_typed() {
        bail!(
            "the workspace has not reported that it restricts private collections; \
             the private collection is not created yet"
        );
    }
    let row = private_collection_row(person_node_id, owner_name);
    let id = private_collection_id(person_node_id);
    // A plain row insert, not the atomic insert-into-a-collection (which files a node into
    // a collection): the cloud's own trigger makes the author the admin of this one.
    let existing = match writer.insert_node(jwt, &row, 1).await {
        Ok(WriteOutcome::Applied { .. }) => false,
        Ok(WriteOutcome::NotApplied) => {
            bail!("the workspace refused to create the private collection")
        }
        Err(e) if e.to_string().contains(SQLSTATE_UNIQUE_VIOLATION) => true,
        Err(e) => return Err(e),
    };
    if existing {
        verify_private_collection(writer, reader, jwt, uid, person_node_id).await?;
    }
    Ok(id)
}

/// Check the member's existing private collection and repair its type.
///
/// Accepted only if this member authored it, it names this person and it is live. The
/// cloud's chat rule requires the author to be the owner; a row under this id written by
/// someone else is never used. The cloud treats a row as a private collection only when
/// it is of the collection family, so a row of another type naming this owner is retyped
/// in place (optimistic write on the version read).
pub async fn verify_private_collection(
    writer: &PostgrestWriter,
    reader: &PreferenceClient,
    jwt: &str,
    uid: &str,
    person_node_id: &str,
) -> Result<()> {
    let id = private_collection_id(person_node_id);
    let found = reader
        .collection_row(jwt, &id)
        .await
        .map_err(|e| anyhow!("{e}"))?;
    match found {
        Some(c)
            if !c.is_deleted
                && c.created_by.as_deref() == Some(uid)
                && c.owner_person_id.as_deref() == Some(person_node_id) =>
        {
            let ty = c.node_type.as_deref().unwrap_or_default();
            if ty != crate::node_kinds::COLLECTION && ty != crate::node_kinds::WIRE_SYNC_COLLECTION
            {
                let v = c.version.ok_or_else(|| {
                    anyhow!("the private collection {id} has no readable version")
                })?;
                let patch = json!({ "node_type": crate::node_kinds::WIRE_SYNC_COLLECTION });
                match writer.update_node(jwt, &id, &patch, v, v + 1).await? {
                    WriteOutcome::Applied { .. } => {}
                    WriteOutcome::NotApplied => {
                        bail!("the private collection {id} has the type {ty:?} and could not be repaired")
                    }
                }
            }
            Ok(())
        }
        Some(c) if c.is_deleted => {
            bail!("the private collection {id} was deleted in the workspace")
        }
        Some(_) => {
            bail!("the collection {id} was not authored by this member or names another owner")
        }
        None => bail!("the private collection {id} exists but cannot be read"),
    }
}

/// What [`fetch_chat_rows`] read: the changes to apply, in the order to apply them.
#[derive(Debug, Default)]
pub struct ChatRows {
    /// Chat rows, then the rows filed under them.
    pub nodes: Vec<RemoteApply>,
    /// Edges with a chat at either end.
    pub rels: Vec<RemoteApply>,
}

impl ChatRows {
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty() && self.rels.is_empty()
    }
}

async fn get_json(
    http: &reqwest::Client,
    url: &str,
    anon_key: &str,
    jwt: &str,
    schema: &str,
    query: &[(String, String)],
    what: &str,
) -> Result<String> {
    let resp = http
        .get(url)
        .query(query)
        .header("apikey", anon_key)
        .header("Authorization", format!("Bearer {jwt}"))
        .header("Accept-Profile", schema)
        .send()
        .await
        .with_context(|| format!("GET {what}"))?;
    let status = resp.status().as_u16();
    let body = resp.text().await.unwrap_or_default();
    if !(200..300).contains(&status) {
        bail!("PostgREST {what} failed: HTTP {status}: {body}");
    }
    Ok(body)
}

/// Read every chat row the member can see, with the edges that touch a chat and the
/// rows filed directly under a chat, WITHOUT using the pull cursor (ADR-085 §4: while
/// chat sync was off the pull filter dropped chat changes and the cursor moved past
/// them). The result is applied through the normal pull path.
pub async fn fetch_chat_rows(
    base_url: &str,
    anon_key: &str,
    schema: &str,
    jwt: &str,
) -> Result<ChatRows> {
    let http = reqwest::Client::builder()
        .timeout(REQUEST_TIMEOUT)
        .build()
        .context("http client")?;
    let base = base_url.trim_end_matches('/');
    let nodes_url = format!("{base}/rest/v1/nodes");
    let rels_url = format!("{base}/rest/v1/relationships");

    // 1) Chat rows, paged by id.
    let mut chats: Vec<SupabaseNode> = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let mut q = vec![
            ("node_type".to_string(), "like.ai-chat*".to_string()),
            ("select".to_string(), NODE_SELECT.to_string()),
            ("order".to_string(), "id.asc".to_string()),
            ("limit".to_string(), PAGE.to_string()),
        ];
        if let Some(last) = &after {
            q.push(("id".to_string(), format!("gt.{last}")));
        }
        let body = get_json(&http, &nodes_url, anon_key, jwt, schema, &q, "chat rows").await?;
        let page: Vec<SupabaseNode> = serde_json::from_str(&body).context("decode chat rows")?;
        let full = page.len() == PAGE;
        after = page.last().map(|n| n.id.clone());
        chats.extend(page);
        if !full {
            break;
        }
    }
    // The prefix filter over-fetches (`ai-chatter`); the family test is the same one the
    // gate uses, so a look-alike is held to the same rules.
    chats.retain(|n| is_chat_family_type(&n.node_type));
    let chat_ids: Vec<String> = chats.iter().map(|n| n.id.clone()).collect();

    // 2) Edges with a chat at either end, paged: the server caps a response without
    // saying so, so a short page is the only sign that the list is complete.
    let mut rels: Vec<SupabaseRelationship> = Vec::new();
    let mut seen_edges: HashSet<String> = HashSet::new();
    for chunk in chat_ids.chunks(REL_ID_CHUNK) {
        let list = in_filter(chunk);
        let list = list.trim_start_matches("in.").to_string();
        let mut offset = 0usize;
        loop {
            let q = vec![
                (
                    "or".to_string(),
                    format!("(in_node.in.{list},out_node.in.{list})"),
                ),
                ("select".to_string(), REL_SELECT.to_string()),
                ("order".to_string(), "id.asc".to_string()),
                ("limit".to_string(), PAGE.to_string()),
                ("offset".to_string(), offset.to_string()),
            ];
            let body = get_json(&http, &rels_url, anon_key, jwt, schema, &q, "chat edges").await?;
            let page: Vec<SupabaseRelationship> =
                serde_json::from_str(&body).context("decode chat edges")?;
            let full = page.len() == PAGE;
            offset += page.len();
            for r in page {
                if seen_edges.insert(r.id.clone()) {
                    rels.push(r);
                }
            }
            if !full {
                break;
            }
        }
    }

    // 3) The rows filed directly under a chat that are not chats themselves.
    let chat_set: HashSet<&str> = chat_ids.iter().map(String::as_str).collect();
    let child_ids: Vec<String> = rels
        .iter()
        .filter(|r| r.relationship_type == "has_child" && chat_set.contains(r.in_node.as_str()))
        .filter(|r| !chat_set.contains(r.out_node.as_str()))
        .map(|r| r.out_node.clone())
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    let children = replay_nodes_by_ids(&http, base, anon_key, schema, jwt, &child_ids).await?;

    let mut out = ChatRows::default();
    out.nodes
        .extend(chats.into_iter().map(|node| RemoteApply::NodeUpsert {
            node: Box::new(node),
        }));
    out.nodes.extend(children);
    out.rels.extend(
        rels.into_iter()
            .map(|rel| RemoteApply::RelUpsert { rel: Box::new(rel) }),
    );
    Ok(out)
}

/// Every local node of the chat family, each once, with the rows filed under the chats. A
/// listing of nodes (by type or all) leaves out a native chat's messages, so they are read
/// as the descendants of their chat.
pub async fn chat_family_nodes(ns: &NodeService) -> Result<Vec<Node>> {
    let mut all = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    for t in chat_family_types() {
        let nodes = ns
            .query_nodes(NodeFilter {
                node_type: Some(t),
                // An archived chat is still a chat (archiving crosses devices): leaving
                // it out would also leave out the messages read below its root.
                include_archived: true,
                ..Default::default()
            })
            .await
            .map_err(|e| anyhow!("read local chats: {e}"))?;
        // A query by a base type may also return its subtypes: count each node once.
        all.extend(nodes.into_iter().filter(|n| seen.insert(n.id.clone())));
    }
    let roots: Vec<String> = all
        .iter()
        .filter(|n| n.node_type != AI_CHAT_MESSAGE)
        .map(|n| n.id.clone())
        .collect();
    for id in roots {
        let below = ns
            .get_descendants(&id)
            .await
            .map_err(|e| anyhow!("read the rows under chat {id}: {e}"))?;
        all.extend(below.into_iter().filter(|n| seen.insert(n.id.clone())));
    }
    Ok(all)
}

/// Record, as created in this database, every local chat (and node under one) that has
/// never been exchanged with the cloud: no push and no pull ever marked it. This is the
/// admin's setup (every chat already in the database) and the catch-up for chats created
/// while the sync session was not running. A chat the pull applied carries a sync mark
/// and is never recorded. Returns how many ids were newly recorded.
pub async fn record_local_chats(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
) -> Result<usize> {
    // Held with the pull's apply gate: a chat the pull is applying is marked synced before
    // this looks at it, so it is never taken for one created here.
    let apply_gate = sync_state.lock().await.apply_gate();
    let _applying = apply_gate.lock().await;
    let setting = sync_state.lock().await.chat_sync_setting();
    // The chat roots, and what is under each; a chat the pull applied from the cloud (and
    // everything under it) is left out whatever its sync marks say.
    let mut candidates: Vec<String> = Vec::new();
    for node in chat_family_nodes(ns).await? {
        if node.node_type == AI_CHAT_MESSAGE || !is_chat_family_type(&node.node_type) {
            continue;
        }
        if setting.is_received(&node.id) {
            continue;
        }
        candidates.push(node.id.clone());
        let below = ns
            .get_descendants(&node.id)
            .await
            .map_err(|e| anyhow!("read the rows under chat {}: {e}", node.id))?;
        candidates.extend(
            below
                .into_iter()
                .filter(|n| !setting.is_received(&n.id))
                .map(|n| n.id),
        );
    }
    let st = sync_state.lock().await;
    let mut recorded = 0;
    for id in candidates {
        if st.get_node_state(&id).is_none() && setting.record_created_here(&id) {
            recorded += 1;
        }
    }
    Ok(recorded)
}

/// The chats a first upload would send: chat roots (not messages) recorded as created
/// here and not yet exchanged with the cloud.
pub async fn uploadable_chats(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
) -> Result<Vec<Node>> {
    let chats = chat_family_nodes(ns).await?;
    let st = sync_state.lock().await;
    let setting = st.chat_sync_setting();
    Ok(chats
        .into_iter()
        .filter(|c| is_chat_family_type(&c.node_type) && c.node_type != AI_CHAT_MESSAGE)
        .filter(|c| setting.is_created_here(&c.id) && st.get_node_state(&c.id).is_none())
        .collect())
}

/// Move each of `chats` that sits under another node to the root: only a root may hold
/// a `member_of` edge (ADR-059 §2), and a chat is filed into its private collection by
/// one. Returns how many moved.
pub async fn lift_chats_to_root(ns: &Arc<NodeService>, chats: &[Node]) -> Result<usize> {
    let mut moved = 0;
    for chat in chats {
        let parent = ns
            .get_parent(&chat.id)
            .await
            .map_err(|e| anyhow!("read the parent of chat {}: {e}", chat.id))?;
        if parent.is_some() {
            ns.move_node_unchecked(&chat.id, None, InsertPosition::End)
                .await
                .map_err(|e| anyhow!("move chat {} to the root: {e}", chat.id))?;
            moved += 1;
        }
    }
    Ok(moved)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An archived chat and the message under it are part of the chat family: a scan
    /// that hid the chat would lose both.
    #[tokio::test]
    async fn the_chat_family_includes_an_archived_chat_and_its_messages() {
        use crate::chat_policy::test_support::{local_store, put};
        let (_dir, ns) = local_store().await;
        put(
            &ns,
            "cccccccc-0000-0000-0000-000000000001",
            "ai-chat-native",
            "chat",
            None,
        )
        .await;
        put(
            &ns,
            "cccccccc-0000-0000-0000-000000000002",
            "ai-chat-message",
            "hi",
            Some("cccccccc-0000-0000-0000-000000000001"),
        )
        .await;
        let chat = ns
            .get_node("cccccccc-0000-0000-0000-000000000001")
            .await
            .unwrap()
            .unwrap();
        ns.update_node(
            &chat.id,
            chat.version,
            nodespace_core::NodeUpdate::default().with_lifecycle_status("archived".to_string()),
        )
        .await
        .unwrap();
        let ids: HashSet<String> = chat_family_nodes(&ns)
            .await
            .unwrap()
            .into_iter()
            .map(|n| n.id)
            .collect();
        assert!(ids.contains("cccccccc-0000-0000-0000-000000000001"));
        assert!(ids.contains("cccccccc-0000-0000-0000-000000000002"));
    }

    #[test]
    fn a_missing_row_reads_off_and_a_boolean_reads_as_itself() {
        assert!(!parse_read(200, "[]").unwrap());
        assert!(parse_read(200, r#"[{"sync_ai_chats":true}]"#).unwrap());
        assert!(!parse_read(200, r#"[{"sync_ai_chats":false}]"#).unwrap());
    }

    #[test]
    fn anything_that_is_not_a_clear_answer_is_an_error() {
        for (status, body) in [
            (500, "[]"),
            (401, r#"{"message":"JWT expired"}"#),
            (404, r#"{"code":"PGRST205"}"#),
            (200, "not json"),
            (200, r#"[{"sync_ai_chats":"true"}]"#),
            (200, r#"[{"sync_ai_chats":null}]"#),
            (200, r#"[{"other":1}]"#),
            (200, r#"[{"sync_ai_chats":true},{"sync_ai_chats":true}]"#),
            (200, r#"{"sync_ai_chats":true}"#),
        ] {
            assert!(parse_read(status, body).is_err(), "{status} {body}");
        }
    }

    #[test]
    fn the_private_collection_id_is_stable_per_person_and_differs_between_people() {
        let a = private_collection_id("person-a");
        assert_eq!(a, private_collection_id("person-a"));
        assert_ne!(a, private_collection_id("person-b"));
        assert!(uuid::Uuid::parse_str(&a).is_ok());
    }

    #[test]
    fn private_collection_row_is_sync_collection_with_creators_person() {
        let row = private_collection_row("person-a", "Michael");
        assert_eq!(row["node_type"], "sync-collection");
        assert_eq!(row["content"], "Michael's Private Collection");
        assert!(
            row["properties"].get("collection").is_none(),
            "the legacy restriction flag is not written: {row}"
        );
        assert_eq!(
            row["properties"]["sync-collection"]["owner_person_id"],
            "person-a"
        );
        assert_eq!(row["id"], private_collection_id("person-a"));
        assert_eq!(
            private_collection_row("p", "  ")["content"],
            "Private Collection"
        );
    }
    // ── The cloud calls, against a scripted stand-in ─────────────────────────────

    use crate::chat_policy::test_support::{local_store, put, CHAT, MSG, PAGE};
    use crate::chat_policy::{ChatGate, ChatSyncSetting};
    use crate::echo::EchoGuard;
    use crate::push::postgrest::PostgrestConfig;
    use crate::push::test_server;

    fn node_json(id: &str, ty: &str, seq: i64) -> Value {
        json!({
            "id": id, "node_type": ty, "content": "c", "properties": {},
            "version": 1, "sync_seq": seq, "is_deleted": false
        })
    }

    fn rel_json(id: &str, parent: &str, child: &str, ty: &str, seq: i64) -> Value {
        json!({
            "id": id, "in_node": parent, "out_node": child, "relationship_type": ty,
            "properties": {}, "sync_seq": seq
        })
    }

    /// Every chat row, the look-alike type is dropped, the edges that touch a chat and
    /// the rows filed directly under one are fetched, all without a cursor.
    #[tokio::test]
    async fn the_switch_on_fetch_reads_chats_edges_and_children_without_a_cursor() {
        let script: Arc<test_server::Script> = Arc::new(|_, path| {
            if path.starts_with("/rest/v1/relationships") {
                let rels = json!([
                    rel_json("e1", "chat-1", "msg-1", "has_child", 3),
                    rel_json("e2", "chat-1", "note-1", "has_child", 4),
                    rel_json("e3", "coll-1", "chat-1", "member_of", 5),
                ]);
                (200, rels.to_string())
            } else if path.starts_with("/rest/v1/nodes") && path.contains("node_type=") {
                let rows = json!([
                    node_json("chat-1", "ai-chat-native", 1),
                    node_json("msg-1", "ai-chat-message", 2),
                    node_json("lookalike", "ai-chatter-not-a-chat", 2),
                ]);
                // ai-chatter-not-a-chat starts with the chat prefix: it is held to the
                // same rules as a chat.
                (200, rows.to_string())
            } else if path.starts_with("/rest/v1/nodes") {
                (200, json!([node_json("note-1", "text", 6)]).to_string())
            } else {
                (404, "{}".to_string())
            }
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let rows = fetch_chat_rows(&base, "anon", "tenant_test", "jwt")
            .await
            .unwrap();
        let ids: Vec<&str> = rows.nodes.iter().map(RemoteApply::id).collect();
        assert_eq!(ids, ["chat-1", "msg-1", "lookalike", "note-1"]);
        assert_eq!(rows.rels.len(), 3);
        let seen = requests.lock().unwrap();
        // No cursor: no sync_seq filter anywhere.
        assert!(
            seen.iter().all(|r| !r.head.contains("sync_seq=gt")),
            "the fetch must not use the pull cursor"
        );
        let first = &seen[0].head;
        assert!(first.contains("node_type=like.ai-chat"), "{first}");
        let rel_req = seen
            .iter()
            .find(|r| r.head.contains("/rest/v1/relationships"))
            .unwrap();
        assert!(
            rel_req.head.contains("in_node.in.") && rel_req.head.contains("out_node.in."),
            "edges at either end: {}",
            rel_req.head
        );
        assert_eq!(rel_req.header("accept-profile"), Some("tenant_test"));
        assert_eq!(rel_req.header("authorization"), Some("Bearer jwt"));
    }

    /// More than a page of chats: the next page continues after the last id.
    #[tokio::test]
    async fn the_chat_rows_are_read_page_by_page() {
        let script: Arc<test_server::Script> = Arc::new(|_, path| {
            if path.starts_with("/rest/v1/nodes") && path.contains("node_type=") {
                if !path.contains("id=gt.") {
                    let rows: Vec<Value> = (0..super::PAGE)
                        .map(|i| node_json(&format!("chat-{i:04}"), "ai-chat-native", i as i64))
                        .collect();
                    (200, Value::Array(rows).to_string())
                } else {
                    (
                        200,
                        json!([node_json("chat-9999", "ai-chat-native", 9)]).to_string(),
                    )
                }
            } else {
                (200, "[]".to_string())
            }
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let rows = fetch_chat_rows(&base, "anon", "tenant_test", "jwt")
            .await
            .unwrap();
        assert_eq!(rows.nodes.len(), super::PAGE + 1);
        let seen = requests.lock().unwrap();
        let second = &seen[1].head;
        assert!(second.contains("id=gt.chat-0499"), "{second}");
    }

    /// A failing fetch is an error (the caller retries), never an empty success.
    #[tokio::test]
    async fn a_failed_fetch_is_an_error() {
        let script: Arc<test_server::Script> = Arc::new(|_, _| (500, "{}".to_string()));
        let (base, _seen) = test_server::spawn(script).await;
        assert!(fetch_chat_rows(&base, "anon", "tenant_test", "jwt")
            .await
            .is_err());
    }

    async fn writer_for(base: String) -> PostgrestWriter {
        PostgrestWriter::new(
            PostgrestConfig::new(base, "anon", "tenant_test")
                .with_typed_wire(crate::typed_wire::TypedWire::with_level(1)),
            Arc::new(EchoGuard::new()),
        )
        .with_chat_gate(ChatGate::by_type_only().with_setting(ChatSyncSetting::unknown()))
    }

    /// Below the required level (the probe is absent, unreachable, or says 0) nothing is
    /// sent: a workspace that does not read the owner field would leave the collection
    /// open to every member, and a plain `collection` row naming an owner is private only
    /// on a workspace that reads it.
    #[tokio::test]
    async fn the_private_collection_is_not_created_below_the_required_level() {
        for level in [0, -1] {
            let script: Arc<test_server::Script> = Arc::new(|_, _| (201, String::new()));
            let (base, _seen, requests) = test_server::spawn_recording(script).await;
            let writer = PostgrestWriter::new(
                PostgrestConfig::new(base.clone(), "anon", "tenant_test")
                    .with_typed_wire(crate::typed_wire::TypedWire::with_level(level)),
                Arc::new(EchoGuard::new()),
            )
            .with_chat_gate(ChatGate::by_type_only().with_setting(ChatSyncSetting::unknown()));
            let reader = PreferenceClient::new(&base, "anon", "tenant_test").unwrap();
            let out =
                ensure_private_collection(&writer, &reader, "jwt", "uid-a", "person-a", "M").await;
            assert!(out.is_err(), "level {level}");
            assert!(requests.lock().unwrap().is_empty(), "level {level}");
        }
    }

    /// A new member's private collection goes in with the shape the cloud's chat rule
    /// reads, under an id derived from the person, and is not filed into any collection.
    #[tokio::test]
    async fn the_private_collection_is_created_with_the_shape_the_cloud_gate_reads() {
        let script: Arc<test_server::Script> = Arc::new(|_, _| (201, String::new()));
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let writer = writer_for(base.clone()).await;
        let reader = PreferenceClient::new(&base, "anon", "tenant_test").unwrap();
        let id = ensure_private_collection(&writer, &reader, "jwt", "uid-a", "person-a", "Michael")
            .await
            .unwrap();
        assert_eq!(id, private_collection_id("person-a"));
        let seen = requests.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert!(
            seen[0].head.starts_with("POST /rest/v1/nodes"),
            "{}",
            seen[0].head
        );
        let body: Value = serde_json::from_str(&seen[0].body).unwrap();
        assert!(
            !seen[0]
                .body
                .contains(crate::push::LEGACY_DEFAULT_COLLECTION_ID),
            "the collection is not filed into any other collection"
        );
        assert_eq!(body["id"], id);
        assert_eq!(body["node_type"], "sync-collection");
        assert!(body["properties"].get("collection").is_none(), "{body}");
        assert_eq!(
            body["properties"]["sync-collection"]["owner_person_id"],
            "person-a"
        );
    }

    /// An existing row naming this owner but of another type is not a private collection
    /// to the cloud; it is retyped in place on the version read, and a failed repair is
    /// an error.
    #[tokio::test]
    async fn an_existing_private_collection_of_the_wrong_type_is_repaired() {
        let unique = r#"{"code":"23505"}"#;
        let found = r#"[{"node_type":"text","version":4,"created_by":"uid-a","is_deleted":false,"properties":{"sync-collection":{"owner_person_id":"person-a"}}}]"#;
        for (patch_status, patch_body, expect_ok) in
            [(200, r#"[{"version":5}]"#, true), (200, "[]", false)]
        {
            let script: Arc<test_server::Script> = Arc::new(move |_, path| {
                if path.contains("version=eq.") {
                    (patch_status, patch_body.to_string())
                } else if path.contains("id=eq.") {
                    (200, found.to_string())
                } else {
                    (409, unique.to_string())
                }
            });
            let (base, _seen, requests) = test_server::spawn_recording(script).await;
            let writer = writer_for(base.clone()).await;
            let reader = PreferenceClient::new(&base, "anon", "tenant_test").unwrap();
            let out =
                ensure_private_collection(&writer, &reader, "jwt", "uid-a", "person-a", "M").await;
            assert_eq!(out.is_ok(), expect_ok, "{out:?}");
            let seen = requests.lock().unwrap();
            let patch = seen
                .iter()
                .find(|r| r.head.starts_with("PATCH"))
                .expect("a repair was sent");
            assert!(patch.head.contains("version=eq.4"), "{}", patch.head);
            let body: Value = serde_json::from_str(&patch.body).unwrap();
            assert_eq!(body["node_type"], "sync-collection");
            assert_eq!(body["version"], 5);
        }
    }

    /// Once the workspace reports the type family, the private collection goes in as
    /// a `sync-collection` carrying its owner, and no legacy restriction flag.
    #[tokio::test]
    async fn the_private_collection_is_sent_as_sync_collection_to_a_typed_workspace() {
        let script: Arc<test_server::Script> = Arc::new(|_, _| (201, String::new()));
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base.clone(), "anon", "tenant_test")
                .with_typed_wire(crate::typed_wire::TypedWire::with_level(1)),
            Arc::new(EchoGuard::new()),
        )
        .with_chat_gate(ChatGate::by_type_only().with_setting(ChatSyncSetting::unknown()));
        let reader = PreferenceClient::new(&base, "anon", "tenant_test").unwrap();
        ensure_private_collection(&writer, &reader, "jwt", "uid-a", "person-a", "Michael")
            .await
            .unwrap();
        let seen = requests.lock().unwrap();
        let body: Value = serde_json::from_str(&seen[0].body).unwrap();
        assert_eq!(body["node_type"], "sync-collection");
        assert!(body["properties"].get("collection").is_none(), "{body}");
        assert_eq!(
            body["properties"]["sync-collection"]["owner_person_id"],
            "person-a"
        );
    }

    /// A workspace that reads the shape a device holds is sent the private collection as
    /// a `collection` with the owner as a state field, and nothing of the legacy shape;
    /// a workspace that reads the legacy shape is never sent the state field.
    #[tokio::test]
    async fn the_private_collection_follows_the_shape_the_workspace_reads() {
        for level in [1, 2, 3] {
            let script: Arc<test_server::Script> = Arc::new(|_, _| (201, String::new()));
            let (base, _seen, requests) = test_server::spawn_recording(script).await;
            let writer = PostgrestWriter::new(
                PostgrestConfig::new(base.clone(), "anon", "tenant_test")
                    .with_typed_wire(crate::typed_wire::TypedWire::with_level(level)),
                Arc::new(EchoGuard::new()),
            )
            .with_chat_gate(ChatGate::by_type_only().with_setting(ChatSyncSetting::unknown()));
            let reader = PreferenceClient::new(&base, "anon", "tenant_test").unwrap();
            ensure_private_collection(&writer, &reader, "jwt", "uid-a", "person-a", "Michael")
                .await
                .unwrap();
            let seen = requests.lock().unwrap();
            let body: Value = serde_json::from_str(&seen[0].body).unwrap();
            if level >= crate::typed_wire::PLUGIN_LEVEL {
                assert_eq!(body["node_type"], "collection");
                assert_eq!(
                    body["properties"],
                    json!({ "collection": { "owner_person_id": "person-a" } })
                );
                assert!(
                    !seen[0].body.contains("sync-collection"),
                    "{}",
                    seen[0].body
                );
            } else {
                assert_eq!(body["node_type"], "sync-collection");
                assert_eq!(
                    body["properties"]["sync-collection"]["owner_person_id"],
                    "person-a"
                );
                assert!(
                    body["properties"]["collection"].is_null(),
                    "{}",
                    seen[0].body
                );
            }
        }
    }

    /// The owner of an existing private collection is read in either shape, so a member's
    /// second device finds the row whichever shape the workspace holds it in, and the
    /// author and owner checks apply to both.
    #[tokio::test]
    async fn an_existing_private_collection_is_found_in_either_shape() {
        let unique = r#"{"code":"23505","message":"duplicate key value violates unique constraint \"nodes_pkey\""}"#;
        let row = |props: &str, by: &str| {
            format!(
                r#"[{{"node_type":"collection","version":1,"created_by":"{by}","is_deleted":false,"properties":{props}}}]"#
            )
        };
        let plugin = |owner: &str| format!(r#"{{"collection":{{"owner_person_id":"{owner}"}}}}"#);
        let legacy =
            |owner: &str| format!(r#"{{"sync-collection":{{"owner_person_id":"{owner}"}}}}"#);
        for (found, expect_ok) in [
            (row(&plugin("person-a"), "uid-a"), true),
            (row(&legacy("person-a"), "uid-a"), true),
            (row(&plugin("person-b"), "uid-a"), false),
            (row(&plugin("person-a"), "uid-other"), false),
            (row(r#"{"collection":{}}"#, "uid-a"), false),
        ] {
            let body = found.clone();
            let script: Arc<test_server::Script> = Arc::new(move |_, path| {
                if path.starts_with("/rest/v1/nodes") && path.contains("id=eq.") {
                    (200, body.clone())
                } else if path.starts_with("/rest/v1/nodes") {
                    (409, unique.to_string())
                } else {
                    (500, format!("unexpected request: {path}"))
                }
            });
            let (base, _seen, _requests) = test_server::spawn_recording(script).await;
            let writer = PostgrestWriter::new(
                PostgrestConfig::new(base.clone(), "anon", "tenant_test").with_typed_wire(
                    crate::typed_wire::TypedWire::with_level(crate::typed_wire::PLUGIN_LEVEL),
                ),
                Arc::new(EchoGuard::new()),
            )
            .with_chat_gate(ChatGate::by_type_only().with_setting(ChatSyncSetting::unknown()));
            let reader = PreferenceClient::new(&base, "anon", "tenant_test").unwrap();
            let out =
                ensure_private_collection(&writer, &reader, "jwt", "uid-a", "person-a", "M").await;
            assert_eq!(out.is_ok(), expect_ok, "{found}: {out:?}");
        }
    }

    /// The member's other device made it first: found, not duplicated, but only when this
    /// member authored it and it names this person. A tombstoned row, a decoy written by
    /// someone else, a row naming another owner, an unreadable one or a refused insert is
    /// an error.
    #[tokio::test]
    async fn an_existing_private_collection_is_found_and_only_when_this_member_authored_it() {
        let unique = r#"{"code":"23505","message":"duplicate key value violates unique constraint \"nodes_pkey\""}"#;
        let row = |by: &str, deleted: bool, owner: &str| {
            format!(
                r#"[{{"node_type":"collection","version":1,"created_by":"{by}","is_deleted":{deleted},"properties":{{"sync-collection":{{"owner_person_id":"{owner}"}}}}}}]"#
            )
        };
        for (found, expect_ok) in [
            (row("uid-a", false, "person-a"), true),
            (row("uid-a", true, "person-a"), false),
            (row("uid-other", false, "person-a"), false),
            (row("uid-a", false, "person-b"), false),
            ("[]".to_string(), false),
        ] {
            let body = found.clone();
            let script: Arc<test_server::Script> = Arc::new(move |_, path| {
                if path.starts_with("/rest/v1/nodes") && path.contains("id=eq.") {
                    (200, body.clone())
                } else if path.starts_with("/rest/v1/nodes") {
                    (409, unique.to_string())
                } else {
                    (201, String::new())
                }
            });
            let (base, _seen) = test_server::spawn(script).await;
            let writer = writer_for(base.clone()).await;
            let reader = PreferenceClient::new(&base, "anon", "tenant_test").unwrap();
            let out =
                ensure_private_collection(&writer, &reader, "jwt", "uid-a", "person-a", "M").await;
            assert_eq!(out.is_ok(), expect_ok, "{found}: {out:?}");
        }
        let script: Arc<test_server::Script> = Arc::new(|_, _| {
            (
                403,
                r#"{"code":"42501","message":"not authorized"}"#.to_string(),
            )
        });
        let (base, _seen) = test_server::spawn(script).await;
        let writer = writer_for(base.clone()).await;
        let reader = PreferenceClient::new(&base, "anon", "tenant_test").unwrap();
        assert!(
            ensure_private_collection(&writer, &reader, "jwt", "uid-a", "person-a", "M")
                .await
                .is_err()
        );
    }

    /// The preference calls: the row is read and written as the member, in the
    /// workspace's schema, and a refusal is an error.
    #[tokio::test]
    async fn the_preference_is_read_and_written_as_the_member() {
        let script: Arc<test_server::Script> = Arc::new(|_, path| {
            if path.contains("uid-off") {
                (200, "[]".to_string())
            } else if path.contains("uid-on") {
                (200, r#"[{"sync_ai_chats":true}]"#.to_string())
            } else {
                (403, "{}".to_string())
            }
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let client = PreferenceClient::new(&base, "anon", "tenant_test").unwrap();
        assert!(!client.read("jwt", "uid-off").await.unwrap());
        assert!(client.read("jwt", "uid-on").await.unwrap());
        assert!(client.read("jwt", "uid-denied").await.is_err());
        {
            let seen = requests.lock().unwrap();
            assert!(seen[0].head.contains("supabase_uid=eq.uid-off"));
            assert_eq!(seen[0].header("accept-profile"), Some("tenant_test"));
            assert_eq!(seen[0].header("authorization"), Some("Bearer jwt"));
        }
        let script: Arc<test_server::Script> = Arc::new(|_, _| (201, String::new()));
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let client = PreferenceClient::new(&base, "anon", "tenant_test").unwrap();
        client.write("jwt", "uid-1", true).await.unwrap();
        {
            let seen = requests.lock().unwrap();
            assert!(seen[0]
                .head
                .starts_with("POST /rest/v1/member_sync_preferences"));
            assert_eq!(seen[0].header("content-profile"), Some("tenant_test"));
            assert!(seen[0]
                .header("prefer")
                .is_some_and(|p| p.contains("resolution=merge-duplicates")));
            let body: Value = serde_json::from_str(&seen[0].body).unwrap();
            assert_eq!(body["supabase_uid"], "uid-1");
            assert_eq!(body["sync_ai_chats"], true);
        }
        let script: Arc<test_server::Script> =
            Arc::new(|_, _| (403, r#"{"code":"42501"}"#.to_string()));
        let (base, _seen) = test_server::spawn(script).await;
        let client = PreferenceClient::new(&base, "anon", "tenant_test").unwrap();
        assert!(client.write("jwt", "uid-1", true).await.is_err());
    }

    // ── The local record ─────────────────────────────────────────────────────────

    async fn state_for(dir: &std::path::Path) -> Arc<Mutex<SyncStateManager>> {
        Arc::new(Mutex::new(
            SyncStateManager::load(dir.join("state.json")).unwrap(),
        ))
    }

    /// The setup records every chat (and what is under one) the database holds and
    /// nothing else; a node the pull marked synced is a chat from the cloud and is not.
    #[tokio::test]
    async fn the_setup_records_local_chats_and_not_the_ones_that_came_from_the_cloud() {
        let (dir, ns) = local_store().await;
        put(&ns, PAGE, "text", "A page", None).await;
        put(&ns, CHAT, "ai-chat-native", "Mine", Some(PAGE)).await;
        put(&ns, MSG, "ai-chat-message", "hello", Some(CHAT)).await;
        let from_cloud = "cccccccc-0000-0000-0000-0000000000f1";
        put(&ns, from_cloud, "ai-chat-native", "Theirs", None).await;
        let state = state_for(dir.path()).await;
        state.lock().await.mark_synced(from_cloud, 1);

        let n = record_local_chats(&ns, &state).await.unwrap();
        assert_eq!(n, 2, "the chat and its message");
        let cell = state.lock().await.chat_sync_setting();
        assert!(cell.is_created_here(CHAT));
        assert!(cell.is_created_here(MSG));
        assert!(!cell.is_created_here(from_cloud), "a chat from the cloud");
        assert!(!cell.is_created_here(PAGE), "an ordinary page");
        // Idempotent.
        assert_eq!(record_local_chats(&ns, &state).await.unwrap(), 0);
    }

    /// A chat that came from the cloud is not taken for one created here after an unbind
    /// wipes the sync marks and the database is bound again, nor is what is under it.
    #[tokio::test]
    async fn a_pulled_chat_is_never_admitted_after_an_unbind_and_a_new_bind() {
        let (dir, ns) = local_store().await;
        put(&ns, CHAT, "ai-chat-native", "Theirs", None).await;
        put(&ns, MSG, "ai-chat-message", "hello", Some(CHAT)).await;
        let own = "cccccccc-0000-0000-0000-0000000000f4";
        put(&ns, own, "ai-chat-native", "Mine", None).await;
        // An ordinary note filed under the chat that came from the cloud.
        let under = "cccccccc-0000-0000-0000-0000000000f5";
        put(&ns, under, "text", "a note under theirs", Some(CHAT)).await;
        let state = state_for(dir.path()).await;
        {
            let mut st = state.lock().await;
            let gate = ChatGate::by_type_only().with_setting(st.chat_sync_setting());
            // The pull applied the first chat (and its message) while chat sync was on.
            gate.note_received_if_chat(CHAT, "ai-chat-native");
            gate.note_received_if_chat(MSG, "ai-chat-message");
            st.mark_synced(CHAT, 1);
            st.clear_workspace_binding(); // the unbind: marks and created-here are forgotten
        }
        record_local_chats(&ns, &state).await.unwrap();
        let cell = state.lock().await.chat_sync_setting();
        assert!(!cell.is_created_here(CHAT) && !cell.is_created_here(MSG));
        assert!(!cell.is_created_here(under), "nor what is filed under it");
        assert!(
            cell.is_created_here(own),
            "a chat made here is still recorded"
        );
        let ids: Vec<String> = uploadable_chats(&ns, &state)
            .await
            .unwrap()
            .into_iter()
            .map(|c| c.id)
            .collect();
        assert_eq!(ids, [own]);
    }

    /// What a first upload would send: chat roots created here and not yet in the cloud.
    #[tokio::test]
    async fn the_uploadable_chats_are_the_unsynced_chat_roots_created_here() {
        let (dir, ns) = local_store().await;
        put(&ns, CHAT, "ai-chat-native", "Mine", None).await;
        put(&ns, MSG, "ai-chat-message", "hello", Some(CHAT)).await;
        let sent = "cccccccc-0000-0000-0000-0000000000f2";
        put(&ns, sent, "ai-chat-native", "Already uploaded", None).await;
        let state = state_for(dir.path()).await;
        record_local_chats(&ns, &state).await.unwrap();
        state.lock().await.mark_synced(sent, 1);
        let chats = uploadable_chats(&ns, &state).await.unwrap();
        let ids: Vec<&str> = chats.iter().map(|c| c.id.as_str()).collect();
        assert_eq!(ids, [CHAT], "not the message, not the one already uploaded");
    }

    /// A chat under a page is lifted to the root before it is filed (only a root holds
    /// a member_of edge); a chat that is already a root is left alone.
    #[tokio::test]
    async fn a_chat_under_a_page_is_lifted_to_the_root() {
        let (dir, ns) = local_store().await;
        put(&ns, PAGE, "text", "A page", None).await;
        put(&ns, CHAT, "ai-chat-native", "Mine", Some(PAGE)).await;
        let root = "cccccccc-0000-0000-0000-0000000000f3";
        put(&ns, root, "ai-chat-native", "Root chat", None).await;
        let state = state_for(dir.path()).await;
        record_local_chats(&ns, &state).await.unwrap();
        let chats = uploadable_chats(&ns, &state).await.unwrap();
        assert_eq!(chats.len(), 2);
        assert_eq!(lift_chats_to_root(&ns, &chats).await.unwrap(), 1);
        assert!(ns.get_parent(CHAT).await.unwrap().is_none());
        assert!(ns.get_node(PAGE).await.unwrap().is_some(), "the page stays");
    }
}
