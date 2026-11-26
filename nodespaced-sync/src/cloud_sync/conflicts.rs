//! The daemon's half of conflict resolution: bringing the LOCAL node into line with
//! the cloud once a write has lost (ADR-026 as amended, ADR-096 §7). The push paths
//! decide and journal ([`nodespace_sync::conflict_handling`]); this file replaces or
//! drops the node.

use std::sync::Arc;

use crate::auth::TokenStore;
use anyhow::{Context, Result};
use nodespace_core::NodeService;
use nodespace_sync::conflict_handling::{
    BoxFut, Journaled, JournaledCreated, LocalResolver, LostNode,
};
use nodespace_sync::pull::replay::replay_nodes_by_ids;
use nodespace_sync::pull::supabase::{synced_mark_version, RemoteApply};
use nodespace_sync::state::SyncStateManager;
use tokio::sync::Mutex;
use tracing::{debug, info, warn};

use super::apply::{
    apply_node_upsert_forced, collect_subtree, has_user_data, reconcile_mentions, UpsertApplied,
};
use super::reconnect::{drop_journaled_subtree_reporting, JournaledDrop};
use super::status::detect_terminal_state;
use super::SyncConfig;

#[cfg(test)]
type StepHook =
    Arc<dyn Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + Send + Sync>;

#[cfg(test)]
tokio::task_local! {
    /// Test seam: runs in `replace_with_cloud` between the sync-point check and the
    /// forced write, i.e. where a concurrent pull apply would land.
    static BETWEEN_CHECK_AND_WRITE: StepHook;
}

/// Replaces or drops local nodes for the conflict handling of one orchestrator
/// session. `ns` MUST be the `sync-service`-tagged `NodeService` so the writes it
/// makes are skipped by the push echo gate (otherwise replacing a node would push it
/// straight back).
pub struct DaemonLocalResolver {
    pub ns: Arc<NodeService>,
    pub sync_state: Arc<Mutex<SyncStateManager>>,
    pub token_store: TokenStore,
    pub config: SyncConfig,
}

impl DaemonLocalResolver {
    /// Has the local node moved past the snapshot that was journaled? Then it holds an
    /// edit the journal does not, and it must not be replaced or dropped.
    async fn moved_past(&self, node_id: &str, at_version: Option<i64>) -> bool {
        let Some(at) = at_version else {
            return false;
        };
        match self.ns.get_node(node_id).await {
            Ok(Some(n)) if n.version > at => {
                // Snapshot 0 means "absent". `get_node` answers a date id that has no row
                // with a synthesised placeholder (version 1), which is no row then; core
                // says directly whether the date node is stored, so a persisted date row
                // (one the person wrote since) is told from it even when its content is
                // still the bare date.
                if at == 0 && n.node_type == "date" {
                    match self.ns.is_persisted(node_id).await {
                        Ok(false) => return false,
                        Ok(true) => {}
                        // Cannot tell: fail closed and leave the node alone.
                        Err(e) => {
                            debug!(node_id, error = %e, "conflict resolve: cannot tell whether the date node is stored — leaving it");
                            return true;
                        }
                    }
                }
                debug!(node_id, local = n.version, snapshot = at, "conflict resolve: the local node moved past the journaled snapshot — leaving it");
                true
            }
            Ok(_) => false,
            // Cannot tell: fail closed and leave the node alone.
            Err(e) => {
                debug!(node_id, error = %e, "conflict resolve: cannot read the local node — leaving it");
                true
            }
        }
    }

    /// Does this device hold no row for `node_id`? A date id without a stored row reads
    /// back as a synthesised placeholder, which is no row; core says whether the date
    /// node is stored. A read that fails is not "no row".
    async fn holds_no_row(&self, node_id: &str) -> bool {
        match self.ns.get_node(node_id).await {
            Ok(None) => true,
            Ok(Some(n)) if n.node_type == "date" => {
                matches!(self.ns.is_persisted(node_id).await, Ok(false))
            }
            Ok(Some(_)) | Err(_) => false,
        }
    }

    fn http() -> Result<reqwest::Client> {
        Ok(super::bounded_http_client()?)
    }
}

impl LocalResolver for DaemonLocalResolver {
    /// Active unless the authoritative registry says this workspace is `removed` or
    /// `suspended`. A signed-out device or an unreachable registry is not a
    /// removal: signed out has nothing to push, and an outage is never read as one
    /// (`detect_terminal_state` returns `None` on error).
    fn identity_active(&self) -> BoxFut<'_, bool> {
        Box::pin(async move {
            let Some(token) = self.token_store.current().await else {
                return false;
            };
            detect_terminal_state(&self.config, &token.access_token)
                .await
                .is_none()
        })
    }

    fn replace_with_cloud<'a>(
        &'a self,
        node_id: &'a str,
        at_version: Option<i64>,
    ) -> BoxFut<'a, Result<bool>> {
        Box::pin(async move {
            if self.moved_past(node_id, at_version).await {
                return Ok(false);
            }
            let token = self
                .token_store
                .current()
                .await
                .context("no session to read the cloud version with")?;
            let rows = replay_nodes_by_ids(
                &Self::http()?,
                &self.config.base_url,
                &self.config.anon_key,
                &self.config.schema,
                &token.access_token,
                &[node_id.to_string()],
            )
            .await?;
            let Some(RemoteApply::NodeUpsert { node }) = rows.into_iter().next() else {
                debug!(
                    node_id,
                    "conflict replace: the cloud row is not readable — leaving the local node"
                );
                return Ok(false);
            };
            // A tombstone is the pull path's to apply (it journals `delete_wins`
            // with the content it still holds); replacing with it here would
            // double-handle the delete.
            if node.is_deleted {
                return Ok(false);
            }
            // A row in a retired shape is never written here; the pull path sets it aside.
            if nodespace_sync::node_kinds::retired_shape(&node.node_type, &node.properties)
                .is_some()
            {
                return Ok(false);
            }
            // A definition the row depends on is declared first; one this device cannot take
            // over leaves the local node, and the pull path sets the row aside.
            if super::apply::declare_from_row(&self.ns, &node)
                .await
                .is_some()
            {
                return Ok(false);
            }
            let core = node.to_core_node();
            // From the floor check to the sync mark this is ONE step against the pull
            // apply (live row or reconnect page): a pull landing cloud v+1 between the
            // check and the forced write would otherwise be followed by the forced
            // write of v, and the peer's v+1 would be gone locally. See
            // `SyncStateManager::apply_gate` for the lock order.
            let gate = self.sync_state.lock().await.apply_gate();
            let _apply_step = gate.lock().await;
            // Floor: if this device has already recorded a sync point at or past this
            // cloud version (the pull applied it, or a newer one, while we were
            // reading), a forced write would regress the row. Best effort: marks are
            // in LOCAL version space, so this only recognises a pull whose local
            // version reached the fetched cloud version. The snapshot-version guard
            // in the forced write is the main protection for an existing row, and the
            // gate is what keeps the check, the write and the mark one step.
            let recorded = self
                .sync_state
                .lock()
                .await
                .get_node_state(node_id)
                .map_or(0, |s| s.last_synced_cloud_version);
            // A note this device no longer holds (snapshot 0: it was absent when the
            // conflict was decided) has nothing to regress: the recorded point is the
            // one it had before the delete (a delete the database refused leaves the
            // sync mark at the cloud version), and refusing the restore on it would
            // leave the cloud's live row missing here.
            let absent = at_version == Some(0) && self.holds_no_row(node_id).await;
            if !absent && recorded >= core.version.max(0) as u64 {
                debug!(
                    node_id,
                    "conflict replace: the pull already applied this cloud version"
                );
                return Ok(false);
            }
            #[cfg(test)]
            if let Ok(hook) = BETWEEN_CHECK_AND_WRITE.try_with(Arc::clone) {
                hook().await;
            }
            // Write-ahead, as on every path that writes the cloud's text locally.
            {
                let mut st = self.sync_state.lock().await;
                st.note_incoming(&[(
                    core.id.clone(),
                    Some(nodespace_sync::merge::fingerprint_of_cloud_columns(
                        &node.node_type,
                        &node.content,
                        &node.properties,
                        &node.lifecycle_status,
                    )),
                )]);
                if let Err(e) = st.flush_node_marks() {
                    warn!(node_id, error = %e, "conflict resolved: could not persist the incoming-row flag");
                }
            }
            let outcome =
                apply_node_upsert_forced(&self.ns, &core.id, &core, core.version, at_version).await;
            if !matches!(outcome, Ok(UpsertApplied::Written(_))) {
                // Nothing of the cloud's text was written: the flag must not outlive
                // the attempt.
                let mut st = self.sync_state.lock().await;
                st.settle_incoming(std::slice::from_ref(&core.id));
                if let Err(e) = st.flush_node_marks() {
                    warn!(node_id = %core.id, error = %e, "conflict resolved: could not persist the cleared incoming-row flag");
                }
            }
            let outcome = outcome.context("replace the local node with the cloud version")?;
            if outcome == UpsertApplied::LocalRetained {
                // The row moved past the journaled snapshot while the cloud version
                // was being fetched: its newer text is not in the journal, so it
                // stays.
                return Ok(false);
            }
            // This replaces a row the conflict was decided on, so links to it were
            // made when it first landed and no wait list is consulted here. A note the
            // conflict had removed and this restores can miss a link that was waiting
            // for it; the next reconnect replay's mentions sweep or the next content
            // sync of the linking note makes it.
            reconcile_mentions(&self.ns, &core.id, &core.content).await;
            if let UpsertApplied::Written(landed) = outcome {
                // The local row now holds exactly the cloud content: record the sync
                // point in LOCAL version space, as the pull apply does.
                let mut st = self.sync_state.lock().await;
                st.mark_synced_landed(
                    &core.id,
                    synced_mark_version(landed.max(0) as u64, core.version.max(0) as u64),
                    landed.max(0) as u64,
                );
                st.record_synced_content(
                    &core.id,
                    nodespace_sync::merge::fingerprint_of_node(&core),
                    core.version.max(0) as u64,
                );
                if let Err(e) = st.flush_node_marks() {
                    warn!(node_id, error = %e, "conflict resolved: could not persist the sync mark");
                }
                info!(
                    node_id,
                    "conflict resolved: the cloud version replaced the local node"
                );
            }
            Ok(true)
        })
    }

    fn drop_preview<'a>(&'a self, node_id: &'a str) -> BoxFut<'a, Result<Vec<LostNode>>> {
        Box::pin(async move {
            let nodes = collect_subtree(&self.ns, node_id)
                .await
                .context("enumerate the subtree to drop")?;
            Ok(nodes
                .into_iter()
                .filter(|n| has_user_data(&n.content, &n.properties))
                .map(|n| LostNode {
                    id: n.id,
                    content: n.content,
                    properties: n.properties,
                    modified_at: n.modified_at,
                    version: n.version,
                    created_at: Some(n.created_at),
                })
                .collect())
        })
    }

    fn root_created_at<'a>(
        &'a self,
        node_id: &'a str,
        at_version: Option<i64>,
    ) -> BoxFut<'a, Result<Option<chrono::DateTime<chrono::Utc>>>> {
        Box::pin(async move {
            let node = self
                .ns
                .get_node(node_id)
                .await
                .context("read the node to drop")?;
            Ok(node
                .filter(|n| at_version.is_none_or(|at| n.version <= at))
                .map(|n| n.created_at))
        })
    }

    fn root_exists<'a>(&'a self, node_id: &'a str) -> BoxFut<'a, Result<bool>> {
        Box::pin(async move {
            Ok(self
                .ns
                .get_node(node_id)
                .await
                .context("read the node to drop")?
                .is_some())
        })
    }

    fn still_present<'a>(
        &'a self,
        node_id: &'a str,
        journaled: &'a Journaled,
        created: &'a JournaledCreated,
    ) -> BoxFut<'a, Vec<String>> {
        Box::pin(async move {
            let mut present = Vec::new();
            for id in journaled.keys().map(String::as_str).chain([node_id]) {
                let Some(stamp) = created.get(id) else {
                    continue;
                };
                if matches!(self.ns.get_node(id).await, Ok(Some(n)) if n.created_at == *stamp) {
                    present.push(id.to_string());
                }
            }
            present
        })
    }

    fn drop_local<'a>(
        &'a self,
        node_id: &'a str,
        at_version: Option<i64>,
        journaled: &'a Journaled,
        created: &'a JournaledCreated,
    ) -> BoxFut<'a, Result<bool>> {
        Box::pin(async move {
            Ok(self
                .drop_local_reporting(node_id, at_version, journaled, created)
                .await?
                .0)
        })
    }

    fn drop_local_reporting<'a>(
        &'a self,
        node_id: &'a str,
        at_version: Option<i64>,
        journaled: &'a Journaled,
        created: &'a JournaledCreated,
    ) -> BoxFut<'a, Result<(bool, Option<Vec<String>>)>> {
        Box::pin(async move {
            if self.moved_past(node_id, at_version).await {
                return Ok((false, Some(Vec::new())));
            }
            if self.ns.get_node(node_id).await.ok().flatten().is_none() {
                return Ok((false, Some(Vec::new())));
            }
            // The same subtree drop a lost-access collection gets, bypassing the
            // access gate that would (correctly) refuse a peer's delete, but with the
            // journal re-checked against each node right before it goes.
            // `created` carries each node's creation time from when it was journaled, so
            // a node deleted and created again under the same id and version in the
            // window is told apart and kept.
            let mut deleted = Vec::new();
            let outcome = drop_journaled_subtree_reporting(
                &self.ns,
                node_id,
                journaled,
                Some(created),
                at_version,
                // The root's stamp rides in `created` under its own id (taken when the
                // drop was journaled); a descendant's is looked up by its id.
                created.get(node_id).copied(),
                true,
                &mut deleted,
            )
            .await;
            // The cloud's delete took these notes away here (on every outcome): their
            // absence is not a delete this device owes.
            self.sync_state
                .lock()
                .await
                .forget_synced_ids(deleted.iter());
            match outcome {
                JournaledDrop::Dropped => {
                    info!(node_id, "conflict resolved: the local node was dropped");
                    Ok((true, Some(deleted)))
                }
                JournaledDrop::Held => {
                    info!(node_id, "conflict drop held: the subtree changed after it was journaled — the next event or sweep re-decides");
                    Ok((false, Some(deleted)))
                }
                // The gate is bypassed above, so the tenant's refusal cannot come back; it
                // would be a failure like any other.
                JournaledDrop::Failed | JournaledDrop::Denied => {
                    anyhow::bail!("dropping the local subtree of {node_id} did not fully succeed")
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::TokenEntry;
    use chrono::{Duration as ChronoDuration, Utc};
    use nodespace_core::{InsertPosition, Node, SqliteStore};
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// A PostgREST stand-in that answers EVERY request with `(status, body)`.
    async fn serve_always(status: u16, body: &'static str) -> String {
        serve_after(status, body, 0).await
    }

    /// [`serve_always`], answering `delay_ms` after the request arrived.
    async fn serve_after(status: u16, body: &'static str, delay_ms: u64) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let mut got = Vec::new();
                    // Read the head and any declared body, then reply once.
                    loop {
                        let n = sock.read(&mut buf).await.unwrap_or(0);
                        if n == 0 {
                            return;
                        }
                        got.extend_from_slice(&buf[..n]);
                        let text = String::from_utf8_lossy(&got).to_string();
                        if let Some((head, rest)) = text.split_once("\r\n\r\n") {
                            let want = head
                                .lines()
                                .find_map(|l| {
                                    l.to_ascii_lowercase()
                                        .strip_prefix("content-length:")
                                        .and_then(|v| v.trim().parse::<usize>().ok())
                                })
                                .unwrap_or(0);
                            if rest.len() >= want {
                                break;
                            }
                        }
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
                    let resp = format!(
                        "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        format!("http://{addr}")
    }

    async fn resolver(
        base_url: String,
        signed_in: bool,
    ) -> (DaemonLocalResolver, Arc<NodeService>, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(SqliteStore::new(dir.path().join("db")).await.unwrap());
        let ns = Arc::new(nodespace_sync::echo::replicated_apply_service(
            &NodeService::new(&mut store).await.unwrap(),
        ));
        crate::sync_types::declare_state_fixture(&ns).await;
        crate::sync_types::declare_test_fields(&ns).await;
        let token_store = TokenStore::new();
        if signed_in {
            token_store
                .set(TokenEntry {
                    access_token: "jwt".into(),
                    refresh_token: None,
                    expires_at: Utc::now() + ChronoDuration::hours(1),
                })
                .await;
        }
        let sync_state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        let r = DaemonLocalResolver {
            ns: ns.clone(),
            sync_state,
            token_store,
            config: crate::cloud_sync::subtree_gate::test_support::test_config(base_url),
        };
        (r, ns, dir)
    }

    const ID: &str = "00000000-0000-4000-8000-0000000000a1";
    const CHILD: &str = "00000000-0000-4000-8000-0000000000a2";

    async fn local(ns: &Arc<NodeService>, id: &str, content: &str) {
        ns.create_node(Node::new_with_id(
            id.into(),
            "text".into(),
            content.into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
    }

    /// The cloud version replaces a local node that is AHEAD of it by version, which
    /// the pull gate would keep; the sync mark follows the replacement.
    #[tokio::test]
    async fn replace_with_cloud_overwrites_a_local_node_the_gate_would_retain() {
        let body = r#"[{"id":"00000000-0000-4000-8000-0000000000a1","node_type":"text","content":"cloud text","properties":{},"version":2,"modified_at":"2099-01-01T00:00:00Z","sync_seq":9,"is_deleted":false}]"#;
        let (r, ns, _dir) = resolver(serve_always(200, body).await, true).await;
        local(&ns, ID, "v1").await;
        let n = ns.get_node(ID).await.unwrap().unwrap();
        let n = ns
            .update_node(
                ID,
                n.version,
                nodespace_core::NodeUpdate {
                    content: Some("local edit 1".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        ns.update_node(
            ID,
            n.version,
            nodespace_core::NodeUpdate {
                content: Some("local edit 2".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        assert!(r.replace_with_cloud(ID, None).await.unwrap());

        assert_eq!(
            ns.get_node(ID).await.unwrap().unwrap().content,
            "cloud text"
        );
        assert!(
            r.sync_state.lock().await.get_node_state(ID).is_some(),
            "the replacement is recorded as synced"
        );
    }

    /// A cloud row in a retired wire shape is never written over the local node by a
    /// conflict replace: the local node is left as it is.
    #[tokio::test]
    async fn replace_with_cloud_never_writes_a_row_in_a_retired_shape() {
        let retired = nodespace_sync::node_kinds::LEGACY_SYNC_COLLECTION;
        let body = format!(
            r#"[{{"id":"{ID}","node_type":"{retired}","content":"cloud text","properties":{{}},"version":2,"modified_at":"2099-01-01T00:00:00Z","sync_seq":9,"is_deleted":false}}]"#
        );
        let body: &'static str = Box::leak(body.into_boxed_str());
        let (r, ns, _dir) = resolver(serve_always(200, body).await, true).await;
        local(&ns, ID, "mine").await;

        assert!(!r.replace_with_cloud(ID, None).await.unwrap());

        let kept = ns.get_node(ID).await.unwrap().unwrap();
        assert_eq!(kept.content, "mine");
        assert_eq!(kept.node_type, "text");
    }

    fn cloud_row_with_definition() -> &'static str {
        let body = format!(
            r#"[{{"id":"{ID}","node_type":"text","content":"cloud text","properties":{{"text":{{"peerfield":"theirs"}},"_declares":{{"v":1,"fields":[{{"schema":"text","field":{{"name":"peerfield","friendlyName":"Peerfield","type":"text","protection":"user"}}}}],"relationships":[]}}}},"version":2,"modified_at":"2099-01-01T00:00:00Z","sync_seq":9,"is_deleted":false}}]"#
        );
        Box::leak(body.into_boxed_str())
    }

    /// The cloud copy that replaces the local node carries the definition of a field this
    /// device lacks: it is declared first, so the replace is not refused for the key.
    #[tokio::test]
    async fn replace_with_cloud_declares_the_field_the_cloud_row_depends_on() {
        let (r, ns, _dir) =
            resolver(serve_always(200, cloud_row_with_definition()).await, true).await;
        local(&ns, ID, "mine").await;
        assert!(r.replace_with_cloud(ID, None).await.unwrap());
        let n = ns.get_node(ID).await.unwrap().unwrap();
        assert_eq!(n.properties["text"]["peerfield"], "theirs");
        assert!(n
            .properties
            .get(nodespace_sync::declarations::KEY)
            .is_none());
    }

    /// A definition that clashes with the local field leaves the local node as it is.
    #[tokio::test]
    async fn replace_with_cloud_leaves_the_node_when_the_definition_clashes() {
        let (r, ns, _dir) =
            resolver(serve_always(200, cloud_row_with_definition()).await, true).await;
        nodespace_core::schema::handle_update_schema(
            &ns,
            serde_json::json!({ "schema_id": "text", "add_fields": [{ "name": "peerfield", "type": "number" }] }),
        )
        .await
        .unwrap();
        local(&ns, ID, "mine").await;
        assert!(!r.replace_with_cloud(ID, None).await.unwrap());
        assert_eq!(ns.get_node(ID).await.unwrap().unwrap().content, "mine");
    }

    /// A node deleted locally (a refused DELETE) comes back from the cloud.
    #[tokio::test]
    async fn replace_with_cloud_restores_a_locally_deleted_node() {
        let body = r#"[{"id":"00000000-0000-4000-8000-0000000000a1","node_type":"text","content":"cloud text","properties":{},"version":2,"modified_at":"2099-01-01T00:00:00Z","sync_seq":9,"is_deleted":false}]"#;
        let (r, ns, _dir) = resolver(serve_always(200, body).await, true).await;
        assert!(ns.get_node(ID).await.unwrap().is_none());

        assert!(r.replace_with_cloud(ID, None).await.unwrap());

        assert_eq!(
            ns.get_node(ID).await.unwrap().unwrap().content,
            "cloud text"
        );
    }

    /// The sync mark still stands at the cloud's version (the note was synced, then
    /// deleted here and the delete refused): a note that is gone has nothing to regress,
    /// so the restore goes ahead.
    #[tokio::test]
    async fn replace_restores_a_deleted_node_although_its_sync_mark_is_current() {
        let body = r#"[{"id":"00000000-0000-4000-8000-0000000000a1","node_type":"text","content":"cloud text","properties":{},"version":2,"modified_at":"2099-01-01T00:00:00Z","sync_seq":9,"is_deleted":false}]"#;
        let (r, ns, _dir) = resolver(serve_always(200, body).await, true).await;
        r.sync_state.lock().await.mark_synced(ID, 2);
        assert!(ns.get_node(ID).await.unwrap().is_none());

        assert!(r.replace_with_cloud(ID, Some(0)).await.unwrap());

        assert_eq!(
            ns.get_node(ID).await.unwrap().unwrap().content,
            "cloud text"
        );
    }

    /// Nothing readable (RLS hides the row) or a tombstone: the local node is left
    /// alone — "no replace with unreadable cloud data".
    #[tokio::test]
    async fn replace_with_cloud_leaves_the_node_when_the_cloud_row_is_unreadable_or_deleted() {
        let tomb = r#"[{"id":"00000000-0000-4000-8000-0000000000a1","node_type":"text","content":"","properties":{},"version":3,"modified_at":"2099-01-01T00:00:00Z","sync_seq":9,"is_deleted":true}]"#;
        for body in ["[]", tomb] {
            let (r, ns, _dir) = resolver(serve_always(200, body).await, true).await;
            local(&ns, ID, "mine").await;
            assert!(
                !r.replace_with_cloud(ID, None).await.unwrap(),
                "body {body}"
            );
            assert_eq!(ns.get_node(ID).await.unwrap().unwrap().content, "mine");
        }
    }

    /// The local node and its subtree are dropped; an absent node is a no-op.
    #[tokio::test]
    async fn drop_local_removes_the_node_and_its_subtree() {
        let (r, ns, _dir) = resolver("http://127.0.0.1:1".into(), true).await;
        local(&ns, ID, "parent").await;
        ns.create_node(Node::new_with_id(
            CHILD.into(),
            "text".into(),
            "child".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_parent_edge(CHILD, ID, InsertPosition::End)
            .await
            .unwrap();

        let journaled = journaled_now(&ns, &[CHILD]).await;
        assert!(r
            .drop_local(ID, None, &journaled, &Default::default())
            .await
            .unwrap());

        assert!(ns.get_node(ID).await.unwrap().is_none());
        assert!(
            ns.get_node(CHILD).await.unwrap().is_none(),
            "subtree dropped"
        );
        assert!(
            !r.drop_local(ID, None, &Journaled::new(), &Default::default())
                .await
                .unwrap(),
            "already gone: no-op"
        );
    }

    /// The identity check follows the registry: `removed` and `suspended` are not
    /// active; `active` is; an unreachable registry (outage) is NOT a removal; a
    /// signed-out device has nothing to resolve.
    #[tokio::test]
    async fn identity_active_follows_the_registry_status() {
        let row = |status: &str| -> &'static str {
            Box::leak(
                format!(r#"[{{"tenant":"t1","schema":"tenant_demo","status":"{status}","role":"member"}}]"#)
                    .into_boxed_str(),
            )
        };
        for (status, expect) in [("active", true), ("removed", false), ("suspended", false)] {
            let (r, _ns, _dir) = resolver(serve_always(200, row(status)).await, true).await;
            assert_eq!(r.identity_active().await, expect, "status {status}");
        }
        let (outage, _ns, _dir) = resolver("http://127.0.0.1:1".into(), true).await;
        assert!(outage.identity_active().await, "an outage is not a removal");
        let (signed_out, _ns, _dir) = resolver("http://127.0.0.1:1".into(), false).await;
        assert!(!signed_out.identity_active().await);
    }

    /// A node edited after the journaled snapshot is left alone by both actions.
    #[tokio::test]
    async fn a_node_edited_past_the_snapshot_is_left_alone() {
        let body = r#"[{"id":"00000000-0000-4000-8000-0000000000a1","node_type":"text","content":"cloud text","properties":{},"version":9,"modified_at":"2099-01-01T00:00:00Z","sync_seq":9,"is_deleted":false}]"#;
        let (r, ns, _dir) = resolver(serve_always(200, body).await, true).await;
        local(&ns, ID, "mine").await;
        let v = ns.get_node(ID).await.unwrap().unwrap().version;

        // Snapshot at the current version: acts. Snapshot one behind: leaves it.
        assert!(!r.replace_with_cloud(ID, Some(v - 1)).await.unwrap());
        assert!(!r
            .drop_local(ID, Some(v - 1), &Journaled::new(), &Default::default())
            .await
            .unwrap());
        assert_eq!(ns.get_node(ID).await.unwrap().unwrap().content, "mine");
        assert!(r
            .drop_local(ID, Some(v), &Journaled::new(), &Default::default())
            .await
            .unwrap());
        assert!(ns.get_node(ID).await.unwrap().is_none());
    }

    /// The pull already applied this cloud version (or newer): a forced write would
    /// regress the row, so the replace is refused.
    #[tokio::test]
    async fn replace_refuses_to_regress_below_the_recorded_sync_point() {
        let body = r#"[{"id":"00000000-0000-4000-8000-0000000000a1","node_type":"text","content":"older cloud","properties":{},"version":2,"modified_at":"2099-01-01T00:00:00Z","sync_seq":9,"is_deleted":false}]"#;
        let (r, ns, _dir) = resolver(serve_always(200, body).await, true).await;
        local(&ns, ID, "newer, from the pull").await;
        r.sync_state.lock().await.mark_synced(ID, 5);

        assert!(!r.replace_with_cloud(ID, None).await.unwrap());
        assert_eq!(
            ns.get_node(ID).await.unwrap().unwrap().content,
            "newer, from the pull"
        );
    }

    /// 1 root + 7 children + 6 grandchildren each = 50 nodes, every one with content.
    async fn outline(ns: &Arc<NodeService>) -> Vec<String> {
        let mut ids: Vec<String> = Vec::new();
        let mut parents: Vec<Option<usize>> = Vec::new();
        // index 0 = root; 1..=7 children of root; each child has 6 grandchildren.
        parents.push(None);
        for c in 1..=7 {
            parents.push(Some(0));
            let _ = c;
        }
        for c in 1..=7 {
            for _ in 0..6 {
                parents.push(Some(c));
            }
        }
        for (n, parent) in parents.iter().enumerate() {
            let nid = format!("00000000-0000-4000-8000-{:012x}", 0x100 + n);
            ns.create_node(Node::new_with_id(
                nid.clone(),
                "text".into(),
                format!("text of {nid}"),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
            if let Some(p) = parent {
                ns.create_parent_edge(&nid, &ids[*p], InsertPosition::End)
                    .await
                    .unwrap();
            }
            ids.push(nid);
        }
        ids
    }

    fn real_handling(r: DaemonLocalResolver, journal: Arc<ConflictJournal>) -> ConflictHandling {
        ConflictHandling::new(journal, Arc::new(r))
    }

    use nodespace_sync::conflict_handling::{ConflictHandling, LocalAction, Resolution};
    use nodespace_sync::conflict_journal::{
        notice_channel, ConflictCause, ConflictJournal, SupersededEdit,
    };

    /// A 50-node outline dropped because its root INSERT was refused: every node's
    /// text is in the journal (50 records) before anything is deleted.
    #[tokio::test]
    async fn dropping_a_50_node_outline_journals_all_50_nodes() {
        let (r, ns, dir) = resolver("http://127.0.0.1:1".into(), true).await;
        let ids = outline(&ns).await;
        assert_eq!(ids.len(), 50);
        let journal = Arc::new(ConflictJournal::at(
            dir.path().join("j.jsonl"),
            ConflictJournal::DEFAULT_MAX_BYTES,
            notice_channel(),
        ));
        let h = real_handling(r, journal.clone());

        let res = h
            .resolve(
                SupersededEdit::new(ids[0].clone(), ConflictCause::Rls),
                LocalAction::DropLocal,
            )
            .await;

        assert_eq!(res, Resolution::Resolved);
        let recorded: std::collections::HashSet<_> =
            journal.read_all().into_iter().map(|e| e.node_id).collect();
        assert_eq!(recorded.len(), 50, "one record per node");
        assert!(ids.iter().all(|i| recorded.contains(i)));
        for i in &ids {
            assert!(ns.get_node(i).await.unwrap().is_none(), "{i} dropped");
        }
    }

    /// An append that fails part-way (here: the SECOND, when rotation cannot
    /// replace a non-empty `.1`) leaves every node in place.
    #[tokio::test]
    async fn a_journal_failure_part_way_leaves_the_whole_subtree() {
        let (r, ns, dir) = resolver("http://127.0.0.1:1".into(), true).await;
        let ids = outline(&ns).await;
        let path = dir.path().join("j.jsonl");
        // Cap of 1 byte: the second append must rotate onto `.1`, a non-empty
        // directory, which fails.
        let journal = Arc::new(ConflictJournal::at(path.clone(), 1, notice_channel()));
        std::fs::create_dir_all(journal.rotated_path().join("keep")).unwrap();
        let h = real_handling(r, journal);

        let res = h
            .resolve(
                SupersededEdit::new(ids[0].clone(), ConflictCause::Rls),
                LocalAction::DropLocal,
            )
            .await;

        assert_eq!(res, Resolution::JournalFailed);
        for i in &ids {
            assert!(ns.get_node(i).await.unwrap().is_some(), "{i} kept");
        }
    }

    /// The edit typed while the cloud version is being fetched is not overwritten:
    /// the forced apply re-reads the row and sees it moved past the snapshot.
    #[tokio::test]
    async fn an_edit_typed_during_the_fetch_is_not_overwritten() {
        let body = r#"[{"id":"00000000-0000-4000-8000-0000000000a1","node_type":"text","content":"cloud text","properties":{},"version":9,"modified_at":"2099-01-01T00:00:00Z","sync_seq":9,"is_deleted":false}]"#;
        let (r, ns, _dir) = resolver(serve_after(200, body, 400).await, true).await;
        local(&ns, ID, "mine").await;
        let v = ns.get_node(ID).await.unwrap().unwrap().version;

        let typing = async {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            ns.update_node(
                ID,
                v,
                nodespace_core::NodeUpdate {
                    content: Some("typed during the fetch".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        };
        let (replaced, ()) = tokio::join!(r.replace_with_cloud(ID, Some(v)), typing);

        assert!(!replaced.unwrap(), "left alone");
        assert_eq!(
            ns.get_node(ID).await.unwrap().unwrap().content,
            "typed during the fetch"
        );
    }

    /// What a journaling pass would have recorded for `ids` right now.
    async fn journaled_now(ns: &Arc<NodeService>, ids: &[&str]) -> Journaled {
        let mut j = Journaled::new();
        for id in ids {
            j.insert(
                (*id).to_string(),
                ns.get_node(id).await.unwrap().unwrap().version,
            );
        }
        j
    }

    async fn child_of(ns: &Arc<NodeService>, id: &str, parent: &str, content: &str) {
        ns.create_node(Node::new_with_id(
            id.into(),
            "text".into(),
            content.into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_parent_edge(id, parent, InsertPosition::End)
            .await
            .unwrap();
    }

    const LATE: &str = "00000000-0000-4000-8000-0000000000a3";

    /// A cloud delete that wins over a local node takes the node and its subtree away
    /// here: they leave the record of held notes. A node the drop kept stays recorded.
    #[tokio::test]
    async fn a_dropped_subtree_leaves_the_record_but_a_kept_node_stays() {
        let (r, ns, _dir) = resolver("http://127.0.0.1:1".into(), true).await;
        local(&ns, ID, "parent").await;
        child_of(&ns, CHILD, ID, "journaled child").await;
        local(&ns, LATE, "an unrelated note").await;
        {
            let mut st = r.sync_state.lock().await;
            for id in [ID, CHILD, LATE] {
                st.record_synced_id(id);
            }
        }
        let journaled = journaled_now(&ns, &[CHILD]).await;

        assert!(r
            .drop_local(ID, None, &journaled, &Default::default())
            .await
            .unwrap());

        let st = r.sync_state.lock().await;
        assert!(!st.has_synced_id(ID) && !st.has_synced_id(CHILD));
        assert!(st.has_synced_id(LATE), "a note the drop did not touch");
    }

    /// A child that carries text but is not in the journaled set (created after the
    /// last enumeration) is not deleted, and neither is anything above it.
    #[tokio::test]
    async fn drop_local_keeps_a_child_the_journal_does_not_hold() {
        let (r, ns, _dir) = resolver("http://127.0.0.1:1".into(), true).await;
        local(&ns, ID, "parent").await;
        child_of(&ns, CHILD, ID, "journaled child").await;
        child_of(&ns, LATE, ID, "typed after the journaling pass").await;
        let journaled = journaled_now(&ns, &[CHILD]).await;

        assert!(!r
            .drop_local(ID, None, &journaled, &Default::default())
            .await
            .unwrap());

        for id in [ID, LATE] {
            assert!(ns.get_node(id).await.unwrap().is_some(), "{id} kept");
        }
    }

    /// A journaled child that was EDITED afterwards (its version moved) is kept: the
    /// journal holds the old text.
    #[tokio::test]
    async fn drop_local_keeps_a_child_edited_after_it_was_journaled() {
        let (r, ns, _dir) = resolver("http://127.0.0.1:1".into(), true).await;
        local(&ns, ID, "parent").await;
        child_of(&ns, CHILD, ID, "before").await;
        let journaled = journaled_now(&ns, &[CHILD]).await;
        let v = journaled[CHILD];
        ns.update_node(
            CHILD,
            v,
            nodespace_core::NodeUpdate {
                content: Some("after".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        assert!(!r
            .drop_local(ID, None, &journaled, &Default::default())
            .await
            .unwrap());

        assert_eq!(ns.get_node(CHILD).await.unwrap().unwrap().content, "after");
        assert!(ns.get_node(ID).await.unwrap().is_some());
    }

    /// Run `drop_local` with `inject` firing right before each node is checked.
    async fn drop_with_injection<F>(
        r: &DaemonLocalResolver,
        journaled: &Journaled,
        inject: F,
    ) -> bool
    where
        F: Fn(String) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
            + Send
            + Sync
            + 'static,
    {
        super::super::reconnect::BEFORE_NODE_DELETE
            .scope(Arc::new(inject), async {
                r.drop_local(ID, None, journaled, &Default::default())
                    .await
                    .unwrap()
            })
            .await
    }

    /// A child created under a node in the instant between the gather and that
    /// node's delete is found by the per-node re-check, so the node is not cascaded
    /// away over it.
    #[tokio::test]
    async fn a_child_created_between_the_gather_and_the_delete_is_not_cascaded_away() {
        let (r, ns, _dir) = resolver("http://127.0.0.1:1".into(), true).await;
        local(&ns, ID, "parent").await;
        child_of(&ns, CHILD, ID, "journaled child").await;
        let journaled = journaled_now(&ns, &[CHILD]).await;
        let ns2 = ns.clone();
        // Fires before the leaf is checked; the new child lands under the ROOT, which
        // is checked last.
        let dropped = drop_with_injection(&r, &journaled, move |id| {
            let ns = ns2.clone();
            Box::pin(async move {
                if id == CHILD {
                    child_of(&ns, LATE, ID, "typed in the gap").await;
                }
            })
        })
        .await;

        assert!(!dropped);
        assert!(
            ns.get_node(LATE).await.unwrap().is_some(),
            "late child kept"
        );
        assert!(ns.get_node(ID).await.unwrap().is_some(), "root kept");
        assert!(
            ns.get_node(CHILD).await.unwrap().is_none(),
            "the journaled leaf was already dropped"
        );
    }

    const OUTSIDE: &str = "00000000-0000-4000-8000-0000000000a4";
    const GRAND: &str = "00000000-0000-4000-8000-0000000000a5";

    /// A node moved out of the subtree between the gather and its own delete stays
    /// where it was moved to, along with everything under it; the rest of the
    /// subtree is dropped.
    #[tokio::test]
    async fn a_node_moved_out_of_the_subtree_in_the_window_is_kept_with_its_children() {
        let (r, ns, _dir) = resolver("http://127.0.0.1:1".into(), true).await;
        local(&ns, ID, "parent").await;
        local(&ns, OUTSIDE, "somewhere else").await;
        child_of(&ns, CHILD, ID, "moves out").await;
        child_of(&ns, GRAND, CHILD, "under the mover").await;
        child_of(&ns, LATE, ID, "stays").await;
        let journaled = journaled_now(&ns, &[CHILD, GRAND, LATE]).await;
        let ns2 = ns.clone();
        let moved = Arc::new(std::sync::atomic::AtomicBool::new(false));
        // Fires before the first node is checked, which is under the mover.
        let dropped = drop_with_injection(&r, &journaled, move |_| {
            let (ns, moved) = (ns2.clone(), moved.clone());
            Box::pin(async move {
                if !moved.swap(true, std::sync::atomic::Ordering::SeqCst) {
                    ns.create_parent_edge(CHILD, OUTSIDE, InsertPosition::End)
                        .await
                        .unwrap();
                }
            })
        })
        .await;

        assert!(dropped, "everything that was still inside went");
        assert!(ns.get_node(ID).await.unwrap().is_none(), "root dropped");
        assert!(
            ns.get_node(LATE).await.unwrap().is_none(),
            "sibling dropped"
        );
        assert!(ns.get_node(CHILD).await.unwrap().is_some(), "mover kept");
        assert!(
            ns.get_node(GRAND).await.unwrap().is_some(),
            "its child kept"
        );
        assert_eq!(
            ns.get_parent(CHILD).await.unwrap().map(|p| p.id).as_deref(),
            Some(OUTSIDE)
        );
        assert_eq!(
            ns.get_parent(GRAND).await.unwrap().map(|p| p.id).as_deref(),
            Some(CHILD)
        );
    }

    /// A journaled child edited in the instant before its own delete is kept.
    #[tokio::test]
    async fn an_edit_between_the_gather_and_the_delete_is_not_dropped() {
        let (r, ns, _dir) = resolver("http://127.0.0.1:1".into(), true).await;
        local(&ns, ID, "parent").await;
        child_of(&ns, CHILD, ID, "before").await;
        let journaled = journaled_now(&ns, &[CHILD]).await;
        let v = journaled[CHILD];
        let ns2 = ns.clone();
        let dropped = drop_with_injection(&r, &journaled, move |id| {
            let ns = ns2.clone();
            Box::pin(async move {
                if id == CHILD {
                    ns.update_node(
                        CHILD,
                        v,
                        nodespace_core::NodeUpdate {
                            content: Some("typed in the gap".into()),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
                }
            })
        })
        .await;

        assert!(!dropped);
        assert_eq!(
            ns.get_node(CHILD).await.unwrap().unwrap().content,
            "typed in the gap"
        );
    }

    /// Delegates to the real resolver but lands a write after the first enumeration,
    /// where the journaling window of the drop opens.
    struct WriteDuringJournaling {
        inner: DaemonLocalResolver,
        armed: std::sync::atomic::AtomicBool,
    }

    impl LocalResolver for WriteDuringJournaling {
        fn identity_active(&self) -> nodespace_sync::conflict_handling::BoxFut<'_, bool> {
            self.inner.identity_active()
        }
        fn replace_with_cloud<'a>(
            &'a self,
            node_id: &'a str,
            at_version: Option<i64>,
        ) -> nodespace_sync::conflict_handling::BoxFut<'a, Result<bool>> {
            self.inner.replace_with_cloud(node_id, at_version)
        }
        fn drop_preview<'a>(
            &'a self,
            node_id: &'a str,
        ) -> nodespace_sync::conflict_handling::BoxFut<'a, Result<Vec<LostNode>>> {
            Box::pin(async move {
                let seen = self.inner.drop_preview(node_id).await;
                if self.armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
                    child_of(&self.inner.ns, LATE, node_id, "typed while journaling").await;
                }
                seen
            })
        }
        fn drop_local<'a>(
            &'a self,
            node_id: &'a str,
            at_version: Option<i64>,
            journaled: &'a Journaled,
            created: &'a JournaledCreated,
        ) -> nodespace_sync::conflict_handling::BoxFut<'a, Result<bool>> {
            self.inner
                .drop_local(node_id, at_version, journaled, created)
        }
    }

    /// End to end: a child typed under the dropped root during the journaling window
    /// is journaled before it is deleted (the drop completes, nothing unrecorded).
    #[tokio::test]
    async fn a_child_typed_during_the_journaling_window_is_journaled_not_lost() {
        let (r, ns, dir) = resolver("http://127.0.0.1:1".into(), true).await;
        local(&ns, ID, "parent").await;
        child_of(&ns, CHILD, ID, "first child").await;
        let journal = Arc::new(ConflictJournal::at(
            dir.path().join("j.jsonl"),
            ConflictJournal::DEFAULT_MAX_BYTES,
            notice_channel(),
        ));
        let h = ConflictHandling::new(
            journal.clone(),
            Arc::new(WriteDuringJournaling {
                inner: r,
                armed: std::sync::atomic::AtomicBool::new(true),
            }),
        );

        let res = h
            .resolve(
                SupersededEdit::new(ID, ConflictCause::Rls),
                LocalAction::DropLocal,
            )
            .await;

        assert_eq!(res, Resolution::Resolved);
        let late = journal
            .read_all()
            .into_iter()
            .find(|e| e.node_id == LATE)
            .expect("the late child is on disk before it is deleted");
        assert_eq!(
            late.losing_content.as_deref(),
            Some("typed while journaling")
        );
        for id in [ID, CHILD, LATE] {
            assert!(ns.get_node(id).await.unwrap().is_none(), "{id} dropped");
        }
    }

    /// A descendant that holds ONLY properties (no content) goes through the drop
    /// path: it is journaled with those properties, then dropped.
    #[tokio::test]
    async fn a_properties_only_descendant_is_journaled_through_the_drop_path() {
        let (r, ns, dir) = resolver("http://127.0.0.1:1".into(), true).await;
        local(&ns, ID, "parent").await;
        ns.create_node(Node::new_with_id(
            CHILD.into(),
            "task".into(),
            String::new(),
            serde_json::json!({"stage": "open", "deadline": "2026-10-09"}),
        ))
        .await
        .unwrap();
        ns.create_parent_edge(CHILD, ID, InsertPosition::End)
            .await
            .unwrap();
        let journal = Arc::new(ConflictJournal::at(
            dir.path().join("j.jsonl"),
            ConflictJournal::DEFAULT_MAX_BYTES,
            notice_channel(),
        ));
        let h = real_handling(r, journal.clone());

        let res = h
            .resolve(
                SupersededEdit::new(ID, ConflictCause::Rls),
                LocalAction::DropLocal,
            )
            .await;

        assert_eq!(res, Resolution::Resolved);
        let rec = journal
            .read_all()
            .into_iter()
            .find(|e| e.node_id == CHILD)
            .expect("the properties-only node is journaled");
        assert!(
            rec.losing_properties
                .unwrap()
                .to_string()
                .contains("2026-10-09"),
            "the properties were journaled"
        );
        assert!(ns.get_node(CHILD).await.unwrap().is_none());
        assert!(ns.get_node(ID).await.unwrap().is_none());
    }

    /// A persisted date page is a cascade root like any other: its journaled child is
    /// recorded, then the child and the page go.
    #[tokio::test]
    async fn a_persisted_date_node_cascades_with_its_children() {
        const DATE: &str = "2026-10-08";
        let (r, ns, dir) = resolver("http://127.0.0.1:1".into(), true).await;
        ns.create_node(Node::new_with_id(
            DATE.into(),
            "date".into(),
            DATE.into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        child_of(&ns, CHILD, DATE, "typed under the date").await;
        let journal = Arc::new(ConflictJournal::at(
            dir.path().join("j.jsonl"),
            ConflictJournal::DEFAULT_MAX_BYTES,
            notice_channel(),
        ));
        let h = real_handling(r, journal.clone());

        let res = h
            .resolve(
                SupersededEdit::new(DATE, ConflictCause::Rls),
                LocalAction::DropLocal,
            )
            .await;

        assert_eq!(res, Resolution::Resolved);
        let rec = journal
            .read_all()
            .into_iter()
            .find(|e| e.node_id == CHILD)
            .expect("the child of the date page is journaled");
        assert_eq!(rec.losing_content.as_deref(), Some("typed under the date"));
        assert!(ns.get_node(CHILD).await.unwrap().is_none());
        // A deleted date page reads back as the synthesised virtual row, or not at all.
        assert!(
            ns.get_node(DATE)
                .await
                .unwrap()
                .is_none_or(|n| n.content == n.id && n.version <= 1),
            "the date page itself was dropped"
        );
    }

    /// A child created under a node after every check has passed, in the instant before
    /// that node's delete, is not orphaned: the delete itself refuses over a child (core
    /// looks inside its write transaction), so the node, the child and the rest are
    /// kept, and the child is still attached to the node it was created under.
    #[tokio::test]
    async fn a_child_created_after_the_last_check_is_not_orphaned() {
        let (_r, ns, _dir) = resolver("http://127.0.0.1:1".into(), true).await;
        local(&ns, ID, "parent").await;
        child_of(&ns, CHILD, ID, "journaled child").await;
        let journaled = journaled_now(&ns, &[CHILD]).await;
        let (ns2, fired) = (
            ns.clone(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        );
        let fired2 = fired.clone();

        let mut deleted = Vec::new();
        let outcome = super::super::reconnect::BEFORE_LEAF_DELETE
            .scope(
                Arc::new(move |id: String| {
                    let (ns, fired) = (ns2.clone(), fired2.clone());
                    Box::pin(async move {
                        // Only under the first leaf: CHILD is deleted first (leaves first).
                        if id == CHILD && !fired.swap(true, std::sync::atomic::Ordering::SeqCst) {
                            child_of(&ns, LATE, CHILD, "typed under the leaf").await;
                        }
                    })
                }),
                // The drop itself, so the outcome is the variant and not just a
                // pair of values a failed drop would also leave behind.
                drop_journaled_subtree_reporting(
                    &ns,
                    ID,
                    &journaled,
                    Some(&Default::default()),
                    None,
                    None,
                    true,
                    &mut deleted,
                ),
            )
            .await;

        assert!(fired.load(std::sync::atomic::Ordering::SeqCst));
        assert_eq!(outcome, JournaledDrop::Held, "the drop is held, not failed");
        assert!(deleted.is_empty(), "nothing was deleted");
        for id in [ID, CHILD, LATE] {
            assert!(ns.get_node(id).await.unwrap().is_some(), "{id} kept");
        }
        assert_eq!(
            ns.get_parent(LATE).await.unwrap().map(|p| p.id),
            Some(CHILD.to_string()),
            "the late child is still attached to its parent"
        );
    }

    /// A node deleted by someone else after the drop read it is gone, not deleted by
    /// the drop: it is not reported among the nodes this drop deleted (a report would
    /// lift the protection of a record that is not the only copy of anything).
    #[tokio::test]
    async fn a_node_gone_before_its_delete_is_not_reported_as_deleted() {
        let (r, ns, _dir) = resolver("http://127.0.0.1:1".into(), true).await;
        local(&ns, ID, "parent").await;
        child_of(&ns, CHILD, ID, "journaled child").await;
        let journaled = journaled_now(&ns, &[CHILD]).await;
        let ns2 = ns.clone();

        let (dropped, deleted) = super::super::reconnect::BEFORE_LEAF_DELETE
            .scope(
                Arc::new(move |id: String| {
                    let ns = ns2.clone();
                    Box::pin(async move {
                        if id == CHILD {
                            let v = ns.get_node(CHILD).await.unwrap().unwrap().version;
                            ns.delete_node(CHILD, v).await.unwrap();
                        }
                    })
                }),
                async {
                    r.drop_local_reporting(ID, None, &journaled, &Default::default())
                        .await
                        .unwrap()
                },
            )
            .await;

        assert!(dropped, "the rest of the subtree still goes");
        assert_eq!(deleted, Some(vec![ID.to_string()]));
        assert!(ns.get_node(ID).await.unwrap().is_none());
    }

    /// `Some(0)` means "the node was absent when the delete was pushed": a node that
    /// exists now (re-created or restored since) is left alone, and an absent one is
    /// restored from the cloud.
    #[tokio::test]
    async fn snapshot_zero_restores_only_an_absent_node() {
        let body = r#"[{"id":"00000000-0000-4000-8000-0000000000a1","node_type":"text","content":"cloud text","properties":{},"version":3,"modified_at":"2099-01-01T00:00:00Z","sync_seq":9,"is_deleted":false}]"#;
        let (r, ns, _dir) = resolver(serve_always(200, body).await, true).await;
        local(&ns, ID, "re-created by the person").await;
        assert!(!r.replace_with_cloud(ID, Some(0)).await.unwrap());
        assert_eq!(
            ns.get_node(ID).await.unwrap().unwrap().content,
            "re-created by the person"
        );

        let (r, ns, _dir) = resolver(serve_always(200, body).await, true).await;
        assert!(r.replace_with_cloud(ID, Some(0)).await.unwrap());
        assert_eq!(
            ns.get_node(ID).await.unwrap().unwrap().content,
            "cloud text"
        );
    }

    /// A virtual date row (never persisted, content == id) counts as absent for the
    /// snapshot guard, so a refused delete of a date page can still be restored.
    #[tokio::test]
    async fn snapshot_zero_treats_a_virtual_date_row_as_absent() {
        let body = r#"[{"id":"2026-10-08","node_type":"date","content":"2026-10-08","properties":{"note":"kept"},"version":3,"modified_at":"2099-01-01T00:00:00Z","sync_seq":9,"is_deleted":false}]"#;
        let (r, ns, _dir) = resolver(serve_always(200, body).await, true).await;
        assert!(
            ns.get_node("2026-10-08").await.unwrap().is_some(),
            "the virtual date row is synthesised on read"
        );
        assert!(
            r.replace_with_cloud("2026-10-08", Some(0)).await.unwrap(),
            "the cloud row was applied over the virtual date row"
        );
    }

    /// A synced date page deleted here, the delete refused: the sync mark still stands at
    /// the cloud's version, and the date id reads back as a synthesised placeholder. The
    /// page is gone all the same, so the restore goes ahead.
    #[tokio::test]
    async fn replace_restores_a_deleted_date_page_although_its_sync_mark_is_current() {
        const DAY: &str = "2026-10-08";
        let body = r#"[{"id":"2026-10-08","node_type":"date","content":"2026-10-08","properties":{"note":"kept"},"version":3,"modified_at":"2099-01-01T00:00:00Z","sync_seq":9,"is_deleted":false}]"#;
        let (r, ns, _dir) = resolver(serve_always(200, body).await, true).await;
        ns.create_node(Node::new_with_id(
            DAY.into(),
            "date".into(),
            DAY.into(),
            serde_json::json!({"note": "synced"}),
        ))
        .await
        .unwrap();
        r.sync_state.lock().await.mark_synced(DAY, 3);
        let stored = ns.get_node(DAY).await.unwrap().unwrap();
        ns.delete_node(DAY, stored.version).await.unwrap();
        assert!(!ns.is_persisted(DAY).await.unwrap(), "the page is deleted");
        assert!(
            ns.get_node(DAY).await.unwrap().is_some(),
            "the virtual date row is synthesised on read"
        );

        assert!(
            r.replace_with_cloud(DAY, Some(0)).await.unwrap(),
            "the cloud row is restored"
        );

        assert!(ns.is_persisted(DAY).await.unwrap(), "the page is back");
        let restored = ns.get_node(DAY).await.unwrap().unwrap().properties;
        assert!(
            restored.to_string().contains("kept"),
            "the cloud's row: {restored}"
        );
    }

    /// The dropped ROOT edited while its descendants are being deleted: its new text
    /// is not what the journal holds, so it is kept (the snapshot version guards it
    /// for the whole drop, not just at entry).
    #[tokio::test]
    async fn a_root_edit_during_the_drop_is_not_deleted() {
        let (r, ns, _dir) = resolver("http://127.0.0.1:1".into(), true).await;
        local(&ns, ID, "parent").await;
        child_of(&ns, CHILD, ID, "child").await;
        let journaled = journaled_now(&ns, &[CHILD]).await;
        let v = ns.get_node(ID).await.unwrap().unwrap().version;
        let ns2 = ns.clone();
        let dropped = super::super::reconnect::BEFORE_NODE_DELETE
            .scope(
                Arc::new(move |id: String| {
                    let ns = ns2.clone();
                    Box::pin(async move {
                        if id == CHILD {
                            ns.update_node(
                                ID,
                                v,
                                nodespace_core::NodeUpdate {
                                    content: Some("root, edited mid-drop".into()),
                                    ..Default::default()
                                },
                            )
                            .await
                            .unwrap();
                        }
                    })
                }),
                async {
                    r.drop_local(ID, Some(v), &journaled, &Default::default())
                        .await
                        .unwrap()
                },
            )
            .await;

        assert!(!dropped);
        assert_eq!(
            ns.get_node(ID).await.unwrap().unwrap().content,
            "root, edited mid-drop"
        );
    }

    /// The root edited AFTER the pre-check but while the first descendant is about to go
    /// stops the cascade there: no descendant is deleted around the kept root.
    #[tokio::test]
    async fn a_root_edit_mid_cascade_keeps_every_descendant() {
        let (r, ns, _dir) = resolver("http://127.0.0.1:1".into(), true).await;
        local(&ns, ID, "parent").await;
        child_of(&ns, CHILD, ID, "child").await;
        child_of(&ns, LATE, CHILD, "grandchild").await;
        let journaled = journaled_now(&ns, &[CHILD, LATE]).await;
        let v = ns.get_node(ID).await.unwrap().unwrap().version;
        let ns2 = ns.clone();
        // The grandchild is the first node reached (leaves first).
        let dropped = super::super::reconnect::BEFORE_NODE_DELETE
            .scope(
                Arc::new(move |id: String| {
                    let ns = ns2.clone();
                    Box::pin(async move {
                        if id == LATE {
                            ns.update_node(
                                ID,
                                v,
                                nodespace_core::NodeUpdate {
                                    content: Some("root, edited mid-cascade".into()),
                                    ..Default::default()
                                },
                            )
                            .await
                            .unwrap();
                        }
                    })
                }),
                async {
                    r.drop_local(ID, Some(v), &journaled, &Default::default())
                        .await
                        .unwrap()
                },
            )
            .await;

        assert!(!dropped);
        for id in [ID, CHILD, LATE] {
            assert!(
                ns.get_node(id).await.unwrap().is_some(),
                "{id} must be kept: the root was edited, so nothing may go around it"
            );
        }
    }

    /// A node deleted and created again under the same id and version is kept when the
    /// drop is handed the creation time it was journaled with (the shared crate's
    /// `Journaled` records versions only).
    #[tokio::test]
    async fn drop_local_keeps_a_node_created_again_under_the_journaled_id_and_version() {
        let (r, ns, _dir) = resolver("http://127.0.0.1:1".into(), true).await;
        local(&ns, ID, "parent").await;
        child_of(&ns, CHILD, ID, "first").await;
        let journaled = journaled_now(&ns, &[CHILD]).await;
        let real = ns.get_node(CHILD).await.unwrap().unwrap().created_at;
        let mut other_node = JournaledCreated::new();
        other_node.insert(CHILD.into(), real - ChronoDuration::seconds(60));

        assert!(
            !r.drop_local(ID, None, &journaled, &other_node)
                .await
                .unwrap(),
            "another creation time: a different node, kept"
        );
        assert!(ns.get_node(CHILD).await.unwrap().is_some());
        assert!(ns.get_node(ID).await.unwrap().is_some());

        let mut same_node = JournaledCreated::new();
        same_node.insert(CHILD.into(), real);
        assert!(r
            .drop_local(ID, None, &journaled, &same_node)
            .await
            .unwrap());
        assert!(ns.get_node(CHILD).await.unwrap().is_none());
    }

    /// The root deleted and created again under the same id while its descendants are
    /// being deleted restarts at the same version, so only its creation time (taken with
    /// the journal) tells it from the node that was recorded: its new text is in no
    /// journal entry, so the drop holds.
    #[tokio::test]
    async fn a_root_created_again_mid_cascade_is_not_deleted() {
        let (r, ns, dir) = resolver("http://127.0.0.1:1".into(), true).await;
        local(&ns, ID, "parent").await;
        child_of(&ns, CHILD, ID, "child").await;
        let journal = Arc::new(ConflictJournal::at(
            dir.path().join("j.jsonl"),
            ConflictJournal::DEFAULT_MAX_BYTES,
            notice_channel(),
        ));
        let h = ConflictHandling::new(journal, Arc::new(r));
        let v = ns.get_node(ID).await.unwrap().unwrap().version;
        let ns2 = ns.clone();
        let res = super::super::reconnect::BEFORE_NODE_DELETE
            .scope(
                Arc::new(move |id: String| {
                    let ns = ns2.clone();
                    Box::pin(async move {
                        if id == CHILD {
                            let root = ns.get_node(ID).await.unwrap().unwrap();
                            ns.delete_node(ID, root.version).await.unwrap();
                            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                            local(&ns, ID, "typed again, never journaled").await;
                        }
                    })
                }),
                h.resolve_at(
                    SupersededEdit::new(ID, ConflictCause::Rls),
                    LocalAction::DropLocal,
                    Some(v),
                ),
            )
            .await;
        assert_eq!(res, Resolution::Resolved);
        assert_eq!(
            ns.get_node(ID).await.unwrap().expect("kept").content,
            "typed again, never journaled"
        );
    }

    /// A drop held mid-cascade (the root edited) no longer pins the records of the
    /// notes that are still on disk: only the records of notes it already deleted stay
    /// protected, because those are the only copy.
    #[tokio::test]
    async fn a_held_drop_unpins_the_notes_still_on_disk() {
        let (r, ns, dir) = resolver("http://127.0.0.1:1".into(), true).await;
        local(&ns, ID, "parent").await;
        child_of(&ns, CHILD, ID, "child").await;
        child_of(&ns, LATE, CHILD, "grandchild").await;
        let journal = Arc::new(ConflictJournal::at(
            dir.path().join("j.jsonl"),
            ConflictJournal::DEFAULT_MAX_BYTES,
            notice_channel(),
        ));
        let h = ConflictHandling::new(journal.clone(), Arc::new(r));
        let ns2 = ns.clone();
        // Leaves go first: the grandchild is deleted, then the root is edited just as
        // the child is reached.
        let res = super::super::reconnect::BEFORE_NODE_DELETE
            .scope(
                Arc::new(move |id: String| {
                    let ns = ns2.clone();
                    Box::pin(async move {
                        if id == CHILD {
                            let root = ns.get_node(ID).await.unwrap().unwrap();
                            ns.update_node(
                                ID,
                                root.version,
                                nodespace_core::NodeUpdate {
                                    content: Some("root, edited mid-cascade".into()),
                                    ..Default::default()
                                },
                            )
                            .await
                            .unwrap();
                        }
                    })
                }),
                h.resolve(
                    SupersededEdit::new(ID, ConflictCause::Rls),
                    LocalAction::DropLocal,
                ),
            )
            .await;
        assert_eq!(res, Resolution::Resolved);
        assert!(ns.get_node(LATE).await.unwrap().is_none(), "deleted");
        assert!(ns.get_node(CHILD).await.unwrap().is_some(), "kept");
        assert_eq!(
            journal.protected_in(&format!("drop:{ID}")),
            [LATE.to_string()].into_iter().collect(),
            "only the deleted grandchild's record is still the only copy"
        );
    }

    /// What an earlier unfinished attempt protected is never narrowed by a later one: a
    /// note it deleted and that was created again under the same id still has the
    /// earlier record as the only copy of the text that was deleted.
    #[tokio::test]
    async fn a_held_drop_never_unpins_what_an_earlier_attempt_held() {
        let (r, ns, dir) = resolver("http://127.0.0.1:1".into(), true).await;
        local(&ns, ID, "parent").await;
        child_of(&ns, CHILD, ID, "child (created again)").await;
        let journal = Arc::new(ConflictJournal::at(
            dir.path().join("j.jsonl"),
            ConflictJournal::DEFAULT_MAX_BYTES,
            notice_channel(),
        ));
        journal
            .protect(&format!("drop:{ID}"), [CHILD.to_string()])
            .unwrap();
        let h = ConflictHandling::new(journal.clone(), Arc::new(r));
        // Held at the child: a node under it appears after the journaling passes.
        let ns2 = ns.clone();
        let res = super::super::reconnect::BEFORE_NODE_DELETE
            .scope(
                Arc::new(move |id: String| {
                    let ns = ns2.clone();
                    Box::pin(async move {
                        if id == CHILD {
                            child_of(&ns, LATE, CHILD, "typed in the gap").await;
                        }
                    })
                }),
                h.resolve(
                    SupersededEdit::new(ID, ConflictCause::Rls),
                    LocalAction::DropLocal,
                ),
            )
            .await;
        assert_eq!(res, Resolution::Resolved);
        assert!(ns.get_node(CHILD).await.unwrap().is_some(), "held");
        assert!(
            journal.protected_in(&format!("drop:{ID}")).contains(CHILD),
            "the earlier attempt's protection stands"
        );
    }

    /// Delegates to the real resolver but, right before the drop reports which notes
    /// are still on disk, deletes each of `redo` and creates it again (with `stamp` as its
    /// creation time when given): a person or a cloud upsert putting a note back under an
    /// id the cascade deleted, or replacing one it had not reached yet.
    struct RecreateBeforeUnpin {
        inner: DaemonLocalResolver,
        redo: Vec<(String, Option<chrono::DateTime<Utc>>)>,
    }

    impl LocalResolver for RecreateBeforeUnpin {
        fn identity_active(&self) -> nodespace_sync::conflict_handling::BoxFut<'_, bool> {
            self.inner.identity_active()
        }
        fn replace_with_cloud<'a>(
            &'a self,
            node_id: &'a str,
            at_version: Option<i64>,
        ) -> nodespace_sync::conflict_handling::BoxFut<'a, Result<bool>> {
            self.inner.replace_with_cloud(node_id, at_version)
        }
        fn drop_preview<'a>(
            &'a self,
            node_id: &'a str,
        ) -> nodespace_sync::conflict_handling::BoxFut<'a, Result<Vec<LostNode>>> {
            self.inner.drop_preview(node_id)
        }
        fn drop_local<'a>(
            &'a self,
            node_id: &'a str,
            at_version: Option<i64>,
            journaled: &'a Journaled,
            created: &'a JournaledCreated,
        ) -> nodespace_sync::conflict_handling::BoxFut<'a, Result<bool>> {
            self.inner
                .drop_local(node_id, at_version, journaled, created)
        }
        fn drop_local_reporting<'a>(
            &'a self,
            node_id: &'a str,
            at_version: Option<i64>,
            journaled: &'a Journaled,
            created: &'a JournaledCreated,
        ) -> nodespace_sync::conflict_handling::BoxFut<'a, Result<(bool, Option<Vec<String>>)>>
        {
            self.inner
                .drop_local_reporting(node_id, at_version, journaled, created)
        }
        fn root_created_at<'a>(
            &'a self,
            node_id: &'a str,
            at_version: Option<i64>,
        ) -> nodespace_sync::conflict_handling::BoxFut<'a, Result<Option<chrono::DateTime<Utc>>>>
        {
            self.inner.root_created_at(node_id, at_version)
        }
        fn still_present<'a>(
            &'a self,
            node_id: &'a str,
            journaled: &'a Journaled,
            created: &'a JournaledCreated,
        ) -> nodespace_sync::conflict_handling::BoxFut<'a, Vec<String>> {
            Box::pin(async move {
                let ns = &self.inner.ns;
                for (id, _) in &self.redo {
                    if let Some(n) = ns.get_node(id).await.unwrap() {
                        ns.delete_node(id, n.version).await.unwrap();
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    let node = Node::new_with_id(
                        id.clone(),
                        "text".into(),
                        "put back".into(),
                        serde_json::json!({}),
                    );
                    ns.create_node(node).await.unwrap();
                    ns.create_parent_edge(id, node_id, InsertPosition::End)
                        .await
                        .unwrap();
                }
                let mut present = self.inner.still_present(node_id, journaled, created).await;
                // Core stamps a node created now with the current time, so a note put
                // back with the SAME creation time cannot be built; a `Some` stamp makes
                // the resolver report it as present, which is what equal stamps do.
                for (id, stamp) in &self.redo {
                    if stamp.is_some() && !present.contains(id) {
                        present.push(id.clone());
                    }
                }
                present
            })
        }
    }

    type FirstHook = Arc<
        dyn Fn(String) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
            + Send
            + Sync,
    >;

    /// Edits the root the first time any node is about to be checked (or only when `only`
    /// is reached), so the cascade holds there.
    fn edit_root_hook(ns: &Arc<NodeService>, only: Option<&'static str>) -> FirstHook {
        let ns = ns.clone();
        let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        Arc::new(move |id: String| {
            let (ns, fired) = (ns.clone(), fired.clone());
            Box::pin(async move {
                if only.is_some_and(|o| o != id)
                    || fired.swap(true, std::sync::atomic::Ordering::SeqCst)
                {
                    return;
                }
                let root = ns.get_node(ID).await.unwrap().unwrap();
                ns.update_node(
                    ID,
                    root.version,
                    nodespace_core::NodeUpdate {
                        content: Some("root, edited mid-cascade".into()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            })
        })
    }

    /// A note the cascade deleted keeps its record pinned even when something with the
    /// SAME creation time stands under its id again by the time protection is narrowed:
    /// its record is the only copy of the text that was deleted.
    #[tokio::test]
    async fn a_deleted_note_put_back_with_the_same_stamp_stays_pinned() {
        let (r, ns, dir) = resolver("http://127.0.0.1:1".into(), true).await;
        local(&ns, ID, "parent").await;
        child_of(&ns, CHILD, ID, "child").await;
        child_of(&ns, LATE, CHILD, "grandchild").await;
        let stamp = ns.get_node(LATE).await.unwrap().unwrap().created_at;
        let journal = Arc::new(ConflictJournal::at(
            dir.path().join("j.jsonl"),
            ConflictJournal::DEFAULT_MAX_BYTES,
            notice_channel(),
        ));
        let h = ConflictHandling::new(
            journal.clone(),
            Arc::new(RecreateBeforeUnpin {
                inner: r,
                redo: vec![(LATE.to_string(), Some(stamp))],
            }),
        );
        let hook = edit_root_hook(&ns, Some(CHILD));
        let res = super::super::reconnect::BEFORE_NODE_DELETE
            .scope(
                hook,
                h.resolve(
                    SupersededEdit::new(ID, ConflictCause::Rls),
                    LocalAction::DropLocal,
                ),
            )
            .await;
        assert_eq!(res, Resolution::Resolved);
        assert!(ns.get_node(LATE).await.unwrap().is_some(), "put back");
        assert!(
            journal.protected_in(&format!("drop:{ID}")).contains(LATE),
            "the deleted grandchild's record is still the only copy"
        );
    }

    /// A note this attempt did not delete but that was replaced (deleted and created
    /// again, so another creation time) before protection is narrowed stays pinned: the
    /// record holds text that no longer stands anywhere. The others are unpinned.
    #[tokio::test]
    async fn a_note_put_back_with_another_stamp_stays_pinned() {
        let (r, ns, dir) = resolver("http://127.0.0.1:1".into(), true).await;
        local(&ns, ID, "parent").await;
        child_of(&ns, CHILD, ID, "child").await;
        child_of(&ns, LATE, ID, "sibling").await;
        let journal = Arc::new(ConflictJournal::at(
            dir.path().join("j.jsonl"),
            ConflictJournal::DEFAULT_MAX_BYTES,
            notice_channel(),
        ));
        let h = ConflictHandling::new(
            journal.clone(),
            Arc::new(RecreateBeforeUnpin {
                inner: r,
                redo: vec![(LATE.to_string(), None)],
            }),
        );
        // Holds at the very first node: nothing is deleted by this attempt.
        let hook = edit_root_hook(&ns, None);
        let res = super::super::reconnect::BEFORE_NODE_DELETE
            .scope(
                hook,
                h.resolve(
                    SupersededEdit::new(ID, ConflictCause::Rls),
                    LocalAction::DropLocal,
                ),
            )
            .await;
        assert_eq!(res, Resolution::Resolved);
        assert!(ns.get_node(CHILD).await.unwrap().is_some());
        assert_eq!(
            journal.protected_in(&format!("drop:{ID}")),
            [LATE.to_string()].into_iter().collect(),
            "only the replaced note stays pinned"
        );
    }

    /// The snapshot's creation time is compared with the node now: a root deleted and
    /// created again between the snapshot and the drop (version restarted below the
    /// snapshot's) is left alone, and nothing is journaled for it.
    #[tokio::test]
    async fn a_root_created_again_since_the_snapshot_is_left_alone() {
        let (r, ns, dir) = resolver("http://127.0.0.1:1".into(), true).await;
        local(&ns, ID, "parent").await;
        let snap = ns.get_node(ID).await.unwrap().unwrap();
        let journal = Arc::new(ConflictJournal::at(
            dir.path().join("j.jsonl"),
            ConflictJournal::DEFAULT_MAX_BYTES,
            notice_channel(),
        ));
        let h = ConflictHandling::new(journal.clone(), Arc::new(r));
        ns.delete_node(ID, snap.version).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        local(&ns, ID, "typed again").await;
        let edit = SupersededEdit::new(ID, ConflictCause::Rls).losing(
            Some(snap.content.clone()),
            Some(snap.properties.clone()),
            Some(snap.modified_at),
        );
        let res = h
            .resolve_at_stamped(
                edit.clone(),
                LocalAction::DropLocal,
                Some(snap.version),
                Some(snap.created_at),
            )
            .await;
        assert_eq!(res, Resolution::JournalFailed);
        assert_eq!(
            ns.get_node(ID).await.unwrap().unwrap().content,
            "typed again"
        );
        assert!(journal.read_all().is_empty());

        // The same call with the node's own creation time drops it.
        let now = ns.get_node(ID).await.unwrap().unwrap();
        let res = h
            .resolve_at_stamped(
                edit,
                LocalAction::DropLocal,
                Some(now.version),
                Some(now.created_at),
            )
            .await;
        assert_eq!(res, Resolution::Resolved);
        assert!(ns.get_node(ID).await.unwrap().is_none());
    }

    /// Delegates to the real resolver and counts the enumerations that start.
    struct CountPreviews {
        inner: DaemonLocalResolver,
        previews: std::sync::atomic::AtomicUsize,
    }

    impl LocalResolver for CountPreviews {
        fn identity_active(&self) -> nodespace_sync::conflict_handling::BoxFut<'_, bool> {
            self.inner.identity_active()
        }
        fn replace_with_cloud<'a>(
            &'a self,
            node_id: &'a str,
            at_version: Option<i64>,
        ) -> nodespace_sync::conflict_handling::BoxFut<'a, Result<bool>> {
            self.inner.replace_with_cloud(node_id, at_version)
        }
        fn drop_preview<'a>(
            &'a self,
            node_id: &'a str,
        ) -> nodespace_sync::conflict_handling::BoxFut<'a, Result<Vec<LostNode>>> {
            self.previews
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.drop_preview(node_id)
        }
        fn drop_local<'a>(
            &'a self,
            node_id: &'a str,
            at_version: Option<i64>,
            journaled: &'a Journaled,
            created: &'a JournaledCreated,
        ) -> nodespace_sync::conflict_handling::BoxFut<'a, Result<bool>> {
            self.inner
                .drop_local(node_id, at_version, journaled, created)
        }
        fn drop_local_reporting<'a>(
            &'a self,
            node_id: &'a str,
            at_version: Option<i64>,
            journaled: &'a Journaled,
            created: &'a JournaledCreated,
        ) -> nodespace_sync::conflict_handling::BoxFut<'a, Result<(bool, Option<Vec<String>>)>>
        {
            self.inner
                .drop_local_reporting(node_id, at_version, journaled, created)
        }
        fn root_created_at<'a>(
            &'a self,
            node_id: &'a str,
            at_version: Option<i64>,
        ) -> nodespace_sync::conflict_handling::BoxFut<'a, Result<Option<chrono::DateTime<Utc>>>>
        {
            self.inner.root_created_at(node_id, at_version)
        }
        fn root_exists<'a>(
            &'a self,
            node_id: &'a str,
        ) -> nodespace_sync::conflict_handling::BoxFut<'a, Result<bool>> {
            self.inner.root_exists(node_id)
        }
        fn still_present<'a>(
            &'a self,
            node_id: &'a str,
            journaled: &'a Journaled,
            created: &'a JournaledCreated,
        ) -> nodespace_sync::conflict_handling::BoxFut<'a, Vec<String>> {
            self.inner.still_present(node_id, journaled, created)
        }
    }

    /// Two resolves of the same node's drop at once run one after the other: while the
    /// first sits inside its cascade (parked before the first delete), the second has
    /// not started to enumerate or protect; once the first finishes, the second runs.
    #[tokio::test]
    async fn two_drops_of_one_node_do_not_interleave() {
        use std::sync::atomic::Ordering;
        use tokio::sync::Notify;

        let (r, ns, dir) = resolver("http://127.0.0.1:1".into(), true).await;
        local(&ns, ID, "parent").await;
        child_of(&ns, CHILD, ID, "child").await;
        let journal = Arc::new(ConflictJournal::at(
            dir.path().join("j.jsonl"),
            ConflictJournal::DEFAULT_MAX_BYTES,
            notice_channel(),
        ));
        let counting = Arc::new(CountPreviews {
            inner: r,
            previews: Default::default(),
        });
        let h = ConflictHandling::new(journal, counting.clone());
        let parked = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let (p2, r2) = (parked.clone(), release.clone());
        let first = super::super::reconnect::BEFORE_NODE_DELETE.scope(
            Arc::new(move |id: String| {
                let (p, r) = (p2.clone(), r2.clone());
                Box::pin(async move {
                    if id == CHILD {
                        p.notify_one();
                        r.notified().await;
                    }
                })
            }),
            h.resolve(
                SupersededEdit::new(ID, ConflictCause::Rls),
                LocalAction::DropLocal,
            ),
        );
        let second = h.resolve(
            SupersededEdit::new(ID, ConflictCause::Rls),
            LocalAction::DropLocal,
        );
        tokio::pin!(first);
        tokio::pin!(second);
        tokio::select! {
            _ = &mut first => panic!("the first resolve finished before it parked"),
            _ = parked.notified() => {}
        }
        let at_park = counting.previews.load(Ordering::SeqCst);
        assert!(at_park >= 1);
        tokio::select! {
            _ = &mut second => panic!("the second resolve finished while the first was parked"),
            _ = tokio::time::sleep(Duration::from_millis(200)) => {}
        }
        assert_eq!(
            counting.previews.load(Ordering::SeqCst),
            at_park,
            "the second resolve must not enumerate while the first is mid-cascade"
        );
        release.notify_one();
        let (a, b) = tokio::join!(first, second);
        assert_eq!((a, b), (Resolution::Resolved, Resolution::Resolved));
        assert!(ns.get_node(ID).await.unwrap().is_none());
    }

    /// The preview carries each node's creation time for the journaling pass.
    #[tokio::test]
    async fn drop_preview_reports_the_creation_time() {
        let (r, ns, _dir) = resolver("http://127.0.0.1:1".into(), true).await;
        local(&ns, ID, "parent").await;
        child_of(&ns, CHILD, ID, "first").await;
        let real = ns.get_node(CHILD).await.unwrap().unwrap().created_at;
        let nodes = r.drop_preview(ID).await.unwrap();
        assert_eq!(nodes.len(), 1);
        assert_eq!(nodes[0].created_at, Some(real));
    }

    /// Snapshot 0 means "absent". A date row the person has written since is a stored
    /// row even when its content is still the bare date (what a heuristic on the content
    /// takes for a virtual row), so it has moved past the snapshot: a replace and a drop
    /// leave it alone. A date row that is not stored is absent and may be restored.
    #[tokio::test]
    async fn a_persisted_date_row_with_untouched_content_is_past_snapshot_zero() {
        const DATE: &str = "2026-10-08";
        let body = r#"[{"id":"2026-10-08","node_type":"date","content":"2026-10-08","properties":{"note":"cloud"},"version":3,"modified_at":"2099-01-01T00:00:00Z","sync_seq":9,"is_deleted":false}]"#;
        let (r, ns, _dir) = resolver(serve_always(200, body).await, true).await;
        // Not stored: the synthesised row is no row.
        assert!(ns.get_node(DATE).await.unwrap().is_some());
        assert!(!r.moved_past(DATE, Some(0)).await);

        ns.create_node(Node::new_with_id(
            DATE.into(),
            "date".into(),
            DATE.into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        assert_eq!(ns.get_node(DATE).await.unwrap().unwrap().content, DATE);

        assert!(
            r.moved_past(DATE, Some(0)).await,
            "a stored row is not absent"
        );
        assert!(!r.replace_with_cloud(DATE, Some(0)).await.unwrap());
        assert!(!r
            .drop_local(DATE, Some(0), &Journaled::new(), &Default::default())
            .await
            .unwrap());
        assert!(
            ns.is_persisted(DATE).await.unwrap(),
            "neither the replace nor the drop touched the stored date row"
        );
        assert!(ns
            .get_node(DATE)
            .await
            .unwrap()
            .unwrap()
            .properties
            .get("note")
            .is_none());
    }

    /// The virtual-date exemption applies to snapshot 0 only: with any other
    /// snapshot a date row that moved past it is left alone.
    #[tokio::test]
    async fn a_date_row_past_a_nonzero_snapshot_is_left_alone() {
        let (r, ns, _dir) = resolver("http://127.0.0.1:1".into(), true).await;
        // Snapshot 0 ("absent") exempts the not-yet-persisted date row.
        assert!(!r.moved_past("2026-10-08", Some(0)).await);
        // The person then writes the date page: a persisted row past snapshot v.
        ns.create_node(Node::new_with_id(
            "2026-10-08".into(),
            "date".into(),
            "2026-10-08".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        let v = ns.get_node("2026-10-08").await.unwrap().unwrap().version;
        ns.update_node(
            "2026-10-08",
            v,
            nodespace_core::NodeUpdate {
                properties: Some(serde_json::json!({"note": "typed"})),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert!(r.moved_past("2026-10-08", Some(v)).await);
        assert!(!r
            .drop_local(
                "2026-10-08",
                Some(v),
                &Journaled::new(),
                &Default::default()
            )
            .await
            .unwrap());
        assert!(ns.get_node("2026-10-08").await.unwrap().is_some());
    }

    /// A pull apply that arrives while a forced replace sits between its sync-point
    /// check and its write must wait for the replace to finish (check, write and
    /// mark are one step), and then apply: the newer cloud content survives and the
    /// sync mark does not regress.
    #[tokio::test]
    async fn a_pull_landing_mid_replace_waits_and_the_newer_version_survives() {
        use super::super::apply::{DaemonApply, EdgeCache};
        use nodespace_sync::pull::supabase::{ApplySupabase, RemoteApply};
        use std::sync::atomic::{AtomicBool, Ordering};

        let body = r#"[{"id":"00000000-0000-4000-8000-0000000000a1","node_type":"text","content":"cloud v5","properties":{},"version":5,"modified_at":"2099-01-01T00:00:00Z","sync_seq":9,"is_deleted":false}]"#;
        let (r, ns, _dir) = resolver(serve_always(200, body).await, true).await;
        local(&ns, ID, "mine").await;
        let snapshot = ns.get_node(ID).await.unwrap().unwrap().version;
        let apply = Arc::new(DaemonApply {
            ns: ns.clone(),
            sync_state: r.sync_state.clone(),
            pending_edges: Arc::new(Mutex::new(Default::default())),
            order_cache: Arc::new(Mutex::new(EdgeCache::default())),
            gap_catch_up: Arc::new(tokio::sync::Notify::new()),
        });
        let pull_finished = Arc::new(AtomicBool::new(false));
        let pull_handle: Arc<std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>> =
            Arc::new(std::sync::Mutex::new(None));
        let blocked = Arc::new(AtomicBool::new(false));

        let hook: StepHook = {
            let (apply, finished, handle, blocked) = (
                apply.clone(),
                pull_finished.clone(),
                pull_handle.clone(),
                blocked.clone(),
            );
            Arc::new(move || {
                let (apply, finished, handle, blocked) = (
                    apply.clone(),
                    finished.clone(),
                    handle.clone(),
                    blocked.clone(),
                );
                Box::pin(async move {
                    let row = RemoteApply::NodeUpsert {
                        node: Box::new(
                            serde_json::from_value(serde_json::json!({
                                "id": ID, "node_type": "text", "content": "cloud v9",
                                "properties": {}, "version": 9,
                                "modified_at": "2099-06-01T00:00:00Z",
                                "sync_seq": 12, "is_deleted": false
                            }))
                            .unwrap(),
                        ),
                    };
                    let f = finished.clone();
                    *handle.lock().unwrap() = Some(tokio::spawn(async move {
                        apply.apply(row).await.unwrap();
                        f.store(true, Ordering::SeqCst);
                    }));
                    // Give the pull ample time to run: it must be parked on the gate.
                    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                    blocked.store(!finished.load(Ordering::SeqCst), Ordering::SeqCst);
                })
            })
        };

        let replaced = BETWEEN_CHECK_AND_WRITE
            .scope(hook, r.replace_with_cloud(ID, Some(snapshot)))
            .await
            .unwrap();
        assert!(replaced);
        assert!(
            blocked.load(Ordering::SeqCst),
            "the pull apply must wait for the replace's write and mark"
        );
        let mark_after_replace = r
            .sync_state
            .lock()
            .await
            .get_node_state(ID)
            .map_or(0, |s| s.last_synced_cloud_version);

        let h = pull_handle.lock().unwrap().take().unwrap();
        h.await.unwrap();

        assert_eq!(
            ns.get_node(ID).await.unwrap().unwrap().content,
            "cloud v9",
            "the newer cloud version survives"
        );
        let mark_after_pull = r
            .sync_state
            .lock()
            .await
            .get_node_state(ID)
            .map_or(0, |s| s.last_synced_cloud_version);
        assert!(
            mark_after_pull >= mark_after_replace && mark_after_pull > 0,
            "the sync mark does not regress ({mark_after_replace} -> {mark_after_pull})"
        );
    }

    /// Without a snapshot version (nothing but the gate protects the write), a pull
    /// that lands mid-replace must still end up winning: the replace writes first,
    /// the pull applies after it and the newer cloud content is what remains.
    #[tokio::test]
    async fn without_a_snapshot_the_gate_alone_keeps_the_newer_pull() {
        use super::super::apply::{DaemonApply, EdgeCache};
        use nodespace_sync::pull::supabase::{ApplySupabase, RemoteApply};
        let body = r#"[{"id":"00000000-0000-4000-8000-0000000000a1","node_type":"text","content":"cloud v5","properties":{},"version":5,"modified_at":"2099-01-01T00:00:00Z","sync_seq":9,"is_deleted":false}]"#;
        let (r, ns, _dir) = resolver(serve_always(200, body).await, true).await;
        local(&ns, ID, "mine").await;
        let apply = Arc::new(DaemonApply {
            ns: ns.clone(),
            sync_state: r.sync_state.clone(),
            pending_edges: Arc::new(Mutex::new(Default::default())),
            order_cache: Arc::new(Mutex::new(EdgeCache::default())),
            gap_catch_up: Arc::new(tokio::sync::Notify::new()),
        });
        let handle: Arc<std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>> =
            Arc::new(std::sync::Mutex::new(None));
        let hook: StepHook = {
            let (apply, handle) = (apply.clone(), handle.clone());
            Arc::new(move || {
                let (apply, handle) = (apply.clone(), handle.clone());
                Box::pin(async move {
                    let row = RemoteApply::NodeUpsert {
                        node: Box::new(
                            serde_json::from_value(serde_json::json!({
                                "id": ID, "node_type": "text", "content": "cloud v9",
                                "properties": {}, "version": 9,
                                "modified_at": "2099-06-01T00:00:00Z",
                                "sync_seq": 12, "is_deleted": false
                            }))
                            .unwrap(),
                        ),
                    };
                    *handle.lock().unwrap() = Some(tokio::spawn(async move {
                        apply.apply(row).await.unwrap();
                    }));
                    // Let the pull run as far as it can.
                    for _ in 0..50 {
                        tokio::task::yield_now().await;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                })
            })
        };

        BETWEEN_CHECK_AND_WRITE
            .scope(hook, r.replace_with_cloud(ID, None))
            .await
            .unwrap();
        let h = handle.lock().unwrap().take().unwrap();
        h.await.unwrap();

        assert_eq!(
            ns.get_node(ID).await.unwrap().unwrap().content,
            "cloud v9",
            "the older cloud version must not be written over the newer pull"
        );
    }

    /// The conflict drop is exempt from the access gate (a refused edit is exactly
    /// when it runs): a tenant that refuses every delete is never asked.
    #[tokio::test]
    async fn a_conflict_drop_bypasses_the_access_gate() {
        use crate::cloud_sync::subtree_gate::test_support::{
            http_response, mock_postgrest, signed_in_gate,
        };
        let (r, ns, _dir) = resolver("http://127.0.0.1:1".into(), true).await;
        let body = r#"{"code":"42501","message":"cannot delete a node you cannot access","hint":"access_refused"}"#;
        let (addr, mut req_rx) = mock_postgrest(http_response("403 Forbidden", body)).await;
        ns.set_subtree_access_gate(Arc::new(signed_in_gate(format!("http://{addr}")).await));
        local(&ns, ID, "parent").await;
        child_of(&ns, CHILD, ID, "child").await;
        let journaled = journaled_now(&ns, &[CHILD]).await;
        let v = ns.get_node(ID).await.unwrap().unwrap().version;

        assert!(r
            .drop_local(ID, Some(v), &journaled, &Default::default())
            .await
            .unwrap());
        assert!(ns.get_node(ID).await.unwrap().is_none());
        assert!(req_rx.try_recv().is_err(), "the gate must not be asked");
    }
}
