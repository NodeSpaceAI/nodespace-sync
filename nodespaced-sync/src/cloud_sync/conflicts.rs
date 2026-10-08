//! The daemon's half of conflict resolution: bringing the LOCAL node into line with
//! the cloud once a write has lost (ADR-026 as amended, ADR-096 §7). The push paths
//! decide and journal ([`nodespace_sync::conflict_handling`]); this file replaces or
//! drops the node.

use std::sync::Arc;
use std::time::Duration;

use crate::auth::TokenStore;
use anyhow::{Context, Result};
use nodespace_core::NodeService;
use nodespace_sync::conflict_handling::{BoxFut, LocalResolver};
use nodespace_sync::pull::replay::replay_nodes_by_ids;
use nodespace_sync::pull::supabase::{synced_mark_version, RemoteApply};
use nodespace_sync::state::SyncStateManager;
use tokio::sync::Mutex;
use tracing::{debug, info};

use super::apply::{apply_node_upsert_forced, reconcile_mentions, UpsertApplied};
use super::orchestrator::detect_terminal_state;
use super::reconnect::drop_collection_subtree;
use super::SyncConfig;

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
                debug!(node_id, local = n.version, snapshot = at, "conflict resolve: the local node moved past the journaled snapshot — leaving it");
                true
            }
            _ => false,
        }
    }

    fn http() -> reqwest::Client {
        reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new())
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
                &Self::http(),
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
            let core = node.to_core_node();
            // Floor: if this device has already recorded a sync point at or past this
            // cloud version (the pull applied it, or a newer one, while we were
            // reading), a forced write would regress the row.
            let recorded = self
                .sync_state
                .lock()
                .await
                .get_node_state(node_id)
                .map_or(0, |s| s.last_synced_cloud_version);
            if recorded >= core.version.max(0) as u64 {
                debug!(
                    node_id,
                    "conflict replace: the pull already applied this cloud version"
                );
                return Ok(false);
            }
            let outcome = apply_node_upsert_forced(&self.ns, &core.id, &core, core.version)
                .await
                .context("replace the local node with the cloud version")?;
            reconcile_mentions(&self.ns, &core.id, &core.content).await;
            if let UpsertApplied::Written(landed) = outcome {
                // The local row now holds exactly the cloud content: record the sync
                // point in LOCAL version space, as the pull apply does.
                self.sync_state.lock().await.mark_synced(
                    &core.id,
                    synced_mark_version(landed.max(0) as u64, core.version.max(0) as u64),
                );
                info!(
                    node_id,
                    "conflict resolved: the cloud version replaced the local node"
                );
            }
            Ok(true)
        })
    }

    fn drop_local<'a>(
        &'a self,
        node_id: &'a str,
        at_version: Option<i64>,
    ) -> BoxFut<'a, Result<bool>> {
        Box::pin(async move {
            if self.moved_past(node_id, at_version).await {
                return Ok(false);
            }
            if self.ns.get_node(node_id).await.ok().flatten().is_none() {
                return Ok(false);
            }
            // The same subtree drop a lost-access collection gets, bypassing the
            // access gate that would (correctly) refuse a peer's delete.
            if drop_collection_subtree(&self.ns, node_id).await {
                info!(node_id, "conflict resolved: the local node was dropped");
                Ok(true)
            } else {
                anyhow::bail!("dropping the local subtree of {node_id} did not fully succeed")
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
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// A PostgREST stand-in that answers EVERY request with `(status, body)`.
    async fn serve_always(status: u16, body: &'static str) -> String {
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
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .unwrap()
                .with_client("sync-service"),
        );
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

        assert!(r.drop_local(ID, None).await.unwrap());

        assert!(ns.get_node(ID).await.unwrap().is_none());
        assert!(
            ns.get_node(CHILD).await.unwrap().is_none(),
            "subtree dropped"
        );
        assert!(
            !r.drop_local(ID, None).await.unwrap(),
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
        assert!(!r.drop_local(ID, Some(v - 1)).await.unwrap());
        assert_eq!(ns.get_node(ID).await.unwrap().unwrap().content, "mine");
        assert!(r.drop_local(ID, Some(v)).await.unwrap());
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
}
