//! Core→Sync migration orchestrator (T16) — scan local nodes → bulk-push them to
//! Supabase → verify counts, emitting [`MigrationEvent`]s over an mpsc channel for
//! the gRPC layer to forward.
//!
//! Replaces the old SurrealDB `access_tags` stamping: under ADR-036, Postgres RLS
//! and `member_of` edges replace Stamped ACL, so the migration is a straight push
//! of every local node into the owner's collection (the per-item helpers live in
//! [`super::push`]). The plan owns no gRPC types; the nodespaced-sync handler maps
//! [`MigrationPhase`] onto the `MigrationProgressEvent::Phase` proto enum.

use anyhow::{anyhow, bail, Context, Result};
use nodespace_core::NodeService;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use std::collections::HashSet;

use crate::built_in_policy::Verdict as BuiltInVerdict;
use crate::migration::push::{
    is_migratable_id, is_unclassified_ai_chat_rejection, push_children_edges_except, push_node,
    NodePushOutcome,
};
use crate::migration::verify::{verify_counts, VerifyReport};
use crate::push::postgrest::PostgrestWriter;

/// Phases surfaced to the caller. Maps onto the
/// `nodespace.sync.v1.MigrationProgressEvent.Phase` proto enum at the gRPC
/// boundary (the proto names are kept to avoid a cross-repo break with the
/// frontend; `Stamping` is repurposed as the push phase, `Verifying` maps to the
/// proto's `UPLOADING`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MigrationPhase {
    /// Counting local nodes; nothing pushed yet.
    Scanning,
    /// Pushing nodes / `has_child` edges to cloud.
    Stamping,
    /// Push done; verifying cloud vs local counts.
    Verifying,
    /// Migration finished; cloud now carries the user's data.
    Done,
    /// Count mismatch — the push was incomplete.
    Error,
}

#[derive(Debug, Clone)]
pub struct MigrationEvent {
    pub phase: MigrationPhase,
    pub processed: i64,
    pub total: i64,
    pub detail: String,
}

impl MigrationEvent {
    fn scanning(migratable: usize, non_migratable: usize) -> Self {
        Self {
            phase: MigrationPhase::Scanning,
            processed: 0,
            total: migratable as i64,
            detail: format!(
                "{migratable} migratable nodes ({non_migratable} non-UUID system/date nodes skipped)"
            ),
        }
    }
    fn pushed_nodes(t: &NodeTally, total: usize) -> Self {
        let NodeTally {
            pushed,
            already_present,
            rls_rejected,
            ref classification_refused,
        } = *t;
        Self {
            phase: MigrationPhase::Stamping,
            processed: (pushed + already_present) as i64,
            total: total as i64,
            detail: format!(
                "pushed {pushed} nodes ({already_present} already present, {rls_rejected} RLS-rejected, {} ai-chats refused as unclassified)",
                classification_refused.len()
            ),
        }
    }
    fn pushed_edges(edges: usize) -> Self {
        Self {
            phase: MigrationPhase::Stamping,
            processed: edges as i64,
            total: edges as i64,
            detail: format!("pushed {edges} has_child edges"),
        }
    }
    fn verifying(v: &VerifyReport) -> Self {
        let ok = v.ok();
        Self {
            phase: if ok {
                MigrationPhase::Verifying
            } else {
                MigrationPhase::Error
            },
            processed: v.cloud_present as i64,
            total: v.local_total as i64,
            detail: if ok {
                format!(
                    "verified: all {} migrated nodes present in cloud",
                    v.local_total
                )
            } else {
                format!(
                    "incomplete: {} of {} migrated nodes present in cloud (delta {})",
                    v.cloud_present,
                    v.local_total,
                    v.delta()
                )
            },
        }
    }
    fn done(r: &MigrationReport) -> Self {
        let skipped = r.non_migratable_skipped;
        let mut tail = if skipped > 0 {
            format!("; {skipped} non-UUID nodes (incl. date pages) could not be migrated")
        } else {
            String::new()
        };
        if r.chats_kept_on_device > 0 {
            tail.push_str(&format!(
                "; {} AI chats kept on this device",
                r.chats_kept_on_device
            ));
        }
        if r.built_in_kept_on_device > 0 {
            tail.push_str(&format!(
                "; {} built-in items kept on this device",
                r.built_in_kept_on_device
            ));
        }
        Self {
            phase: MigrationPhase::Done,
            processed: r.verify.cloud_present as i64,
            total: r.local_total as i64,
            detail: format!(
                "migration complete — {} nodes, {} edges in cloud{tail}",
                r.verify.cloud_present, r.edges_pushed
            ),
        }
    }
}

/// Static inputs for one migration run.
#[derive(Debug, Clone)]
pub struct MigrationConfig {
    /// Collection every migrated node is bound to (atomic node+`member_of`). Must
    /// already exist in cloud (provisioned/seeded before the migration).
    pub collection: String,
    /// A local node that never leaves the device (a member's seeded person).
    pub exclude_node: Option<String>,
}

/// Outcome of a migration run. Surfaces every class of dropped/skipped node so
/// the caller can tell the user "N nodes couldn't be migrated" rather than
/// reporting an unqualified success.
#[derive(Debug, Clone)]
pub struct MigrationReport {
    /// Migratable (UUID-keyed) local nodes — what we attempted to push.
    pub local_total: usize,
    /// Local nodes excluded at scan because their id isn't a UUID (system/config
    /// scaffolding, date pages). NOT migrated — surfaced so they aren't silent.
    pub non_migratable_skipped: usize,
    /// Newly inserted into cloud.
    pub pushed: usize,
    /// Already in cloud (benign idempotent re-run skip).
    pub already_present: usize,
    /// Rejected by RLS — did NOT land. A real drop.
    pub rls_rejected: usize,
    /// Ids of `ai-chat` nodes the cloud still refused (`23514`, not classified
    /// into a restricted collection) after the retry pass — did NOT land. They
    /// stay unsynced locally, so a later connect-heal sweep retries them; their
    /// `has_child` edges were not pushed.
    pub classification_refused: Vec<String>,
    pub edges_pushed: usize,
    /// AI chats, and nodes under one, left out of the migration because chat sync is
    /// off. Not counted in `local_total` or the verification; reported as kept on
    /// this device.
    pub chats_kept_on_device: usize,
    /// Core's built-in items (and anything filed under one), and nodes the local store
    /// could not classify, left out of the migration: they never reach the cloud. Not
    /// counted in `local_total` or the verification.
    pub built_in_kept_on_device: usize,
    pub verify: VerifyReport,
}

impl MigrationReport {
    /// A clean migration: every migratable node is present in cloud AND nothing
    /// was RLS-dropped or refused as an unclassified ai-chat.
    /// (`non_migratable_skipped` is reported but not a failure — those nodes are
    /// intentionally out of scope; see [`is_migratable_id`].)
    pub fn ok(&self) -> bool {
        self.verify.ok() && self.rls_rejected == 0 && self.classification_refused.is_empty()
    }
}

/// Running per-outcome node counts for one migration's node pass.
#[derive(Debug, Default)]
struct NodeTally {
    pushed: usize,
    already_present: usize,
    rls_rejected: usize,
    classification_refused: Vec<String>,
}

impl NodeTally {
    fn record(&mut self, outcome: NodePushOutcome) {
        match outcome {
            NodePushOutcome::Pushed => self.pushed += 1,
            NodePushOutcome::AlreadyPresent => self.already_present += 1,
            NodePushOutcome::RlsRejected => self.rls_rejected += 1,
        }
    }
}

/// Orchestrator. Holds no DB handles itself — `run` takes the local
/// [`NodeService`] and the cloud [`PostgrestWriter`] so the same plan is reusable.
pub struct MigrationPlan {
    pub config: MigrationConfig,
    pub progress: mpsc::Sender<MigrationEvent>,
}

impl MigrationPlan {
    pub fn new(config: MigrationConfig, progress: mpsc::Sender<MigrationEvent>) -> Self {
        Self { config, progress }
    }

    /// Scan → push nodes → push `has_child` edges → verify counts. Emits a strict,
    /// monotonic phase sequence (Scanning → Stamping → Verifying → Done/Error).
    /// Returns the [`MigrationReport`]; a count mismatch returns `Ok(report)` with
    /// `report.ok() == false` (and an `Error` phase event) rather than erroring, so
    /// the caller can surface the delta.
    pub async fn run(
        self,
        ns: &NodeService,
        writer: &PostgrestWriter,
        jwt: &str,
        cancel: &CancellationToken,
    ) -> Result<MigrationReport> {
        let collection = &self.config.collection;
        info!(%collection, "migration: starting bulk push");

        // --- Scan: every migratable local node ---
        // `query_nodes` also returns symbolic-id scaffolding (config nodes, date
        // pages) that the UUID-keyed cloud schema can't hold; skip those — the Sync
        // tenant provides its own scaffolding.
        let all = ns
            .query_nodes(crate::built_in_policy::every_local_node())
            .await
            .map_err(|e| anyhow!(e.to_string()))
            .context("migration: scan local nodes")?;
        let scanned = all.len();
        // AI chats stay on this device unless the person switched chat sync on
        // (ADR-085 §3): they are left out of the node count and the verification,
        // and reported as kept here, so a database with chats still completes.
        let mut chats_kept_on_device = 0usize;
        let mut built_in_kept_on_device = 0usize;
        let mut nodes: Vec<_> = Vec::new();
        let mut not_migratable = 0usize;
        for n in all {
            if !(is_migratable_id(&n.id)
                && self.config.exclude_node.as_deref() != Some(n.id.as_str()))
            {
                not_migratable += 1;
            } else if !writer.chat_gate().permits_node(&n).await {
                chats_kept_on_device += 1;
            } else {
                match writer.built_in_gate().judge_node(&n.id).await {
                    BuiltInVerdict::Clear => {}
                    BuiltInVerdict::BuiltIn => {
                        built_in_kept_on_device += 1;
                        continue;
                    }
                    // Never silently leave a person's node out of the migration.
                    BuiltInVerdict::Unknown => {
                        bail!(
                            "migration: could not read the local store to classify {}",
                            n.id
                        )
                    }
                }
                nodes.push(n);
            }
        }
        let local_total = nodes.len();
        let non_migratable_skipped = not_migratable;
        if chats_kept_on_device > 0 {
            info!(
                chats_kept_on_device,
                "migration: AI chats (and anything under one) stay on this device"
            );
        }
        if built_in_kept_on_device > 0 {
            info!(
                built_in_kept_on_device,
                "migration: core's built-in items stay on this device"
            );
        }
        if non_migratable_skipped > 0 {
            warn!(
                scanned,
                migratable = local_total,
                "migration: {non_migratable_skipped} non-UUID (system/date) nodes are NOT migratable — skipping"
            );
        }
        let migratable_ids: Vec<String> = nodes.iter().map(|n| n.id.clone()).collect();
        let _ = self
            .progress
            .send(MigrationEvent::scanning(
                local_total,
                non_migratable_skipped,
            ))
            .await;

        // --- Push every node (atomic node+member_of into the collection) ---
        //
        // An ai-chat the cloud refuses as unclassified (`23514`) is deferred, not
        // fatal: the refusal is transient when the landing collection is still an
        // open placeholder (seeded by an earlier node's FK-heal) because its own
        // restricted row has not been pushed yet. Every other error stays fatal.
        let mut tally = NodeTally::default();
        let mut deferred = Vec::new();
        for node in &nodes {
            if cancel.is_cancelled() {
                bail!("migration: cancelled mid-push");
            }
            match push_node(ns, writer, jwt, node, collection).await {
                Ok(outcome) => tally.record(outcome),
                Err(e) if is_unclassified_ai_chat_rejection(node, &e) => {
                    info!(node_id = %node.id, error = %e, "migration: ai-chat refused as unclassified — deferring to the retry pass");
                    deferred.push(node);
                }
                Err(e) => return Err(e.context("migration: push node")),
            }
        }

        // --- Retry deferred ai-chats once, after the full node pass ---
        //
        // The node pass is where the landing collection's own row is pushed,
        // which replaces an open placeholder with the real restricted row. Once
        // it has finished, nothing later in the migration changes a chat's
        // classification, so a single retry here is both the earliest point one
        // can succeed and the last one worth making. It runs before the edge pass
        // so a chat that lands here still gets its has_child edges.
        for node in deferred {
            if cancel.is_cancelled() {
                bail!("migration: cancelled mid-push");
            }
            match push_node(ns, writer, jwt, node, collection).await {
                Ok(outcome) => tally.record(outcome),
                Err(e) if is_unclassified_ai_chat_rejection(node, &e) => {
                    warn!(node_id = %node.id, %collection, error = %e, "migration: ai-chat still refused as unclassified after retry — NOT migrated, left unsynced for a later sweep (likely cause: the landing collection is not restricted in cloud)");
                    tally.classification_refused.push(node.id.clone());
                }
                Err(e) => return Err(e.context("migration: push node (retry)")),
            }
        }
        let _ = self
            .progress
            .send(MigrationEvent::pushed_nodes(&tally, local_total))
            .await;

        // --- Push the has_child tree (after all nodes exist) ---
        //
        // A refused chat is not in cloud, so any has_child edge touching it would
        // FK-fail on the missing endpoint and abort the edge pass: skip it as
        // both parent and child.
        let refused: HashSet<String> = tally.classification_refused.iter().cloned().collect();
        let mut edges_pushed = 0;
        for node in &nodes {
            if cancel.is_cancelled() {
                bail!("migration: cancelled mid-edge-push");
            }
            if refused.contains(&node.id) {
                continue;
            }
            // No stale-parent backstop: a first-ever sync into a fresh tenant can
            // never have a pre-existing has_child edge to retire, so skip the
            // connect-heal sweep's extra per-child probe.
            edges_pushed += push_children_edges_except(ns, writer, jwt, &node.id, &refused)
                .await
                .context("migration: push edges")?;
        }
        let _ = self
            .progress
            .send(MigrationEvent::pushed_edges(edges_pushed))
            .await;

        // --- Verify: the MIGRATED ids must be present in cloud (scoped to the
        //     pushed set so unrelated pre-existing rows can't mask a drop) ---
        let cloud_present = writer
            .count_present(jwt, &migratable_ids)
            .await
            .context("migration: verify migrated nodes present")?;
        let verify = verify_counts(local_total, cloud_present);
        let _ = self.progress.send(MigrationEvent::verifying(&verify)).await;

        let NodeTally {
            pushed,
            already_present,
            rls_rejected,
            classification_refused,
        } = tally;
        let report = MigrationReport {
            local_total,
            non_migratable_skipped,
            pushed,
            already_present,
            rls_rejected,
            classification_refused,
            edges_pushed,
            chats_kept_on_device,
            built_in_kept_on_device,
            verify,
        };
        if !report.ok() {
            warn!(
                local_total,
                cloud_present,
                rls_rejected,
                classification_refused = ?report.classification_refused,
                non_migratable_skipped,
                delta = report.verify.delta(),
                "migration: incomplete — some nodes did not land"
            );
            return Ok(report);
        }

        let _ = self.progress.send(MigrationEvent::done(&report)).await;
        info!(
            local_total,
            pushed, already_present, edges_pushed, non_migratable_skipped, "migration: done"
        );
        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn report(local_total: usize, rls_rejected: usize, cloud_present: usize) -> MigrationReport {
        MigrationReport {
            local_total,
            non_migratable_skipped: 0,
            pushed: local_total - rls_rejected,
            already_present: 0,
            rls_rejected,
            classification_refused: Vec::new(),
            edges_pushed: 0,
            chats_kept_on_device: 0,
            built_in_kept_on_device: 0,
            verify: verify_counts(local_total, cloud_present),
        }
    }

    #[test]
    fn event_constructors_carry_expected_phases() {
        assert_eq!(
            MigrationEvent::scanning(5, 2).phase,
            MigrationPhase::Scanning
        );
        assert_eq!(
            MigrationEvent::pushed_nodes(
                &NodeTally {
                    pushed: 3,
                    already_present: 1,
                    rls_rejected: 1,
                    classification_refused: Vec::new(),
                },
                5
            )
            .phase,
            MigrationPhase::Stamping
        );
        assert_eq!(
            MigrationEvent::pushed_edges(4).phase,
            MigrationPhase::Stamping
        );

        // verify event: Verifying when all migrated nodes present, Error otherwise.
        let ok = verify_counts(5, 5);
        assert_eq!(
            MigrationEvent::verifying(&ok).phase,
            MigrationPhase::Verifying
        );
        assert_eq!(
            MigrationEvent::verifying(&verify_counts(5, 3)).phase,
            MigrationPhase::Error
        );
    }

    /// A cancelled token must short-circuit the write loop **before** any cloud
    /// write. The push loop checks the token at the top of every iteration, so a
    /// migration whose gRPC client has disconnected (its per-RPC child token
    /// fired) stops promptly instead of pushing the whole graph to cloud. The
    /// writer here points at an unroutable address: had the loop reached a
    /// `push_node`, the error would be a connection failure — asserting the
    /// `cancelled mid-push` bail proves it never got that far.
    #[tokio::test]
    async fn run_short_circuits_on_cancelled_token_without_writing() {
        use crate::echo::EchoGuard;
        use crate::push::postgrest::PostgrestConfig;
        use nodespace_core::{Node, SqliteStore};
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = NodeService::new(&mut store)
            .await
            .map_err(|e| e.to_string())
            .unwrap();
        // At least one migratable node so the push loop actually runs (and thus
        // reaches the cancellation check).
        ns.create_node(Node::new_with_id(
            "11111111-1111-1111-1111-111111111111".into(),
            "text".into(),
            "hello".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();

        let writer = PostgrestWriter::new(
            PostgrestConfig::new("http://127.0.0.1:1", "anon", "tenant_test"),
            Arc::new(EchoGuard::new()),
        );

        // Keep the receiver alive so the best-effort progress sends buffer rather
        // than erroring — the run must still abort on the token, not on a send.
        let (tx, _rx) = mpsc::channel(32);
        let plan = MigrationPlan::new(
            MigrationConfig {
                exclude_node: None,
                collection: "c-test".into(),
            },
            tx,
        );

        let cancel = CancellationToken::new();
        cancel.cancel();

        let err = plan
            .run(&ns, &writer, "jwt", &cancel)
            .await
            .expect_err("a pre-cancelled token must abort the migration");
        assert!(
            err.to_string().contains("cancelled mid-push"),
            "expected a prompt cancellation bail before any cloud write, got: {err}"
        );
    }

    const LANDING: &str = "ffffffff-0000-0000-0000-000000000001";
    const CHAT: &str = "aaaaaaaa-0000-0000-0000-000000000001";
    const CHECK_BODY: &str =
        r#"{"code":"23514","message":"ai-chat node must be a member_of a restricted collection"}"#;

    /// How the mock cloud treats an `ai-chat` insert.
    #[derive(Clone, Copy)]
    enum ChatRule {
        /// Refuse (`23514`) while the landing collection is not restricted — the
        /// tenant schema's commit-time classification check.
        RequireRestrictedLanding,
        /// Always refuse: the chat can never be classified.
        AlwaysRefuse,
    }

    /// Stateful PostgREST stand-in for the migration's node + edge pushes.
    struct MockCloud {
        chat_rule: ChatRule,
        /// Node id whose RPC insert answers with this fixed `(status, body)`.
        fail_node: Option<(String, u16, String)>,
        landed: HashSet<String>,
        landing_restricted: bool,
        /// Version the cloud's landing-collection row holds (the FK-heal seed
        /// writes 1); the placeholder PATCH only lands at this version (OCC).
        landing_version: i64,
        /// `(node_id, status)` for every `insert_node_with_member_of` call.
        rpc_log: Vec<(String, u16)>,
        /// `(in_node, out_node)` for every relationship upsert attempted.
        edge_log: Vec<(String, String)>,
    }

    impl MockCloud {
        fn new(chat_rule: ChatRule) -> Self {
            Self {
                chat_rule,
                fail_node: None,
                landed: HashSet::new(),
                landing_restricted: false,
                landing_version: 0,
                rpc_log: Vec::new(),
                edge_log: Vec::new(),
            }
        }

        fn restricted(node: &serde_json::Value) -> bool {
            node["properties"]["collection"]["restrictedToMembers"] == serde_json::json!(true)
        }

        fn fk_body(missing: &str) -> String {
            format!(
                r#"{{"code":"23503","details":"Key (in_node)=({missing}) is not present in table \"nodes\".","message":"violates foreign key constraint \"relationships_in_node_fkey\""}}"#
            )
        }

        fn rpc(&mut self, body: &serde_json::Value) -> (u16, String) {
            let node = &body["p_node"];
            let id = node["id"].as_str().unwrap_or_default().to_string();
            let (status, resp) =
                if let Some((_, st, b)) = self.fail_node.as_ref().filter(|(f, _, _)| *f == id) {
                    (*st, b.clone())
                } else if self.landed.contains(&id) {
                    (
                        409,
                        r#"{"code":"23505","message":"duplicate key"}"#.to_string(),
                    )
                } else if id == LANDING {
                    self.landing_restricted = Self::restricted(node);
                    self.landing_version = node["version"].as_i64().unwrap_or(1);
                    self.landed.insert(id.clone());
                    (204, String::new())
                } else if !self.landed.contains(LANDING) {
                    (409, Self::fk_body(LANDING))
                } else if node["node_type"] == "ai-chat-native"
                    && match self.chat_rule {
                        ChatRule::RequireRestrictedLanding => !self.landing_restricted,
                        ChatRule::AlwaysRefuse => true,
                    }
                {
                    (400, CHECK_BODY.to_string())
                } else {
                    self.landed.insert(id.clone());
                    (204, String::new())
                };
            self.rpc_log.push((id, status));
            (status, resp)
        }

        fn handle(&mut self, method: &str, target: &str, body: &str) -> (u16, String) {
            let json: serde_json::Value = serde_json::from_str(body).unwrap_or_default();
            let path = target.split('?').next().unwrap_or_default();
            match (method, path) {
                ("POST", "/rest/v1/rpc/insert_node_with_member_of") => self.rpc(&json),
                // FK-heal seed of the landing collection: an OPEN placeholder.
                ("POST", "/rest/v1/nodes") => {
                    let id = json["id"].as_str().unwrap_or_default().to_string();
                    if !self.landed.insert(id.clone()) {
                        return (409, r#"{"code":"23505"}"#.to_string());
                    }
                    if id == LANDING {
                        self.landing_restricted = Self::restricted(&json);
                        self.landing_version = json["version"].as_i64().unwrap_or(1);
                    }
                    (201, String::new())
                }
                // Placeholder reconcile: the collection's real row replaces it, but
                // only when the OCC `version=eq.N` filter matches the cloud row.
                ("PATCH", "/rest/v1/nodes") => {
                    let occ = format!("version=eq.{}", self.landing_version);
                    if !target.contains(LANDING) || !target.contains(&occ) {
                        return (200, "[]".to_string());
                    }
                    self.landing_restricted = Self::restricted(&json);
                    self.landing_version =
                        json["version"].as_i64().unwrap_or(self.landing_version + 1);
                    (200, format!(r#"[{{"version":{}}}]"#, self.landing_version))
                }
                ("POST", "/rest/v1/relationships") => {
                    let in_node = json["in_node"].as_str().unwrap_or_default().to_string();
                    let out_node = json["out_node"].as_str().unwrap_or_default().to_string();
                    self.edge_log.push((in_node.clone(), out_node.clone()));
                    let missing = [&in_node, &out_node]
                        .into_iter()
                        .find(|n| !self.landed.contains(*n))
                        .cloned();
                    match missing {
                        Some(missing) => (409, Self::fk_body(&missing)),
                        None => (201, String::new()),
                    }
                }
                // count_present: every landed id named in the `in.(…)` filter.
                ("GET", "/rest/v1/nodes") => {
                    let n = self.landed.iter().filter(|id| target.contains(*id)).count();
                    (200, format!(r#"[{{"count":{n}}}]"#))
                }
                _ => (404, format!("unexpected {method} {target}")),
            }
        }
    }

    /// Serve `mock` over HTTP, one request per connection.
    async fn spawn_mock_cloud(mock: std::sync::Arc<std::sync::Mutex<MockCloud>>) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let mock = mock.clone();
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut tmp = [0u8; 4096];
                    let head_end = loop {
                        match sock.read(&mut tmp).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&tmp[..n]),
                        }
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break pos + 4;
                        }
                    };
                    let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
                    let content_length = head
                        .lines()
                        .find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            k.eq_ignore_ascii_case("content-length")
                                .then(|| v.trim().parse::<usize>().ok())?
                        })
                        .unwrap_or(0);
                    while buf.len() < head_end + content_length {
                        match sock.read(&mut tmp).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => buf.extend_from_slice(&tmp[..n]),
                        }
                    }
                    let mut request_line = head.lines().next().unwrap_or("").split_whitespace();
                    let method = request_line.next().unwrap_or("").to_string();
                    let target = request_line.next().unwrap_or("").to_string();
                    let body = String::from_utf8_lossy(&buf[head_end..]).to_string();
                    let (status, resp_body) = mock.lock().unwrap().handle(&method, &target, &body);
                    let resp = format!(
                        "HTTP/1.1 {status} Mock\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                        resp_body.len(),
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        format!("http://{addr}")
    }

    struct Harness {
        _dir: tempfile::TempDir,
        ns: NodeService,
        writer: PostgrestWriter,
        mock: std::sync::Arc<std::sync::Mutex<MockCloud>>,
    }

    /// A local store holding an ai-chat created BEFORE its restricted landing
    /// collection, so the migration pushes the chat first and the collection's
    /// FK-heal seeds an open placeholder under it.
    async fn harness(mock: MockCloud) -> Harness {
        use crate::echo::EchoGuard;
        use crate::push::postgrest::PostgrestConfig;
        use nodespace_core::{Node, SqliteStore};
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = NodeService::new(&mut store)
            .await
            .map_err(|e| e.to_string())
            .unwrap();
        ns.create_node(Node::new_with_id(
            CHAT.into(),
            "ai-chat-native".into(),
            "Chat".into(),
            serde_json::json!({ "agent": "nodespace" }),
        ))
        .await
        .unwrap();
        ns.create_node(Node::new_with_id(
            LANDING.into(),
            "collection".into(),
            "My Workspace".into(),
            // Core stores no restriction field on a collection (the Sync data model
            // owns it); the tests that depend on one are ignored.
            serde_json::json!({}),
        ))
        .await
        .unwrap();

        let mock = Arc::new(std::sync::Mutex::new(mock));
        let base_url = spawn_mock_cloud(mock.clone()).await;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(base_url, "anon", "tenant_test"),
            Arc::new(EchoGuard::new()),
        );
        Harness {
            _dir: dir,
            ns,
            writer,
            mock,
        }
    }

    async fn run_plan(h: &Harness) -> Result<MigrationReport> {
        let (tx, _rx) = mpsc::channel(64);
        MigrationPlan::new(
            MigrationConfig {
                exclude_node: None,
                collection: LANDING.into(),
            },
            tx,
        )
        .run(&h.ns, &h.writer, "jwt", &CancellationToken::new())
        .await
    }

    fn chat_attempts(mock: &MockCloud) -> Vec<u16> {
        mock.rpc_log
            .iter()
            .filter(|(id, _)| id == CHAT)
            .map(|(_, st)| *st)
            .collect()
    }

    /// The chat is pushed while its landing collection is still an open
    /// placeholder and is refused (23514). The migration must defer it, not
    /// abort, and land it once the collection's restricted row is in.
    #[tokio::test]
    #[ignore = "ADR-083 section 5: restrictedToMembers moves to the sync-collection subtype, which the Sync data-model rebuild adds; core stores no such field on a collection"]
    async fn ai_chat_refused_before_its_restricted_collection_lands_on_retry() {
        let h = harness(MockCloud::new(ChatRule::RequireRestrictedLanding)).await;

        let report = run_plan(&h)
            .await
            .expect("a transient classification refusal must not abort the migration");

        let mock = h.mock.lock().unwrap();
        // The scenario really happened: first attempt refused, then the retry
        // landed after the collection's own push restricted it.
        assert_eq!(chat_attempts(&mock), vec![400, 204]);
        assert!(mock.landing_restricted);
        assert!(mock.landed.contains(CHAT), "chat landed in cloud");
        assert!(report.classification_refused.is_empty());
        assert!(report.ok(), "migration is clean: {report:?}");
    }

    /// The chat can never be classified. The migration still completes (edges
    /// and verify run) and reports the chat as not migrated; no has_child edge
    /// into the missing chat is attempted.
    #[tokio::test]
    #[ignore = "ADR-083 section 5: restrictedToMembers moves to the sync-collection subtype, which the Sync data-model rebuild adds; core stores no such field on a collection"]
    async fn ai_chat_never_classifiable_is_reported_not_migrated_and_migration_completes() {
        use nodespace_core::{InsertPosition, Node};

        let h = harness(MockCloud::new(ChatRule::AlwaysRefuse)).await;
        // Give the chat a parent with a sibling, so the edge pass would touch it.
        let parent =
            h.ns.create_node(Node::new(
                "text".into(),
                "parent".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        let sibling =
            h.ns.create_node(Node::new(
                "text".into(),
                "sibling".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        h.ns.create_parent_edge(CHAT, &parent, InsertPosition::End)
            .await
            .unwrap();
        h.ns.create_parent_edge(&sibling, &parent, InsertPosition::End)
            .await
            .unwrap();
        // ...and a child, so the chat is also a parent in the edge pass.
        let child =
            h.ns.create_node(Node::new(
                "text".into(),
                "child".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        h.ns.create_parent_edge(&child, CHAT, InsertPosition::End)
            .await
            .unwrap();

        let report = run_plan(&h)
            .await
            .expect("a persistent classification refusal must not abort the migration");

        let mock = h.mock.lock().unwrap();
        assert_eq!(
            chat_attempts(&mock),
            vec![400, 400],
            "refused, retried once, refused again"
        );
        assert!(!mock.landed.contains(CHAT));
        assert_eq!(report.classification_refused, vec![CHAT.to_string()]);
        assert!(!report.ok(), "a refused chat is a reported drop");
        assert!(
            !mock.edge_log.iter().any(|(i, o)| i == CHAT || o == CHAT),
            "no edge touching the missing chat is pushed: {:?}",
            mock.edge_log
        );
        assert!(
            mock.edge_log.contains(&(parent.clone(), sibling.clone())),
            "the rest of the edge pass still ran"
        );
        assert!(report.edges_pushed >= 1);
    }

    /// The realistic persistent case: the landing collection was edited locally
    /// before its first sync, so the placeholder reconcile's OCC update misses and
    /// the cloud row stays the open placeholder. The chat is refused on both
    /// attempts and reported; the migration still completes.
    #[tokio::test]
    #[ignore = "ADR-083 section 5: restrictedToMembers moves to the sync-collection subtype, which the Sync data-model rebuild adds; core stores no such field on a collection"]
    async fn ai_chat_reported_when_placeholder_reconcile_occ_misses() {
        use nodespace_core::models::NodeUpdate;

        let h = harness(MockCloud::new(ChatRule::RequireRestrictedLanding)).await;
        let landing = h.ns.get_node(LANDING).await.unwrap().unwrap();
        let edited =
            h.ns.update_node(
                LANDING,
                landing.version,
                NodeUpdate::new().with_content("My Workspace (renamed)".to_string()),
            )
            .await
            .unwrap();
        assert!(edited.version > 1, "local landing collection is past v1");

        let report = run_plan(&h)
            .await
            .expect("a persistent classification refusal must not abort the migration");

        let mock = h.mock.lock().unwrap();
        assert!(!mock.landing_restricted, "placeholder reconcile OCC-missed");
        assert_eq!(chat_attempts(&mock), vec![400, 400]);
        assert_eq!(report.classification_refused, vec![CHAT.to_string()]);
        assert!(!report.ok());
    }

    /// Anything other than an ai-chat's 23514 stays fatal, exactly as before:
    /// a different SQLSTATE on the chat, and a 23514 on a non-chat node.
    #[tokio::test]
    #[ignore = "ADR-083 section 5: restrictedToMembers moves to the sync-collection subtype, which the Sync data-model rebuild adds; core stores no such field on a collection"]
    async fn other_push_errors_stay_fatal() {
        let other = r#"{"code":"22P02","message":"invalid input syntax"}"#;
        let mut mock = MockCloud::new(ChatRule::RequireRestrictedLanding);
        mock.fail_node = Some((CHAT.into(), 400, other.into()));
        let h = harness(mock).await;
        let err = run_plan(&h)
            .await
            .expect_err("a non-23514 chat push error must abort");
        assert!(format!("{err:#}").contains("22P02"), "{err:#}");
        assert_eq!(chat_attempts(&h.mock.lock().unwrap()), vec![400]);

        let mut mock = MockCloud::new(ChatRule::RequireRestrictedLanding);
        mock.fail_node = Some((LANDING.into(), 400, CHECK_BODY.into()));
        let h = harness(mock).await;
        let err = run_plan(&h)
            .await
            .expect_err("a 23514 on a non-chat node must abort");
        assert!(format!("{err:#}").contains("23514"), "{err:#}");
    }

    /// AI chats stay on the device (ADR-085 §3): with chat sync off the migration
    /// never offers the chat to the cloud, counts it as kept on this device, leaves it
    /// out of the verification, and still completes. Nothing under the chat is pushed
    /// and no edge touches it.
    #[tokio::test]
    async fn a_chat_is_left_out_of_the_migration_and_reported_as_kept() {
        use nodespace_core::{InsertPosition, Node};

        // The landing collection's row is in the workspace already: a missing collection row is
        // never seeded with a placeholder.
        let mut cloud = MockCloud::new(ChatRule::AlwaysRefuse);
        cloud.landed.insert(LANDING.to_string());
        let h = harness(cloud).await;
        let page =
            h.ns.create_node(Node::new(
                "text".into(),
                "page".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        // A note filed under the chat, and the chat filed under the page.
        let under_chat =
            h.ns.create_node(Node::new(
                "text".into(),
                "private note".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        h.ns.create_parent_edge(&under_chat, CHAT, InsertPosition::End)
            .await
            .unwrap();
        h.ns.create_parent_edge(CHAT, &page, InsertPosition::End)
            .await
            .unwrap();

        // The daemon's gate classifies by ancestry against the local store.
        let writer = h
            .writer
            .clone()
            .with_chat_gate(crate::chat_policy::ChatGate::new(
                crate::chat_policy::ChatSyncSetting::unknown(),
                std::sync::Arc::new(h.ns.clone()),
            ));
        let (tx, _rx) = mpsc::channel(64);
        let report = MigrationPlan::new(
            MigrationConfig {
                exclude_node: None,
                collection: LANDING.into(),
            },
            tx,
        )
        .run(&h.ns, &writer, "jwt", &CancellationToken::new())
        .await
        .expect("a database with a chat migrates");

        let mock = h.mock.lock().unwrap();
        assert!(
            chat_attempts(&mock).is_empty(),
            "the chat was never offered"
        );
        assert!(!mock.landed.contains(CHAT));
        assert!(
            !mock.rpc_log.iter().any(|(id, _)| *id == under_chat),
            "a note under the chat follows it: {:?}",
            mock.rpc_log
        );
        assert!(
            !mock
                .edge_log
                .iter()
                .any(|(i, o)| [i, o].iter().any(|n| **n == CHAT || **n == under_chat)),
            "no edge touches the chat or what is under it: {:?}",
            mock.edge_log
        );
        assert_eq!(
            report.chats_kept_on_device, 2,
            "the chat and the note under it"
        );
        assert!(report.classification_refused.is_empty());
        assert!(
            report.ok(),
            "the migration is clean without the chat: {report:?}"
        );
    }

    /// Core's built-in items (and the text filed under them) never reach the cloud in the
    /// one-time migration push; the person's own nodes do, and the run is clean.
    #[tokio::test]
    async fn the_migration_leaves_core_built_in_items_on_the_device() {
        use crate::built_in_policy::test_support::{put, seed};
        use crate::built_in_policy::BuiltInGate;
        let h = harness(MockCloud::new(ChatRule::AlwaysRefuse)).await;
        let ns = std::sync::Arc::new(h.ns.clone());
        let root = put(&h.ns, "text", "seeded skill", None, seed()).await;
        let under = put(
            &h.ns,
            "text",
            "guidance",
            Some(&root),
            serde_json::json!({}),
        )
        .await;
        let own = put(&h.ns, "text", "mine", None, serde_json::json!({})).await;
        let writer = h
            .writer
            .clone()
            .with_built_in_gate(BuiltInGate::new(ns.clone()));
        let (tx, _rx) = mpsc::channel(64);
        let report = MigrationPlan::new(
            MigrationConfig {
                exclude_node: None,
                collection: LANDING.into(),
            },
            tx,
        )
        .run(&h.ns, &writer, "jwt", &CancellationToken::new())
        .await
        .expect("a database with built-in items migrates");

        let mock = h.mock.lock().unwrap();
        assert!(mock.landed.contains(&own), "the person's own node lands");
        for id in [&root, &under] {
            assert!(!mock.landed.contains(id), "{id} is built in");
            assert!(!mock.rpc_log.iter().any(|(i, _)| i == id));
            assert!(!mock.edge_log.iter().any(|(a, b)| a == id || b == id));
        }
        assert!(report.built_in_kept_on_device >= 2, "{report:?}");
        assert!(report.ok(), "{report:?}");
    }

    /// The setting on lets the same chat through to the cloud: the setting is the only
    /// thing that held it back.
    #[tokio::test]
    async fn with_chat_sync_on_the_chat_is_offered() {
        // The landing collection's row is in the workspace already: a missing collection row is
        // never seeded with a placeholder.
        let mut cloud = MockCloud::new(ChatRule::AlwaysRefuse);
        cloud.landed.insert(LANDING.to_string());
        let h = harness(cloud).await;
        let setting = crate::chat_policy::ChatSyncSetting::unknown();
        setting.set_read(Some(true));
        // Admission (ADR-085 §5): the chats were created here and the private collection
        // is known.
        setting.set_private_collection(Some("eeeeeeee-0000-0000-0000-00000000000a"));
        for n in h.ns.query_nodes(Default::default()).await.unwrap() {
            if crate::chat_policy::is_chat_family_type(&n.node_type) {
                setting.record_created_here(&n.id);
            }
        }
        let writer = h
            .writer
            .clone()
            .with_chat_gate(crate::chat_policy::ChatGate::by_type_only().with_setting(setting));
        let (tx, _rx) = mpsc::channel(64);
        let report = MigrationPlan::new(
            MigrationConfig {
                exclude_node: None,
                collection: LANDING.into(),
            },
            tx,
        )
        .run(&h.ns, &writer, "jwt", &CancellationToken::new())
        .await
        .expect("a refused chat does not abort");
        assert_eq!(report.chats_kept_on_device, 0);
        assert!(
            !chat_attempts(&h.mock.lock().unwrap()).is_empty(),
            "the chat was offered to the cloud"
        );
    }

    #[test]
    fn report_ok_requires_all_present_and_no_rls_drop() {
        // All present, nothing dropped → ok, Done.
        let clean = report(5, 0, 5);
        assert!(clean.ok());
        assert_eq!(MigrationEvent::done(&clean).phase, MigrationPhase::Done);

        // An RLS drop leaves a node absent in cloud → not ok.
        let dropped = report(5, 1, 4);
        assert!(!dropped.ok());

        // An ai-chat refused as unclassified did not land → not ok, even if the
        // counts alone would pass.
        let mut refused = report(5, 0, 5);
        refused.classification_refused = vec!["chat".into()];
        assert!(!refused.ok());

        // non_migratable_skipped alone is reported but NOT a failure.
        let mut skipped_only = report(5, 0, 5);
        skipped_only.non_migratable_skipped = 3;
        assert!(skipped_only.ok());
    }
}
