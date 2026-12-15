//! Reconnect catch-up: node/relationship replay from the sync cursor and
//! membership reconciliation. Together these implement
//! phases 2-4 of the architecture doc's reconnect flow (re-authenticate →
//! membership reconciliation → pull catch-up → push reconciliation sweep →
//! resume real-time) — everything the orchestrator runs in the background
//! right after a connection is (re-)established.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use anyhow::{bail, Result};
use nodespace_core::db::LeafDeleteOutcome;
use nodespace_core::{NodeService, NodeServiceError};
use nodespace_sync::chat_policy::ChatGate;
use nodespace_sync::pull::membership::{
    diff_membership, diff_membership_with_access, dropped_collections,
    fetch_accessible_collections, fetch_my_collections, fetch_reachable_node_ids,
    is_suspicious_wholesale_loss, SuspectLoss, SUSPECT_LOSS_SPAN_MINUTES,
};
use nodespace_sync::pull::replay::{
    replay_nodes_by_ids, replay_nodes_since, replay_relationships_by_ids,
    replay_relationships_since, OverlapState,
};
use nodespace_sync::pull::supabase::{synced_mark_version, RemoteApply, SupabaseRelationship};
use nodespace_sync::state::{
    HeldItem, SyncStateManager, WaitingEdge, HELD_RETRY_AFTER, MAX_CATCH_UP_RETRIES,
};
use tokio::sync::{watch, Mutex};
use tracing::{debug, error, info, warn};

use super::SyncSubtreeAccessGate;

/// The content digest (see `nodespace_sync::merge::content_fingerprint`) of each live
/// node row a replay page carries, by id: what the cloud's rows hold, read from the rows
/// themselves. A tombstone and anything that is not a node row has none.
fn page_content_fingerprints(
    page: &[nodespace_sync::pull::supabase::RemoteApply],
) -> std::collections::HashMap<String, String> {
    page.iter()
        .filter_map(|change| Some((change.id().to_string(), change.synced_content()?)))
        .collect()
}

/// Emit a catch-up progress count to the sync pill at most once per this many
/// rows applied, so a large replay (tens of thousands of rows) advances the
/// counter without formatting and sending a string per row.
const PROGRESS_EMIT_EVERY: usize = 500;

/// Node-apply page size: one `bulk_create`/`bulk_update` transaction per this many
/// replay rows, instead of one autocommit write per row. Matches the fetch
/// `PAGE_SIZE` so a fetched page maps to one apply transaction (and, later, one
/// incremental cursor checkpoint). Large enough to amortise the per-transaction
/// fsync across a 100k+ initial sync; small enough to bound the write-lock hold and
/// peak memory of a single `INSERT … ` statement.
const APPLY_PAGE_SIZE: usize = 1000;

/// A render-coalescing event batch over a long row loop, closed and reopened every
/// `every` rows. The batch buffers every node-keyed event raised while it is open,
/// including a foreground write's, so one guard across an unbounded loop would hold the
/// person's own edits back until the loop ends. Closing it per chunk flushes them, and
/// the yield lets a waiting foreground write take the database.
struct ChunkedBatch<'a> {
    ns: &'a NodeService,
    guard: Option<Box<dyn std::any::Any + Send>>,
    rows: usize,
    every: usize,
}

impl<'a> ChunkedBatch<'a> {
    fn new(ns: &'a NodeService, every: usize) -> Self {
        Self {
            ns,
            guard: Some(Box::new(ns.begin_batch_emit())),
            rows: 0,
            every,
        }
    }

    /// One row is done: at a chunk boundary, flush the chunk's events and yield.
    async fn row_done(&mut self) {
        self.rows += 1;
        if self.rows.is_multiple_of(self.every) {
            drop(self.guard.take());
            tokio::task::yield_now().await;
            self.guard = Some(Box::new(self.ns.begin_batch_emit()));
        }
    }

    /// Flush what is buffered and end the batch.
    fn finish(self) {
        drop(self);
    }
}

/// [`reconcile_mentions_sweep`] over `applies` in slices of `every` rows, each in its own
/// event batch with a yield between, so the person's own edits made meanwhile are
/// delivered at a slice boundary instead of when a sweep over the whole gained set ends.
async fn reconcile_mentions_chunked(ns: &Arc<NodeService>, applies: &[RemoteApply], every: usize) {
    for slice in applies.chunks(every.max(1)) {
        {
            let _batch = ns.begin_batch_emit();
            reconcile_mentions_sweep(ns, slice).await;
        }
        tokio::task::yield_now().await;
    }
}

/// Format a count with thousands separators for the sync-progress pill
/// (`24191` → `24,191`), so a large catch-up count stays readable without
/// pulling in a formatting crate.
fn with_commas(n: usize) -> String {
    let digits = n.to_string();
    let len = digits.len();
    let mut out = String::with_capacity(len + (len - 1) / 3);
    for (i, ch) in digits.chars().enumerate() {
        if i > 0 && (len - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(ch);
    }
    out
}

/// Identifies one reconnect catch-up cycle.
///
/// The orchestrator mints exactly one per cycle and threads it through both the
/// cursor replay and the membership reconcile. `persist_reconnect_cursor` then
/// checks that the withheld cursor advance and the reconcile's witness carry the
/// SAME token — proof the two ran in the same cycle rather than a stale advance
/// being released against a witness from an unrelated cycle.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct CycleToken(u64);

impl CycleToken {
    /// Mint a fresh, process-unique cycle marker.
    pub fn mint() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

/// A completed reconnect replay whose cursor advance is WITHHELD until the
/// membership reconcile has run this cycle.
///
/// [`run_reconnect_replay`] returns this instead of persisting the cursor itself;
/// [`persist_reconnect_cursor`] consumes it together with the reconcile's
/// [`ReconcileWitness`]. Its fields are private, so no module outside this one can
/// forge a cursor advance — the only source is `run_reconnect_replay`.
#[must_use = "the reconnect cursor is only persisted via persist_reconnect_cursor"]
pub struct PendingCursorAdvance {
    /// The node `sync_seq` the replay caught up to (monotonic; may equal the prior
    /// cursor when the batch was empty but the live path advanced it in-memory).
    applied_up_to: Option<u64>,
    /// Whether the replay stopped on a failed row instead of reaching the end of its
    /// window. The applied prefix is still durable (and worth persisting), but the
    /// window is NOT closed: rows above `applied_up_to` were fetched and not applied.
    /// A cycle that halted therefore must not release any cursor freeze — doing so
    /// would let the next live change advance straight past the row it just failed
    /// to apply, which is the very unreachability the freezes exist to prevent.
    halted: bool,
    /// Whether the replay brought every edge: the edge sweep answered, applied each
    /// edge (none failed or was held back unbuffered, none is still buffered) and the
    /// node replay did not halt. Only then are the local `has_child` / `member_of`
    /// edges complete enough to judge a collection a root.
    edges_complete: bool,
    /// The cycle this advance belongs to — must match the reconcile witness.
    cycle: CycleToken,
}

/// Proof that the access-aware membership reconcile ran in a given cycle.
///
/// Constructed ONLY by [`reconcile_membership`] (private fields; a sibling module
/// cannot build one) and REQUIRED by [`persist_reconnect_cursor`]. Because the
/// reconnect cursor persist is unreachable without a witness, no future refactor
/// can advance that cursor in a cycle that skipped the reconcile — and the reconcile
/// is the only step that removes rows the upsert-only replay cannot: a node
/// hard-deleted or access-revoked while offline never matches a `sync_seq > cursor`
/// SELECT, so replay alone leaves the stale local copy behind.
#[must_use = "pass this to persist_reconnect_cursor to release the withheld cursor advance"]
pub struct ReconcileWitness {
    /// The cycle the reconcile ran in — must match the pending advance.
    cycle: CycleToken,
}

use super::apply::{
    apply_change, apply_cold_rel_sweep_batched, apply_node_upserts_batched,
    buffered_edge_endpoints, buffered_links, cold_rel_cursor_advance, is_node_delete, link_of,
    purge_buffered_link, reconcile_mentions_sweep, settle_buffered_edges_naming, ColdRelSweep,
    EdgeCache, EdgeLink, LiveEdges, OrderCache, PageApplyOutcome, PendingEdges,
    UNRESOLVED_RETRY_AFTER,
};
use super::status::{check_workspace_status, WorkspaceStatus};
use super::SyncConfig;

/// Persist the node `sync_seq` cursor mid-replay, after a page has DURABLY applied,
/// so an interrupted large initial sync resumes from here instead of re-replaying the
/// whole gap on the next reconnect.
///
/// This is a RESUME checkpoint, not the authoritative cycle release:
/// [`persist_reconnect_cursor`] still gates the end-of-cycle advance on the
/// membership [`ReconcileWitness`]. Checkpointing here does NOT weaken that invariant:
/// the reconcile removes rows the upsert-only replay cannot (offline hard-delete /
/// access revocation) and is FULL-SET (compares the local reachable set against
/// `my_collection_ids`), NOT cursor-bounded — so a higher persisted cursor never
/// changes what it removes. A crash between a checkpoint and the reconcile defers the
/// reconcile to the next reconnect in EITHER design (withheld-only re-replays then
/// reconciles; this resumes then reconciles) — the reconcile runs at the top of every
/// cycle regardless, so stale-row cleanup is never skipped, only the re-replay work is
/// saved. `set_sync_cursor` is monotonic, so a duplicate/out-of-order checkpoint can't
/// rewind the cursor. A failed save is logged and ignored — the withheld end-of-cycle
/// persist is the durable backstop.
async fn checkpoint_node_cursor(sync_state: &Arc<Mutex<SyncStateManager>>, seq: u64) {
    let mut st = sync_state.lock().await;
    st.set_sync_cursor(seq);
    if let Err(e) = st.save() {
        warn!(error = %e, "reconnect replay: incremental cursor checkpoint save failed (continuing)");
    }
}

/// Keep the wait a failed request's cloud asked for, for the task that decides when the
/// next cycle runs (see `catch_up_backoff`).
///
/// Returns whether the failure was an expired-token refusal, which the caller does not
/// log again (the expiry is logged once, when it starts).
async fn note_cloud_refusal(
    sync_state: &Arc<Mutex<SyncStateManager>>,
    err: &anyhow::Error,
) -> bool {
    let text = format!("{err:#}");
    let expired = super::note_if_jwt_expired(sync_state, &text).await;
    let mut st = sync_state.lock().await;
    st.note_cloud_refusal(nodespace_sync::pull::replay::cloud_retry_after(err));
    if text.contains(nodespace_sync::pull::replay::MISSING_AUTHOR_COLUMNS) {
        st.note_author_columns_missing(true);
        if super::apply::first_report_of("missing-author-columns") {
            error!("{}", nodespace_sync::pull::replay::MISSING_AUTHOR_COLUMNS);
        }
    }
    expired
}

/// Whether a failure is a repeat of the sign-in expiry already logged (no warning then).
fn repeats_open_expiry(err: &anyhow::Error) -> bool {
    super::repeats_open_expiry(err)
}

/// One complete reconnect catch-up cycle: cursor replay → membership reconcile →
/// the reconcile-gated cursor release → lifting the live-cursor freezes.
///
/// Run once at session start **and** on every realtime resubscription — a transport
/// reconnect or a token-rotation rejoin. Both are invisible to `svc.run()` (the
/// transport self-heals internally), and Realtime only ever delivers rows committed
/// while a channel is subscribed, so each interruption leaves a window of cloud
/// writes that nothing else will ever fetch. The same is true of the window before
/// the FIRST join, and of a row whose live apply failed. Each of those holds the
/// live node cursor down; this cycle is what replays them and releases the holds.
///
/// The freezes are captured BEFORE the replay reads the cursor or probes the cloud
/// snapshot boundary, so anything that opens or re-arms a freeze while this cycle is
/// running is not released by it — the cursor stays held until a cycle that started
/// after it completes. A cycle whose replay HALTED on a failed row releases nothing
/// at all: it never reached the end of its window.
///
/// Returns whether the cycle fully caught up (and therefore released its freezes).
/// `false` asks the caller to retry — the cursor is held meanwhile, so a failure is
/// slow, never lossy.
pub async fn run_catch_up_cycle(
    config: &SyncConfig,
    jwt: &str,
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    progress_tx: &watch::Sender<String>,
    live: &LiveEdges,
) -> bool {
    // A refusal noted by an earlier cycle (one nobody read, such as the startup cycle's)
    // is not this cycle's.
    sync_state.lock().await.take_cloud_refusal();
    // The workspace status comes first. A suspended or removed identity reads an EMPTY
    // `my_collection_ids()`, which taken literally is "access to every collection
    // lost" and would drop each synced subtree; suspension deletes nothing. So a
    // cycle that finds the workspace stopped does no replay, no reconcile and no
    // cursor or freeze change at all — the stopped session is torn down by its
    // watcher, and the next start re-reads the status.
    if let status @ (WorkspaceStatus::Suspended | WorkspaceStatus::Removed) =
        check_workspace_status(config, jwt).await
    {
        warn!(
            ?status,
            "reconnect catch-up: workspace not active — nothing replayed or reconciled"
        );
        return false;
    }
    let freezes = sync_state.lock().await.capture_freezes();
    // The cursor advance the replay computes is WITHHELD (returned, not persisted)
    // and released by persist_reconnect_cursor only once the access-aware membership
    // reconcile has run in this SAME cycle — the reconcile is the only step that
    // removes rows the upsert-only replay cannot (offline hard-delete / access
    // revocation). The shared CycleToken makes that ordering compile-time required
    // and runtime-checked, not an artifact of the call order here.
    let cycle = CycleToken::mint();
    let pending = run_reconnect_replay(config, jwt, ns, sync_state, cycle, progress_tx, live).await;
    // The workspace person is local now (it is the first row a member's replay
    // brings): fold the member's own seeded person into it, closing any collision
    // an earlier build left open.
    super::seed_adoption::adopt_local_seed_best_effort(
        ns,
        sync_state,
        None,
        super::seed_adoption::Phase::AfterReplay,
    )
    .await;
    // Membership reconcile: catch collections gained/lost while offline (T9). A
    // kicked user's collection drops out of my_collection_ids here → the lost path
    // wipes its local subtree. Returns the witness that releases the withheld
    // cursor advance.
    // The removal rule for top-level collections reads root status from local edges,
    // which are complete only when this run's replay (nodes and edges) finished and no
    // edge is still waiting for an endpoint.
    let edges_complete = match &pending {
        Some(p) => p.edges_complete && live.pending_edges.lock().await.is_empty(),
        None => false,
    };
    let witness = reconcile_membership(config, jwt, ns, sync_state, cycle, edges_complete).await;
    // Skipped only when the replay GET itself failed (no advance to persist).
    let Some(pending) = pending else {
        warn!("reconnect catch-up: replay failed — cursor held for the next attempt");
        return false;
    };
    sync_state.lock().await.note_author_columns_missing(false);
    // Read before the advance is consumed: a halted replay still persists its applied
    // prefix (that work is durable and worth keeping), but must not release anything.
    let halted = pending.halted;
    if let Err(e) = persist_reconnect_cursor(sync_state, pending, witness).await {
        error!(error = %e, "reconnect catch-up: cursor persist guard tripped — cursor held for next reconnect");
        return false;
    }
    if halted {
        warn!(
            "reconnect catch-up: replay halted on a failed row — every cursor freeze held for the next attempt"
        );
        return false;
    }
    // The replayed window is durable, so the live apply path may move the cursor
    // again — each freeze only to the extent this cycle actually covered it. A gap or
    // an apply failure that landed while this cycle ran carries a newer generation and
    // deliberately still holds.
    let released = sync_state.lock().await.release_freezes(freezes);
    debug!(
        ?freezes,
        gap_released = released.gap_released,
        floor_cleared = released.floor_cleared,
        "reconnect catch-up: live-cursor freezes"
    );
    // Hard deletes the live path held back: nothing in the replay above can carry them.
    // A delete still held afterwards does not fail the cycle (its push sweep and the
    // other tasks waiting on a completed cycle must not stall behind it): it is tried
    // again by the next cycle.
    if !sync_state.lock().await.held_hard_deletes().is_empty() {
        let http = match super::bounded_http_client() {
            Ok(c) => c,
            Err(e) => {
                // Returning here also skips the held-tombstone and held-refetch retries
                // below, on purpose: they build the same client with the same builder, so
                // a failure here is a failure there too (nothing they would do is lost),
                // and all three are retried next cycle.
                warn!(error = %e, "held hard deletes: no bounded HTTP client — held tombstone and refetch retries skipped too; all retried next cycle");
                return true;
            }
        };
        retry_held_hard_deletes(ns, sync_state, live, |ids| async move {
            let rows = replay_nodes_by_ids(
                &http,
                &config.base_url,
                &config.anon_key,
                &config.schema,
                jwt,
                &ids,
            )
            .await?;
            Ok(ids_with_a_live_row(&rows))
        })
        .await;
    }
    // Tombstones whose removal the tenant's access check refused (the replay went past
    // them): tried again every cycle, with no cap. One still refused does not fail the
    // cycle, as with a held hard delete.
    if !sync_state.lock().await.held_tombstones().is_empty() {
        match super::bounded_http_client() {
            Ok(http) => {
                retry_held_tombstones(ns, sync_state, live, |ids| async move {
                    replay_nodes_by_ids(
                        &http,
                        &config.base_url,
                        &config.anon_key,
                        &config.schema,
                        jwt,
                        &ids,
                    )
                    .await
                })
                .await;
            }
            Err(e) => {
                warn!(error = %e, "held tombstones: no bounded HTTP client — retried next cycle");
            }
        }
    }
    // Rows the live path received cut, whose cursor hold could not be armed: no
    // `sync_seq > cursor` window reaches them, so fetch them by id.
    if !sync_state.lock().await.held_node_refetches().is_empty() {
        match super::bounded_http_client() {
            Ok(http) => {
                fetch_held_node_refetches(ns, sync_state, live, |ids| async move {
                    replay_nodes_by_ids(
                        &http,
                        &config.base_url,
                        &config.anon_key,
                        &config.schema,
                        jwt,
                        &ids,
                    )
                    .await
                })
                .await;
            }
            Err(e) => {
                warn!(error = %e, "held node refetches: no bounded HTTP client — kept until the next catch-up cycle (a reconnect, resubscription or gap signal)");
            }
        }
    }
    // Comments and replies set aside without their author: the copy set aside cannot apply,
    // so each is fetched again; one that now carries its author applies.
    let asked = live.authorless_asked.lock().await.clone();
    let authorless = super::apply::set_aside_threads_without_author(
        ns,
        &live.order_cache,
        &asked,
        MAX_AUTHORLESS_REFETCH,
    )
    .await;
    if !authorless.is_empty() {
        match super::bounded_http_client() {
            Ok(http) => {
                refetch_authorless_thread_rows(
                    ns,
                    sync_state,
                    live,
                    authorless,
                    |ids| async move {
                        replay_nodes_by_ids(
                            &http,
                            &config.base_url,
                            &config.anon_key,
                            &config.schema,
                            jwt,
                            &ids,
                        )
                        .await
                    },
                )
                .await;
            }
            Err(e) => {
                warn!(error = %e, "comments set aside without their author: no bounded HTTP client — fetched at the next catch-up cycle");
            }
        }
    }
    true
}

/// The most comment and reply rows set aside without their author fetched again in one
/// catch-up (the rest wait for the next).
const MAX_AUTHORLESS_REFETCH: usize = 500;

/// Fetch again, by id, the comment and reply rows `ids` set aside without their author, and
/// apply each that now carries one (it lands, or waits for its link as any new comment does),
/// then retry the links refused for want of them. A row the workspace has deleted releases its
/// set-aside copy. Once fetched, an id is not asked for again this session (see
/// `LiveEdges::authorless_asked`): a row still without its author, or not returned, keeps its
/// set-aside copy until the next session. A failed fetch asks again at the next catch-up.
pub(super) async fn refetch_authorless_thread_rows<F, Fut>(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    live: &LiveEdges,
    ids: Vec<String>,
    fetch: F,
) where
    F: FnOnce(Vec<String>) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<Vec<RemoteApply>>>,
{
    let rows = match fetch(ids.clone()).await {
        Ok(rows) => rows,
        Err(e) => {
            warn!(error = %format!("{e:#}"), rows = ids.len(), "reconnect catch-up: cannot fetch the comments set aside without their author — tried again at the next catch-up");
            return;
        }
    };
    live.authorless_asked
        .lock()
        .await
        .extend(ids.iter().cloned());
    let mut applied = 0;
    for change in &rows {
        let RemoteApply::NodeUpsert { node } = change else {
            continue;
        };
        if !ids.contains(&node.id) {
            continue;
        }
        if node.is_deleted {
            // Deleted in the workspace: nothing is left to apply.
            sync_state.lock().await.unpark_row_up_to(&node.id, i64::MAX);
            continue;
        }
        if node.created_by_person.is_none() {
            continue;
        }
        let apply_gate = sync_state.lock().await.apply_gate();
        let _apply_step = apply_gate.lock().await;
        if apply_gained_row(
            ns,
            sync_state,
            &live.pending_edges,
            &live.order_cache,
            change,
        )
        .await
        {
            applied += 1;
        }
    }
    if applied > 0 {
        super::apply::retry_refused_typed_edges(ns, &live.order_cache).await;
        info!(applied, "reconnect catch-up: comments set aside without their author were fetched again with it");
    }
}

/// Try again the tombstone removals the tenant's access check refused. `fetch` reads the
/// given ids from the cloud. A tombstone that is still there is applied as the replay
/// would; one the tenant refuses again stays held (there is no cap, and nothing is deleted
/// that the tenant would not let this device check). A row that is live again means the
/// delete no longer stands, and a node the cloud no longer returns has nothing left to
/// apply: both are released. A missing row is ambiguous: a tombstone the cloud's 90-day
/// tombstone cleanup swept and a row hidden from this person look the same, so nothing is
/// removed locally and the note can come back after the next local edit or restart. That
/// is accepted: a delete this device never applied does not survive the cleanup.
/// A failed fetch, or a removal that fails for another reason, stays held. A removal tried
/// at [`MAX_CATCH_UP_RETRIES`] catch-ups without settling is then tried at most once per
/// [`HELD_RETRY_AFTER`] (still held), and at once when a new cloud event holds it again. Logs once per cycle, at
/// warn, how many tried are still held. Returns `true` when none tried is.
pub(super) async fn retry_held_tombstones<F, Fut>(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    live: &LiveEdges,
    fetch: F,
) -> bool
where
    F: FnOnce(Vec<String>) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<Vec<RemoteApply>>>,
{
    let held = held_due(sync_state, HeldItem::Tombstone).await;
    if held.is_empty() {
        return true;
    }
    let rows = match fetch(held.clone()).await {
        Ok(rows) => rows,
        Err(e) => {
            warn!(error = %format!("{e:#}"), held = held.len(), "reconnect catch-up: cannot fetch the held tombstones — kept until the next catch-up cycle");
            return false;
        }
    };
    let mut still_held = 0usize;
    for id in held {
        let settled = match rows.iter().find(|r| r.id() == id) {
            // Live again, or no longer returned: nothing to remove. A row that is not
            // returned is either a swept tombstone or hidden from this person; the two are
            // indistinguishable, so it is treated as settled and the local note is kept
            // (it can come back after the next local edit or restart; accepted).
            None => true,
            Some(change) if !change.is_node_tombstone() => true,
            Some(change) => {
                let apply_gate = sync_state.lock().await.apply_gate();
                let _apply_step = apply_gate.lock().await;
                matches!(
                    apply_change(ns, &live.pending_edges, &live.order_cache, change.clone()).await,
                    Ok(applied) if !applied.held_tombstone
                )
            }
        };
        if settled {
            sync_state.lock().await.release_tombstone(&id);
            // A held entry released without the removal completing (the row is live
            // again, or gone from the cloud): the journal protection it held goes too.
            // When the removal did complete, the apply released it already.
            super::apply::release_tombstone(&id);
        } else {
            still_held += 1;
            note_held_retry_failed(sync_state, HeldItem::Tombstone, &id).await;
        }
    }
    if let Err(e) = sync_state.lock().await.save() {
        warn!(error = %e, "reconnect catch-up: could not persist the released tombstones");
    }
    if still_held > 0 {
        warn!(
            held = still_held,
            "reconnect catch-up: tombstone removals the tenant's access check refused stay held — the rest of the catch-up went ahead; they are tried again at each catch-up"
        );
    }
    still_held == 0
}

/// Fetch whole, by id, the nodes whose cut live row could not be covered by the
/// cursor, and apply them. `fetch` reads the given ids from the cloud. A node the
/// cloud no longer returns (deleted, or hidden from this person) is released with
/// nothing applied; one that fails to apply, or a failed fetch, stays held for the
/// next cycle, up to [`MAX_CATCH_UP_RETRIES`] catch-ups that fail to apply it; after that it
/// is tried at most once per [`HELD_RETRY_AFTER`], and at once when a new cut row holds it
/// again. Returns `true` when
/// nothing tried is left held.
pub(super) async fn fetch_held_node_refetches<F, Fut>(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    live: &LiveEdges,
    fetch: F,
) -> bool
where
    F: FnOnce(Vec<String>) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<Vec<RemoteApply>>>,
{
    let held = held_due(sync_state, HeldItem::NodeRefetch).await;
    if held.is_empty() {
        return true;
    }
    let rows = match fetch(held.clone()).await {
        Ok(rows) => rows,
        Err(e) => {
            warn!(error = %format!("{e:#}"), held = held.len(), "reconnect catch-up: cannot fetch the held node rows — kept until the next catch-up cycle");
            return false;
        }
    };
    let mut all_done = true;
    for id in held {
        let mut settled = true;
        for change in rows.iter().filter(|r| r.id() == id) {
            if is_node_delete(change) {
                continue;
            }
            let apply_gate = sync_state.lock().await.apply_gate();
            let _apply_step = apply_gate.lock().await;
            if !apply_gained_row(
                ns,
                sync_state,
                &live.pending_edges,
                &live.order_cache,
                change,
            )
            .await
            {
                settled = false;
            }
        }
        if settled {
            let mut st = sync_state.lock().await;
            st.release_node_refetch(&id);
            if let Err(e) = st.save() {
                warn!(node_id = %id, error = %e, "reconnect catch-up: could not persist the released node refetch");
            }
        } else {
            all_done = false;
            note_held_retry_failed(sync_state, HeldItem::NodeRefetch, &id).await;
        }
    }
    all_done
}

/// The held `kind` items a catch-up still retries (see [`MAX_CATCH_UP_RETRIES`]), oldest
/// first.
async fn held_due(sync_state: &Arc<Mutex<SyncStateManager>>, kind: HeldItem) -> Vec<String> {
    let st = sync_state.lock().await;
    let held = match kind {
        HeldItem::Tombstone => st.held_tombstones(),
        HeldItem::HardDelete => st.held_hard_deletes(),
        HeldItem::NodeRefetch => st.held_node_refetches(),
    };
    held.iter()
        .filter(|id| st.held_retry_due(kind, id))
        .cloned()
        .collect()
}

/// A catch-up tried the held `kind` item `node_id` and it is still held. The last retry
/// says so, once, naming the item.
async fn note_held_retry_failed(
    sync_state: &Arc<Mutex<SyncStateManager>>,
    kind: HeldItem,
    node_id: &str,
) {
    if sync_state
        .lock()
        .await
        .note_held_retry_failed(kind, node_id)
    {
        warn!(
            node_id = %node_id,
            item = kind.as_str(),
            catch_ups = MAX_CATCH_UP_RETRIES,
            retry_every_secs = HELD_RETRY_AFTER.as_secs(),
            "reconnect catch-up: a held item was retried at every catch-up up to the bound without settling — now retried at most once per interval, or at once when a new cloud event for it arrives"
        );
    }
}

/// The ids among `rows` the cloud still holds as a live row. A tombstone is not one: the
/// row is deleted, and the cursor replay may already be past it.
pub(super) fn ids_with_a_live_row(rows: &[RemoteApply]) -> HashSet<String> {
    rows.iter()
        .filter(|r| !r.is_node_tombstone())
        .map(|r| r.id().to_string())
        .collect()
}

/// Apply again the cloud hard deletes whose removal was held back, now that a catch-up
/// runs. `cloud_holds` answers which of the given ids the cloud still has a row for
/// (live or tombstone). A row that is back means the delete no longer stands (the node
/// was re-created, or pushed from here) and the normal replay owns it; one still gone
/// is deleted exactly as the live path would. A lookup that fails leaves everything
/// held. A delete that fails at [`MAX_CATCH_UP_RETRIES`] catch-ups is left until a new
/// cloud delete holds it again, or [`HELD_RETRY_AFTER`] has passed since the last try. Returns `true` when nothing tried is
/// left held.
pub(super) async fn retry_held_hard_deletes<F, Fut>(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    live: &LiveEdges,
    cloud_holds: F,
) -> bool
where
    F: FnOnce(Vec<String>) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<HashSet<String>>>,
{
    let held = held_due(sync_state, HeldItem::HardDelete).await;
    if held.is_empty() {
        return true;
    }
    let present = match cloud_holds(held.clone()).await {
        Ok(p) => p,
        Err(e) => {
            warn!(error = %format!("{e:#}"), held = held.len(), "reconnect catch-up: cannot ask the cloud about held hard deletes — kept for the next cycle");
            return false;
        }
    };
    let mut all_done = true;
    for id in held {
        let settled = if present.contains(&id) {
            true
        } else {
            let gate = sync_state.lock().await.apply_gate();
            let _step = gate.lock().await;
            apply_change(
                ns,
                &live.pending_edges,
                &live.order_cache,
                RemoteApply::NodeDelete { id: id.clone() },
            )
            .await
            .is_ok()
        };
        if settled {
            let mut st = sync_state.lock().await;
            st.release_hard_delete(&id);
            if let Err(e) = st.save() {
                warn!(node_id = %id, error = %e, "reconnect catch-up: could not persist the released hard delete");
            }
        } else {
            all_done = false;
            note_held_retry_failed(sync_state, HeldItem::HardDelete, &id).await;
        }
    }
    all_done
}

#[cfg(test)]
thread_local! {
    /// Make the read of a page's local versions fail on this test thread.
    pub(crate) static FAIL_PAGE_VERSION_READ: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// Reconnect replay (T9, uses T10's primitive): pull every `nodes` row with
/// `sync_seq > cursor` and apply it locally. Runs at the top of each orchestrator
/// iteration so a freshly-(re)connected session closes the gap the down socket
/// left. Idempotent — re-applying our own writes is a no-op via
/// `apply_node_upsert`'s stale-version gate.
///
/// **The cursor advance is WITHHELD, not persisted here.** Advancing the cursor
/// commits "caught up through this seq", but catch-up cannot see every removal
/// (see [`replay_nodes_since`]): a node **hard**-deleted or access-revoked while
/// offline never appears in a `sync_seq > cursor` SELECT — the row is gone, or RLS
/// hides it — so the stale local copy is NOT removed by this replay. (A *soft*
/// delete does come through, as a tombstone row inside the window.) Removing the
/// rest is the membership reconcile's job. To make that dependency unbreakable,
/// this returns the advance as a [`PendingCursorAdvance`] rather than persisting
/// it; [`persist_reconnect_cursor`] releases it ONLY once
/// [`reconcile_membership`] has run in the SAME cycle (its [`ReconcileWitness`] is
/// required). Returns `None` when the replay GET itself failed — nothing to persist,
/// same as before (the cursor is retried whole next reconnect).
///
/// The relationship-sweep cursor set within this call is flushed by the eventual
/// `persist_reconnect_cursor` (or the reconcile's own save) — both share the one
/// `sync_state`.
/// The `(id, cloud_version)` pairs a replayed page may record as synced.
///
/// Two filters, for two different reasons:
/// - `sync_seq <= applied_up_to` — a halted page marks only the prefix that
///   actually ran. A page that halted before any row (`applied_up_to == None`)
///   marks nothing.
/// - not in `gate_declined` — the row's `sync_seq` IS covered by the watermark
///   (nothing is owed to the cursor for it), but the stale/LWW gate refused its
///   upsert, so the local row kept its own content and never held the cloud row's.
///   Recording `last_synced_cloud_version` there asserts a descent this device
///   cannot back, and the connect-heal sweep reads that assertion as permission to
///   write local content over the cloud row.
///
/// Tombstones and edges are dropped by `synced_node` — a node being removed is not
/// a node being synced.
fn markable_nodes(page: &[RemoteApply], outcome: &PageApplyOutcome) -> Vec<(String, u64)> {
    let Some(page_max) = outcome.applied_up_to else {
        return Vec::new();
    };
    page.iter()
        .filter(|c| c.sync_seq().is_some_and(|seq| seq <= page_max))
        .filter(|c| !outcome.gate_declined.contains(c.id()))
        .filter_map(|c| c.synced_node())
        .collect()
}

/// The rows of a node replay minus those the replay only returned because it re-reads below
/// the cursor (`pull::replay::OVERLAP`) and that this device already holds: a live row at or
/// below `cursor` whose version is no newer than the cloud version this device last converged
/// on. A row below the cursor that is new to this device (it committed late), or newer than
/// what is held, is kept; so is every row above the cursor and every tombstone, whose
/// application is idempotent. Without `cursor` nothing was re-read.
fn without_held_overlap(
    state: &SyncStateManager,
    cursor: Option<u64>,
    applies: Vec<RemoteApply>,
) -> Vec<RemoteApply> {
    let Some(cursor) = cursor else {
        return applies;
    };
    applies
        .into_iter()
        .filter(|change| {
            let RemoteApply::NodeUpsert { node } = change else {
                return true;
            };
            let below_cursor = u64::try_from(node.sync_seq).is_ok_and(|seq| seq <= cursor);
            let held = u64::try_from(node.version).is_ok_and(|version| {
                state
                    .get_node_state(&node.id)
                    .is_some_and(|held| held.last_synced_cloud_version >= version)
            });
            node.is_deleted || !(below_cursor && held)
        })
        .collect()
}

/// The rows of a relationship replay minus those the replay only returned because it re-reads
/// below the cursor (`pull::replay::OVERLAP`) and that this device already holds: an edge at or
/// below `cursor` whose id this device has recorded with the same endpoints. An edge carries no
/// version, so identity is the whole comparison: an edge below the cursor that is unknown here
/// (it committed late), or known with other endpoints, is kept, as is every edge above the
/// cursor. A held edge is dropped because applying it again could undo a move or removal made
/// here since. Without `cursor` nothing was re-read.
fn without_held_edge_overlap(
    state: &SyncStateManager,
    cursor: Option<u64>,
    applies: Vec<RemoteApply>,
) -> Vec<RemoteApply> {
    let Some(cursor) = cursor else {
        return applies;
    };
    applies
        .into_iter()
        .filter(|change| {
            let RemoteApply::RelUpsert { rel } = change else {
                return true;
            };
            let below_cursor = u64::try_from(rel.sync_seq).is_ok_and(|seq| seq <= cursor);
            let held = state
                .edge_endpoints(&rel.id)
                .is_some_and(|(a, b)| a == rel.in_node && b == rel.out_node);
            !(below_cursor && held)
        })
        .collect()
}

/// Is this row for a note deleted on this device whose cloud delete has not landed yet
/// (it sits in the pending-delete outbox) and that is still gone locally? Applying the
/// cloud's live copy would bring it back; the delete push wins instead. A note that
/// exists locally again (re-created under the same id) is not skipped.
pub(super) async fn local_delete_owed(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    change: &RemoteApply,
) -> bool {
    let Some((id, _)) = change.synced_node() else {
        return false;
    };
    if !sync_state.lock().await.pending_deletes().contains(&id) {
        return false;
    }
    matches!(ns.get_node(&id).await, Ok(None))
}

/// The rows of a cursor-replay page minus those [`local_delete_owed`] skips; `None`
/// when nothing is skipped (the common case costs one lookup of the outbox).
async fn without_owed_deletes(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    page: &[RemoteApply],
) -> Option<Vec<RemoteApply>> {
    if sync_state.lock().await.pending_deletes().is_empty() {
        return None;
    }
    let mut kept = Vec::with_capacity(page.len());
    for change in page {
        if local_delete_owed(ns, sync_state, change).await {
            debug!("reconnect replay: row skipped, its delete is still owed to the cloud");
        } else {
            kept.push(change.clone());
        }
    }
    (kept.len() != page.len()).then_some(kept)
}

/// Apply one row of the gained-collection replay. The caller holds the apply gate.
/// Returns `false` when the row failed to apply.
///
/// Leaves the evidence the removal journal reads, as every path that writes cloud
/// rows does: the row is flagged durably before the write, and settled after (the
/// confirmed version is the landed one when the row holds the cloud's text).
pub(super) async fn apply_gained_row(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    pending_edges: &Arc<Mutex<PendingEdges>>,
    order_cache: &OrderCache,
    change: &RemoteApply,
) -> bool {
    if local_delete_owed(ns, sync_state, change).await {
        debug!("membership reconcile: row skipped, its delete is still owed to the cloud");
        return true;
    }
    let (incoming_id, cloud_v) = match change.synced_node() {
        Some((id, v)) => (Some(id), Some(v)),
        None => (None, None),
    };
    let synced_content = change.synced_content();
    if let Some(id) = &incoming_id {
        let mut st = sync_state.lock().await;
        st.note_incoming(&[(id.clone(), synced_content.clone())]);
        if let Err(e) = st.flush_node_marks() {
            warn!(node_id = %id, error = %e, "membership reconcile: could not persist the incoming-row flag");
        }
    }
    let result = apply_change(ns, pending_edges, order_cache, change.clone()).await;
    if let Some(id) = incoming_id {
        // `(local version, cloud version, wrote the row)`.
        let landed = match &result {
            Ok(a) if a.converged => match (a.local_version, cloud_v) {
                (Some(v), Some(cv)) => Some((v.max(0) as u64, cv, true)),
                // Own echo: the gate matched local version == cloud version.
                (None, Some(cv)) => match a.held_version {
                    // The row already held the cloud's content at its own, lower version.
                    Some(held) => Some((held.max(0) as u64, cv, false)),
                    None => Some((cv, cv, false)),
                },
                _ => None,
            },
            _ => None,
        };
        let mut st = sync_state.lock().await;
        match landed {
            Some((local_v, cv, wrote)) => {
                let mark = synced_mark_version(local_v, cv);
                if wrote {
                    st.mark_synced_landed(&id, mark, local_v);
                } else {
                    st.mark_synced_echo(&id, mark, local_v);
                }
                if let Some(fingerprint) = synced_content {
                    st.record_synced_content(&id, fingerprint, cv);
                }
            }
            None => st.settle_incoming(std::slice::from_ref(&id)),
        }
        if let Err(e) = st.flush_node_marks() {
            warn!(node_id = %id, error = %e, "membership reconcile: could not persist the confirmed version");
        }
    }
    result.is_ok()
}

pub async fn run_reconnect_replay(
    config: &SyncConfig,
    jwt: &str,
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    cycle: CycleToken,
    progress_tx: &watch::Sender<String>,
    live: &LiveEdges,
) -> Option<PendingCursorAdvance> {
    let (cursor, node_overlap) = {
        let st = sync_state.lock().await;
        (st.last_sync_cursor(), st.node_overlap())
    };
    // Bound the replay client with the same 30s timeout as the other startup-sweep
    // steps. Replay pages the full history and gates `sweep_done`, so an untimed
    // `.send().await` that stalled would leave the pill frozen on "Syncing…".
    let http = match super::bounded_http_client() {
        Ok(c) => c,
        Err(e) => {
            warn!(error = %e, "reconnect replay: no bounded HTTP client — continuing with live sync");
            return None;
        }
    };
    match replay_nodes_since(
        &http,
        &config.base_url,
        &config.anon_key,
        &config.schema,
        jwt,
        cursor,
        node_overlap,
    )
    .await
    {
        Ok((applies, _batch_max, node_overlap_next)) => {
            // The replay re-reads below the cursor to catch a row that committed late; what
            // this device already holds is not applied again.
            let applies = without_held_overlap(&*sync_state.lock().await, cursor, applies);
            // Advance the cursor only to the highest *successfully-applied* seq.
            // On the first failure, stop — that row (and everything after it) is
            // replayed again on the next reconnect, never silently skipped.
            let mut applied_up_to = cursor;
            let mut halted = false;
            // The live path's buffer and sibling orders, not copies: an edge buffered
            // here waits for a node the live stream may deliver later, and an edge the
            // live stream buffered attaches when this replay lands its node (see
            // apply_change / drain_pending_edges). The cache is persistent, so a
            // has_child edge id learned by an earlier replay/session still resolves a
            // later `RelDeleteById`.
            let pending_edges = live.pending_edges.clone();
            let order_cache = live.order_cache.clone();
            let n = applies.len();
            let mut applied_count = 0usize;
            // Apply in pages — one `bulk_create`/`bulk_update` transaction per page,
            // instead of one autocommit write (one fsync) per row. The per-row fsync
            // is what dragged large (100k+) initial syncs; batching collapses a page's
            // writes and reads into a couple of round-trips. Pages are ascending in
            // `sync_seq`, so advancing the cursor to each fully-applied page's max
            // stays monotonic; a page that halts mid-fallback advances only to its
            // applied prefix and stops (the rest re-pulls next reconnect).
            for page in applies.chunks(APPLY_PAGE_SIZE) {
                let before = applied_up_to;
                // Coalesce THIS page's domain events into a single flush, scoped to
                // the page rather than the whole replay. `begin_batch_emit` buffers
                // events (last-write-wins per node) until the guard drops, so the app
                // renders the page as one burst; the batched apply writes through this
                // guard and must not open its own (nesting is unsupported). The buffer
                // is process-wide, so it also captures a concurrent FOREGROUND write's
                // event — held across the whole tens-of-thousands-of-rows replay, a
                // user's live edit would not render until sync finished. Scoping it to
                // one page bounds that delay to a single page's apply, and it is
                // dropped explicitly (before the inter-page yield) so those events —
                // the page's and any captured foreground edit's — flush promptly.
                // Page write and page sync marks are one step against a forced
                // replace-with-cloud (`SyncStateManager::apply_gate`): held until the
                // marks below are recorded.
                let apply_gate = sync_state.lock().await.apply_gate();
                let apply_step = apply_gate.lock().await;
                // A note deleted here whose delete has not reached the cloud yet stays
                // deleted: the delete push wins over the cloud's live copy.
                let kept = without_owed_deletes(ns, sync_state, page).await;
                let page: &[RemoteApply] = kept.as_deref().unwrap_or(page);
                // Write-ahead, durable before the page is written: these rows are
                // about to come from the cloud (see `note_incoming`), each with the
                // content it carries, so a row this page never writes (it halts before
                // it, or is aborted) is not taken for the cloud's text later.
                let incoming: Vec<(String, Option<String>)> = page
                    .iter()
                    .filter_map(|c| c.synced_node().map(|(id, _)| (id, c.synced_content())))
                    .collect();
                let page_ids: Vec<String> = incoming.iter().map(|(id, _)| id.clone()).collect();
                if !incoming.is_empty() {
                    let mut st = sync_state.lock().await;
                    st.note_incoming(&incoming);
                    if let Err(e) = st.flush_node_marks() {
                        warn!(error = %e, "reconnect: could not persist the incoming-row flags");
                    }
                }
                let page_batch = ns.begin_batch_emit();
                let outcome =
                    apply_node_upserts_batched(ns, &pending_edges, &order_cache, page).await;
                drop(page_batch);
                if let Some(s) = outcome.applied_up_to {
                    applied_up_to = Some(applied_up_to.map_or(s, |p| p.max(s)));
                }
                applied_count += outcome.applied_count;
                // Tombstones the tenant's access check refused to let this device remove:
                // the page went on past them, so they are remembered by id (durably, before
                // the cursor can pass them) and every catch-up cycle tries them again.
                if !outcome.held_tombstones.is_empty() {
                    let mut st = sync_state.lock().await;
                    for id in &outcome.held_tombstones {
                        st.hold_tombstone(id);
                    }
                    if let Err(e) = st.save() {
                        warn!(error = %e, "reconnect: could not persist the held tombstones");
                    }
                }
                // Record this page's converged nodes as synced, so the steady-state
                // push sweep converges instead of re-uploading the whole tenant on
                // every reconnect. One lock (and one batched version read) per page,
                // not per node. `mark_synced` is monotonic — a later local edit still
                // reads unsynced and is pushed, so this never suppresses a genuine
                // local change.
                let marked = markable_nodes(page, &outcome);
                // The content the cloud's rows hold, from the rows themselves: a key typed
                // between the bulk write and the read of the local row below must not become
                // the base of the field-wise merge.
                let page_content = page_content_fingerprints(page);
                // A page of nothing but tombstones and declined rows marks nothing —
                // skip the read and the lock rather than round-trip on an empty id set.
                let marked_ids: std::collections::HashSet<String> =
                    marked.iter().map(|(id, _)| id.clone()).collect();
                // Set when the local versions cannot be read: the page's rows were written
                // but get no mark, so their write-ahead flags stay. A pulled note keeps the
                // creation time it has in the workspace, so the flag (or the mark) is the
                // only thing that tells the removal wipe it is the workspace's.
                let mut unmarked = false;
                if !marked.is_empty() {
                    let ids: Vec<String> = marked.iter().map(|(id, _)| id.clone()).collect();
                    let read = ns.store().get_nodes_by_ids(&ids).await;
                    #[cfg(test)]
                    let read = if FAIL_PAGE_VERSION_READ.with(std::cell::Cell::get) {
                        Err(anyhow::anyhow!("the page's version read failed"))
                    } else {
                        read
                    };
                    let local_versions = read.unwrap_or_else(|e| {
                        warn!(error = %e, "reconnect: could not read the page's local versions — its rows stay flagged as the cloud's until a later pull or push marks them");
                        unmarked = true;
                        Default::default()
                    });
                    let mut st = sync_state.lock().await;
                    for (id, cloud_v) in marked {
                        // Absent locally (the row failed to write, or a later
                        // page's tombstone removed it) ⇒ nothing converged ⇒
                        // record nothing.
                        if let Some(node) = local_versions.get(&id) {
                            // The mark must be expressed in LOCAL version space
                            // (`find_unsynced_nodes` compares it against local
                            // versions), and the store lands a pulled row at
                            // `existing.version + 1` — below the cloud version
                            // whenever this page closed a multi-version cloud jump.
                            // Marking the raw cloud number there would put the node
                            // permanently beyond the sweep's reach.
                            let local_v = node.version.max(0) as u64;
                            st.mark_synced_landed(
                                &id,
                                synced_mark_version(local_v, cloud_v),
                                local_v,
                            );
                            // The landed row is the cloud's: the base of the
                            // field-wise merge.
                            if let Some(fingerprint) = page_content.get(&id) {
                                st.record_synced_content(&id, fingerprint.clone(), cloud_v);
                            }
                        }
                    }
                }
                // Settled: drop the write-ahead flags (rows the gate declined keep
                // their own text) and put the marks on disk now.
                // A halted page leaves the rows past its applied prefix flagged: some of
                // them may have been written by the bulk step before the failure, and
                // the replay that retries them settles them.
                let settle_ids: Vec<String> = page_ids
                    .iter()
                    .filter(|id| {
                        !(unmarked && marked_ids.contains(*id))
                            && (!outcome.halted
                                || marked_ids.contains(*id)
                                || outcome.gate_declined.contains(*id))
                    })
                    .cloned()
                    .collect();
                if !settle_ids.is_empty() {
                    let mut st = sync_state.lock().await;
                    st.settle_incoming(&settle_ids);
                    if let Err(e) = st.flush_node_marks() {
                        warn!(error = %e, "reconnect: could not persist the page's sync marks");
                    }
                }
                drop(apply_step);
                let _ = progress_tx.send(format!(
                    "{}/{} nodes",
                    with_commas(applied_count),
                    with_commas(n)
                ));
                if outcome.halted {
                    halted = true;
                    break;
                }
                // Incremental resume checkpoint: persist the node cursor
                // after each fully-applied page so an interrupted large initial sync
                // resumes from here instead of restarting the whole replay. Only when
                // the page advanced the watermark, to skip redundant saves. The
                // end-of-cycle `persist_reconnect_cursor` remains the reconcile-gated
                // authoritative release (monotonic, so it never rewinds this).
                if applied_up_to != before {
                    if let Some(s) = applied_up_to {
                        checkpoint_node_cursor(sync_state, s).await;
                    }
                }
                // Yield between page transactions so a foreground gRPC write waiting on
                // the single shared DB connection is scheduled in the gap, instead of
                // the replay immediately taking the connection for the next page. With
                // the per-page event scope above, this keeps local-first writes
                // responsive during a large catch-up rather than starved behind it.
                tokio::task::yield_now().await;
            }
            // Every row the replay read was applied (or is held durably, as a tombstone
            // the access check refused): what it learned about the rows below the cursor
            // holds. A halted replay keeps the old state, so the rows it did not apply are
            // read again.
            if !halted {
                sync_state.lock().await.keep_node_overlap(node_overlap_next);
            }
            // The node-replay events already flushed per page above, so the caught-up
            // nodes render progressively — and promptly — rather than waiting on the
            // (networked) relationship sweep below.
            // Relationship reconciliation sweep (T10). The node replay above
            // only restores node CONTENT via NodeUpsert — it never recreates the
            // `has_child` EDGE. An edge dropped on the live Realtime channel is
            // otherwise never re-pulled, leaving the child orphaned under its parent.
            //
            // Re-pull `relationships` with `sync_seq > last_rel_cursor` via a
            // DEDICATED cursor — the node and relationship `sync_seq` sequences are
            // independent, so the node cursor can't track edges. The node replay ran
            // first, so the endpoints are already present and edges APPLY rather than
            // buffer; `create_parent_edge` is idempotent. A fresh/wiped daemon has
            // `rel_cursor = None` and re-pulls every edge (consistent because both
            // cursors live in the one state file and are wiped together). This
            // replaces the interim "sweep all edges from 0 every reconnect".
            let (rel_cursor, rel_overlap) = {
                let st = sync_state.lock().await;
                (st.last_rel_cursor(), st.rel_overlap())
            };
            // What the sweep learned about the edges below the cursor, kept only once every
            // edge it read is applied or kept durably: the same condition that lets the
            // cursor pass the whole batch.
            let mut rel_overlap_next: Option<OverlapState> = None;
            let mut batch_passed = false;
            // The sweep's batch max and the buffered links, when the only thing that held
            // the cursor below it was edges waiting for their nodes (see below).
            let mut held_by_buffered: Option<(u64, Vec<HeldEdge>)> = None;
            // Edges dropped from a full buffer from here on: one of them may have been a
            // held-back link, which then no longer shows in the buffer yet never attached.
            let dropped_before = live.pending_edges.lock().await.dropped();
            // Set only by a sweep that answered and applied every edge it carried.
            let mut edges_complete = false;
            live.note_pulled(applies.iter().filter_map(|c| c.sync_seq()).max(), None);
            match replay_relationships_since(
                &http,
                &config.base_url,
                &config.anon_key,
                &config.schema,
                jwt,
                rel_cursor,
                rel_overlap,
            )
            .await
            {
                Ok((rel_applies, rel_max, overlap_next)) => {
                    rel_overlap_next = Some(overlap_next);
                    // The replay re-reads below the cursor to catch an edge that committed
                    // late; what this device already holds is not applied again.
                    let rel_applies = without_held_edge_overlap(
                        &*sync_state.lock().await,
                        rel_cursor,
                        rel_applies,
                    );
                    let rn = rel_applies.len();
                    live.note_pulled(None, rel_max);
                    // Cold-sweep fast path: on a from-scratch sweep
                    // (`rel_cursor == None`) every parent is fresh, so the has_child
                    // bulk applies in ONE transaction instead of one create_parent_edge
                    // per edge (the dominant cost once the node apply is batched). Only
                    // advance the cursor on FULL success; on any issue fall through to
                    // the per-row loop, which is idempotent and keeps buffering /
                    // repositioning / member_of exactly as before. The guard drops at
                    // the end of this block, before the per-row branch opens its own.
                    let sweep = if rel_cursor.is_none() {
                        let _rel_batch = ns.begin_batch_emit();
                        apply_cold_rel_sweep_batched(ns, &pending_edges, &order_cache, &rel_applies)
                            .await
                    } else {
                        ColdRelSweep::FellBack
                    };
                    let batched = !matches!(sweep, ColdRelSweep::FellBack);
                    if matches!(sweep, ColdRelSweep::Applied) {
                        edges_complete = true;
                        batch_passed = true;
                    }
                    if batched {
                        // Applied → advance to the page max. Deferred → hold the cursor
                        // just below the earliest member_of edge buffered to the in-memory
                        // pending_edges, so a restart before it drains re-pulls it rather
                        // than skipping it forever; the bulk-applied edges past that seq
                        // re-apply idempotently on the re-pull.
                        let advance = cold_rel_cursor_advance(&sweep, rel_max);
                        if let Some(rc) = advance {
                            sync_state.lock().await.set_rel_cursor(rc);
                        }
                        // As in the per-row pass below: once every deferred edge has left
                        // the buffer (attached, or settled because its node is deleted) the
                        // cursor can pass the batch.
                        if let (ColdRelSweep::Deferred { .. }, Some(max)) = (&sweep, rel_max) {
                            let buffered = buffered_links(&pending_edges).await;
                            let held = rel_applies
                                .iter()
                                .filter_map(|change| {
                                    let link = link_of(change)?;
                                    let RemoteApply::RelUpsert { rel } = change else {
                                        return None;
                                    };
                                    buffered.contains(&link).then(|| HeldEdge {
                                        link,
                                        rel: (**rel).clone(),
                                    })
                                })
                                .collect();
                            held_by_buffered = Some((max, held));
                        }
                        if rn > 0 {
                            // The cursor as stored, which never moves back: the sweep's own
                            // advance is lower whenever it only re-read edges below it.
                            let stored = sync_state.lock().await.last_rel_cursor();
                            info!(
                                edges = rn,
                                rel_cursor = ?stored,
                                batched = true,
                                "reconnect replay: relationship reconciliation sweep"
                            );
                        }
                    } else {
                        // Advance the cursor only to the max sync_seq of the contiguous
                        // edges that DURABLY applied. Edges arrive in sync_seq order; the
                        // first that buffers (endpoint not landed) or fails opens a gap —
                        // past it the cursor must not move, or those edges are never
                        // re-pulled (a buffered edge that doesn't survive restart would be
                        // lost). A re-pull of an already-applied edge is idempotent.
                        let mut applied_through: Option<u64> = None;
                        let mut gap = false;
                        // Links this sweep buffered, and whether any edge was held back
                        // WITHOUT a buffer entry (a failed apply): the buffer
                        // cannot say when such an edge applies, so it keeps the cursor held.
                        let mut deferred_links: Vec<HeldEdge> = Vec::new();
                        let mut gap_unbuffered = false;
                        // What the per-row pass did with each edge, for the log line below.
                        let (mut row_applied, mut row_buffered, mut row_failed) =
                            (0usize, 0usize, 0usize);
                        // Same render-coalescing for the edge sweep — one burst, not
                        // one re-render per edge.
                        let mut rel_batch = ChunkedBatch::new(ns, APPLY_PAGE_SIZE);
                        let mut rel_count = 0usize;
                        for change in rel_applies {
                            let seq =
                                match &change {
                                    nodespace_sync::pull::supabase::RemoteApply::RelUpsert {
                                        rel,
                                    } if rel.sync_seq >= 0 => Some(rel.sync_seq as u64),
                                    _ => None,
                                };
                            // The row of an edge that may wait, kept in case it does.
                            let link = link_of(&change).and_then(|link| match &change {
                                RemoteApply::RelUpsert { rel } => Some(HeldEdge {
                                    link,
                                    rel: (**rel).clone(),
                                }),
                                _ => None,
                            });
                            match apply_change(ns, &pending_edges, &order_cache, change)
                                .await
                                .map(|a| a.durable)
                            {
                                Ok(true) if !gap => {
                                    row_applied += 1;
                                    if let Some(s) = seq {
                                        applied_through =
                                            Some(applied_through.map_or(s, |m| m.max(s)));
                                    }
                                }
                                Ok(true) => row_applied += 1, // applied, but after a gap — hold the cursor
                                Ok(false) => {
                                    row_buffered += 1;
                                    gap = true;
                                    match link {
                                        // buffered: its node has not landed
                                        Some(link) => deferred_links.push(link),
                                        // deferred without a buffer entry (a failed apply)
                                        None => gap_unbuffered = true,
                                    }
                                }
                                Err(()) => {
                                    row_failed += 1;
                                    gap = true;
                                    gap_unbuffered = true;
                                }
                            }
                            rel_count += 1;
                            rel_batch.row_done().await;
                            if rel_count.is_multiple_of(PROGRESS_EMIT_EVERY) {
                                let _ = progress_tx.send(format!(
                                    "{}/{} links",
                                    with_commas(rel_count),
                                    with_commas(rn)
                                ));
                            }
                        }
                        rel_batch.finish(); // flush the coalesced edge-apply burst
                                            // No gap → safe to jump to the batch max (covers no-op RelUpserts
                                            // that carry a seq but apply trivially); otherwise the low-water mark.
                        let advance = if gap { applied_through } else { rel_max };
                        edges_complete = !gap;
                        batch_passed = !gap;
                        if let (true, Some(max)) = (gap && !gap_unbuffered, rel_max) {
                            held_by_buffered = Some((max, deferred_links));
                        }
                        if let Some(rc) = advance {
                            sync_state.lock().await.set_rel_cursor(rc);
                        }
                        if rn > 0 {
                            // The cursor as stored, which never moves back: `advance` is the
                            // last edge applied before a gap, lower than the cursor whenever
                            // the gap lies in the re-read below it.
                            let stored = sync_state.lock().await.last_rel_cursor();
                            info!(
                                edges = rn,
                                rel_cursor = ?stored,
                                had_gap = gap,
                                applied = row_applied,
                                buffered = row_buffered,
                                failed = row_failed,
                                "reconnect replay: relationship reconciliation sweep"
                            );
                        }
                    }
                }
                Err(e) => {
                    if !note_cloud_refusal(sync_state, &e).await {
                        warn!(error = %format!("{e:#}"), "reconnect relationship sweep failed — continuing with live sync")
                    }
                }
            }
            // Edges the sweep could not apply wait in the buffer for a node this device
            // does not hold. The node replay above fetches by cursor and cannot reach a
            // node that lies below it (Realtime dropped it or is late with it), and no
            // later cycle may come, so fetch those nodes by id now.
            // A halted replay (a failed row) still gets this: it only lands nodes the
            // edges name, through the same gated path as any pulled row.
            // The edges kept waiting from earlier catch-ups (and earlier sessions: the buffer
            // lives in memory) are checked against the workspace and put back in the buffer
            // first, so the fetch below asks for their nodes too.
            settle_waiting_edges(&http, config, jwt, ns, sync_state, live).await;
            fetch_nodes_for_buffered_edges(&http, config, jwt, ns, sync_state, live).await;
            // The gap that held the relationship cursor was those buffered edges: with
            // them attached the cursor can pass the batch, or every cycle would pull and
            // re-apply the whole batch again.
            // An edge still waiting holds the cursor below it only for a bounded number of
            // catch-ups: after that it is kept as a waiting edge (it survives a restart and
            // applies when its node lands) and the cursor passes it, or one edge whose node
            // never comes would have every catch-up read every edge after it again.
            // A held edge that left the buffer without applying here (the full buffer
            // dropped it, or a live drain holds it for a moment) and whose node is not known
            // deleted is kept the same way before the cursor passes it, so no edge the cursor
            // passes lives only in memory.
            if let Some((rel_max, held)) = held_by_buffered {
                let buffered = buffered_links(&live.pending_edges).await;
                let (still, left): (Vec<HeldEdge>, Vec<HeldEdge>) =
                    held.into_iter().partition(|h| buffered.contains(&h.link));
                let left = left_unapplied(ns, live, left).await;
                let kept_left = keep_edges(sync_state, &left).await.is_some();
                if !kept_left {
                    // Not on disk: the cursor stays where the sweep put it.
                } else if still.is_empty() {
                    sync_state.lock().await.set_rel_cursor(rel_max);
                    batch_passed = true;
                    // Every held-back edge attached: the sweep is complete after all —
                    // unless the buffer dropped an edge meanwhile, which may be one of them.
                    edges_complete = left.is_empty()
                        && live.pending_edges.lock().await.dropped() == dropped_before;
                } else if let Some(advance) = wait_out_edges(sync_state, &still, rel_max).await {
                    sync_state.lock().await.set_rel_cursor(advance);
                    batch_passed = advance >= rel_max;
                }
            }
            if let (true, Some(next)) = (batch_passed, rel_overlap_next) {
                sync_state.lock().await.keep_rel_overlap(next);
            }
            // Mentions reconciliation sweep. The node replay reconciles each node's
            // content-derived mentions as it lands, but a mention whose target has a
            // higher sync_seq than its source is applied on a later page — so at
            // source-apply time the target is absent and the mention is skipped,
            // leaving a cold-pulled device with empty cross-references / backlinks.
            // Now that every replayed endpoint is present, re-derive mentions for the
            // batch so those skipped edges land. Coalesced into one render burst;
            // idempotent, so an already-complete set is a cheap no-op.
            reconcile_mentions_chunked(ns, &applies, APPLY_PAGE_SIZE).await;
            if n > 0 {
                info!(replayed = n, halted_on_failure = halted, cursor = ?applied_up_to, "reconnect replay: applied missed changes");
            }
            // Withhold the advance for persist_reconnect_cursor to release once the
            // membership reconcile has run this cycle. `set_sync_cursor` there stays
            // monotonic, so it still flushes any higher value the live apply advanced
            // in-memory while this batch was empty (the case a "save only on non-empty
            // batch" guard would have dropped).
            Some(PendingCursorAdvance {
                applied_up_to,
                halted,
                edges_complete: edges_complete && !halted,
                cycle,
            })
        }
        Err(e) => {
            if !note_cloud_refusal(sync_state, &e).await {
                warn!(error = %format!("{e:#}"), "reconnect replay failed — continuing with live sync");
            }
            None
        }
    }
}

/// The most nodes one cycle fetches for buffered edges. A buffer naming more is
/// worked down over the following cycles: ids the cloud could not give are set aside
/// (`LiveEdges::unresolved`) for a while, so they do not hold the rest back.
const MAX_BUFFERED_EDGE_FETCH: usize = 2_000;

/// How many unresolved ids are remembered; past it the map starts over.
const MAX_UNRESOLVED_REMEMBERED: usize = 20_000;

/// Fetch, by id, the nodes the buffered edges name and this device does not hold, and
/// apply them (an applied node attaches the edges waiting for it). A node the cloud
/// gives as deleted can never land, so the edges naming it are settled (taken out of the
/// buffer, never applied) and it is not asked for again this session. A node the cloud
/// does not give this person at all (outside what they may read, or late) stays missing,
/// is left alone for a while, and its edges stay buffered (held once, and
/// capped like any other).
async fn fetch_nodes_for_buffered_edges(
    http: &reqwest::Client,
    config: &SyncConfig,
    jwt: &str,
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    live: &LiveEdges,
) {
    let named = buffered_edge_endpoints(&live.pending_edges).await;
    if named.is_empty() {
        return;
    }
    let present = match ns.store().get_nodes_by_ids(&named).await {
        Ok(nodes) => nodes,
        Err(e) => {
            warn!(error = %e, "reconnect replay: could not tell which nodes the buffered edges wait for");
            return;
        }
    };
    // Nodes an earlier fetch this session found deleted, named again by an edge the
    // replay re-read in its overlap window: settled without asking again.
    let known_gone: HashSet<String> = {
        let deleted = live.deleted_in_cloud.lock().await;
        named
            .iter()
            .filter(|id| !present.contains_key(*id) && deleted.contains(*id))
            .cloned()
            .collect()
    };
    let settled = settle_buffered_edges_naming(&live.pending_edges, &known_gone).await;
    if settled > 0 {
        info!(
            edges = settled,
            nodes = known_gone.len(),
            "reconnect replay: settled edges into nodes the workspace deleted (known from an earlier catch-up)"
        );
    }
    let mut missing: Vec<String> = {
        let unresolved = live.unresolved.lock().await;
        named
            .into_iter()
            .filter(|id| {
                !present.contains_key(id)
                    && !known_gone.contains(id)
                    && unresolved
                        .get(id)
                        .is_none_or(|at| at.elapsed() >= UNRESOLVED_RETRY_AFTER)
            })
            .collect()
    };
    missing.truncate(MAX_BUFFERED_EDGE_FETCH);
    if missing.is_empty() {
        return;
    }
    let applies = match replay_nodes_by_ids(
        http,
        &config.base_url,
        &config.anon_key,
        &config.schema,
        jwt,
        &missing,
    )
    .await
    {
        Ok(applies) => applies,
        Err(e) => {
            if !note_cloud_refusal(sync_state, &e).await {
                warn!(error = %format!("{e:#}"), "reconnect replay: could not fetch the nodes the buffered edges wait for — they stay buffered");
            }
            return;
        }
    };
    let mut landed = 0usize;
    {
        let mut batch = ChunkedBatch::new(ns, APPLY_PAGE_SIZE);
        for change in &applies {
            // Deletes belong to the cursor path, as in the gained-collection replay.
            if is_node_delete(change) {
                continue;
            }
            {
                let apply_gate = sync_state.lock().await.apply_gate();
                let _apply_step = apply_gate.lock().await;
                if apply_gained_row(
                    ns,
                    sync_state,
                    &live.pending_edges,
                    &live.order_cache,
                    change,
                )
                .await
                {
                    landed += 1;
                }
            }
            batch.row_done().await;
        }
        batch.finish();
    }
    // What did not land is told apart. Given as deleted: it never will, so the edges
    // naming it are settled and it is remembered, or every catch-up would hold the edge
    // cursor below them and ask for it again. Not given, or failed to apply: left alone
    // for a while, then asked for again.
    if let Ok(now) = ns.store().get_nodes_by_ids(&missing).await {
        let gone: HashSet<String> = applies
            .iter()
            .filter(|c| c.is_node_tombstone() && !now.contains_key(c.id()))
            .map(|c| c.id().to_string())
            .filter(|id| missing.contains(id))
            .collect();
        let settled = settle_buffered_edges_naming(&live.pending_edges, &gone).await;
        if settled > 0 {
            info!(
                edges = settled,
                nodes = gone.len(),
                "reconnect replay: settled edges into nodes the workspace deleted"
            );
        }
        {
            let mut deleted = live.deleted_in_cloud.lock().await;
            if deleted.len() + gone.len() > MAX_UNRESOLVED_REMEMBERED {
                deleted.clear();
            }
            deleted.extend(gone.iter().cloned());
        }
        let mut unresolved = live.unresolved.lock().await;
        unresolved.retain(|_, at| at.elapsed() < UNRESOLVED_RETRY_AFTER);
        if unresolved.len() >= MAX_UNRESOLVED_REMEMBERED {
            unresolved.clear();
        }
        let at = std::time::Instant::now();
        unresolved.extend(
            missing
                .iter()
                .filter(|id| !now.contains_key(*id) && !gone.contains(*id))
                .map(|id| (id.clone(), at)),
        );
    }
    info!(
        wanted = missing.len(),
        fetched = applies.len(),
        landed,
        "reconnect replay: fetched the nodes buffered edges were waiting for"
    );
}

/// An edge a relationship sweep held back because it waits for a node: its link and its
/// cloud row.
struct HeldEdge {
    link: EdgeLink,
    rel: SupabaseRelationship,
}

/// Count one more catch-up for each edge in `still` (held back by this sweep and still
/// waiting after the fetch by id) and say how far the relationship cursor may go: to
/// `rel_max` when every one of them has waited through [`MAX_CATCH_UP_RETRIES`] catch-ups,
/// otherwise just below the lowest that has not. An edge reaching the bound is logged once,
/// by name. `None` (the cursor stays where it is) when the count could not be written: an
/// edge the cursor passes must be on disk first.
async fn wait_out_edges(
    sync_state: &Arc<Mutex<SyncStateManager>>,
    still: &[HeldEdge],
    rel_max: u64,
) -> Option<u64> {
    let (rows, counts) = keep_edges(sync_state, still).await?;
    let mut lowest_holding: Option<u64> = None;
    for (edge, (waited, reached)) in rows.iter().zip(counts) {
        if reached {
            warn!(
                kind = %edge.rel_type,
                from = %edge.in_node,
                to = %edge.out_node,
                sync_seq = edge.seq,
                catch_ups = MAX_CATCH_UP_RETRIES,
                "reconnect replay: an edge waiting for its node no longer holds the relationship cursor — it is kept and applied when its node arrives"
            );
        }
        if waited < MAX_CATCH_UP_RETRIES {
            let seq = u64::try_from(edge.seq).ok()?;
            lowest_holding = Some(lowest_holding.map_or(seq, |low| low.min(seq)));
        }
    }
    Some(lowest_holding.map_or(rel_max, |seq| seq.saturating_sub(1)))
}

/// The kept record of each of `held` (see [`WaitingEdge`]).
fn waiting_rows(held: &[HeldEdge]) -> Option<Vec<WaitingEdge>> {
    held.iter()
        .map(|h| {
            Some(WaitingEdge {
                edge_id: h.rel.id.clone(),
                rel_type: h.link.0.clone(),
                in_node: h.link.1.clone(),
                out_node: h.link.2.clone(),
                seq: h.rel.sync_seq,
                row: serde_json::to_string(&h.rel).ok()?,
                waited: 0,
            })
        })
        .collect()
}

/// Keep `held` as waiting edges, durably, counting one more catch-up for each. Returns the
/// records and their counts; `None` when they could not be written (nothing the cursor would
/// pass is then on disk, so the caller leaves the cursor where it is).
async fn keep_edges(
    sync_state: &Arc<Mutex<SyncStateManager>>,
    held: &[HeldEdge],
) -> Option<(Vec<WaitingEdge>, Vec<(u32, bool)>)> {
    let Some(rows) = waiting_rows(held) else {
        warn!("reconnect replay: an edge waiting for its node could not be recorded — the relationship cursor stays below it");
        return None;
    };
    match sync_state.lock().await.note_edges_waited(&rows) {
        Ok(counts) => Some((rows, counts)),
        Err(e) => {
            warn!(error = %format!("{e:#}"), "reconnect replay: could not record the edges waiting for their nodes — the relationship cursor stays below them");
            None
        }
    }
}

/// Of the held edges that left the buffer, those that did not apply here and do not name a
/// node the workspace deleted: dropped from a full buffer, or held by a live drain for a
/// moment.
async fn left_unapplied(
    ns: &Arc<NodeService>,
    live: &LiveEdges,
    left: Vec<HeldEdge>,
) -> Vec<HeldEdge> {
    if left.is_empty() {
        return left;
    }
    let deleted: HashSet<String> = {
        let deleted = live.deleted_in_cloud.lock().await;
        left.iter()
            .flat_map(|h| [&h.link.1, &h.link.2])
            .filter(|id| deleted.contains(*id))
            .cloned()
            .collect()
    };
    let mut kept = Vec::new();
    for h in left {
        let (kind, from, to) = &h.link;
        if deleted.contains(from) || deleted.contains(to) {
            continue;
        }
        if !edge_applied_here(ns, kind, from, to).await {
            kept.push(h);
        }
    }
    kept
}

/// Whether this device's store holds the edge `kind` from `from` to `to` (the workspace's
/// direction: a membership is stored the other way round here). A store that cannot be
/// read answers "no", so the caller keeps the edge.
async fn edge_applied_here(ns: &Arc<NodeService>, kind: &str, from: &str, to: &str) -> bool {
    let (a, b) = if kind == "member_of" {
        (to, from)
    } else {
        (from, to)
    };
    matches!(
        ns.store().get_relationship_record(a, b, kind).await,
        Ok(Some(_))
    )
}

/// Check the kept waiting edges against the workspace and the buffer, once per catch-up.
///
/// The first catch-up of a session reads every kept edge by id; later ones read only those
/// not in the buffer. A kept edge is forgotten only when it no longer needs keeping: it
/// applied here, it names a node the workspace deleted, the workspace no longer returns it
/// (a cloud edge delete leaves no tombstone, so this is how one made while this device was
/// away is seen), or applying the workspace's current row now lands it. Otherwise the
/// stored row is replaced by the workspace's current one and applied, which puts the edge
/// back in the buffer. A failed read or apply forgets nothing: the next catch-up tries
/// again, so a transient error never loses an edge the cursor has passed.
async fn settle_waiting_edges(
    http: &reqwest::Client,
    config: &SyncConfig,
    jwt: &str,
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    live: &LiveEdges,
) {
    use std::sync::atomic::Ordering;
    let kept = sync_state.lock().await.waiting_edges();
    if kept.is_empty() {
        live.waiting_checked.store(true, Ordering::SeqCst);
        return;
    }
    let first = !live.waiting_checked.load(Ordering::SeqCst);
    let buffered = buffered_links(&live.pending_edges).await;
    let mut forget: Vec<String> = Vec::new();
    let mut todo: Vec<WaitingEdge> = Vec::new();
    for w in kept {
        let link = (w.rel_type.clone(), w.in_node.clone(), w.out_node.clone());
        let in_buffer = buffered.contains(&link);
        if in_buffer && !first {
            continue;
        }
        let names_deleted = {
            let deleted = live.deleted_in_cloud.lock().await;
            deleted.contains(&w.in_node) || deleted.contains(&w.out_node)
        };
        if names_deleted
            || (!in_buffer && edge_applied_here(ns, &w.rel_type, &w.in_node, &w.out_node).await)
        {
            forget.push(w.edge_id);
        } else {
            todo.push(w);
        }
    }
    let mut checked = true;
    if !todo.is_empty() {
        let ids: Vec<String> = todo.iter().map(|w| w.edge_id.clone()).collect();
        match replay_relationships_by_ids(
            http,
            &config.base_url,
            &config.anon_key,
            &config.schema,
            jwt,
            &ids,
        )
        .await
        {
            Err(e) => {
                checked = false;
                if !note_cloud_refusal(sync_state, &e).await {
                    warn!(error = %format!("{e:#}"), edges = ids.len(), "reconnect replay: could not read the kept waiting edges — kept, and read again at the next catch-up");
                }
            }
            Ok(rows) => {
                let mut current: HashMap<String, SupabaseRelationship> =
                    rows.into_iter().map(|r| (r.id.clone(), r)).collect();
                let (mut restored, mut gone) = (0usize, 0usize);
                for w in todo {
                    let Some(rel) = current.remove(&w.edge_id) else {
                        // The workspace no longer holds it: it must never apply.
                        purge_waiting_link(live, &w).await;
                        forget.push(w.edge_id);
                        gone += 1;
                        continue;
                    };
                    if let Ok(row) = serde_json::to_string(&rel) {
                        if row != w.row {
                            sync_state
                                .lock()
                                .await
                                .replace_waiting_edge_row(&w.edge_id, &row);
                        }
                    }
                    let apply_gate = sync_state.lock().await.apply_gate();
                    let _apply_step = apply_gate.lock().await;
                    match apply_change(
                        ns,
                        &live.pending_edges,
                        &live.order_cache,
                        RemoteApply::RelUpsert { rel: Box::new(rel) },
                    )
                    .await
                    {
                        Ok(applied) if applied.durable => forget.push(w.edge_id),
                        Ok(_) => restored += 1,
                        Err(()) => {
                            checked = false;
                            warn!(edge_id = %w.edge_id, kind = %w.rel_type, from = %w.in_node, to = %w.out_node, "reconnect replay: a kept waiting edge could not be put back — kept, and tried again at the next catch-up");
                        }
                    }
                }
                if restored > 0 || gone > 0 {
                    info!(
                        waiting = restored,
                        deleted_in_workspace = gone,
                        "reconnect replay: checked the edges kept waiting for their nodes"
                    );
                }
            }
        }
    }
    if !forget.is_empty() {
        sync_state.lock().await.forget_waiting_edges(&forget);
    }
    if checked {
        live.waiting_checked.store(true, Ordering::SeqCst);
    }
}

/// Drop the buffered link of the kept waiting edge `w`.
async fn purge_waiting_link(live: &LiveEdges, w: &WaitingEdge) {
    purge_buffered_link(
        &live.pending_edges,
        (w.rel_type.as_str(), w.in_node.as_str(), w.out_node.as_str()),
    )
    .await;
}

/// Persist the reconnect replay's withheld cursor advance — the ONLY place the
/// reconnect node cursor is written to disk.
///
/// Gated two ways so the "reconcile before cursor persist" ordering is enforced
/// rather than left to call order:
///
/// - **Structural (compile-time):** it cannot be called without a
///   [`ReconcileWitness`], which only [`reconcile_membership`] produces. So the
///   reconnect cursor can never advance in a cycle that skipped the reconcile — the
///   one step that removes rows the upsert-only replay cannot.
/// - **Same-cycle (runtime):** the pending advance and the witness must carry the
///   SAME [`CycleToken`]. A mismatch means a stale advance was paired with an
///   unrelated cycle's witness — a programming error, refused with a hard error +
///   log rather than silently persisting a cursor whose cycle was never reconciled.
///
/// `set_sync_cursor` is monotonic, so this also flushes any higher value the live
/// apply advanced in-memory and the relationship-sweep cursor set during the replay.
pub async fn persist_reconnect_cursor(
    sync_state: &Arc<Mutex<SyncStateManager>>,
    pending: PendingCursorAdvance,
    witness: ReconcileWitness,
) -> Result<()> {
    if pending.cycle != witness.cycle {
        error!(
            pending_cycle = ?pending.cycle,
            witness_cycle = ?witness.cycle,
            "reconnect cursor persist refused: replay and membership reconcile are from different cycles — cursor NOT advanced"
        );
        bail!("reconnect cursor persist: replay/reconcile cycle mismatch");
    }
    let mut st = sync_state.lock().await;
    if let Some(s) = pending.applied_up_to {
        st.set_sync_cursor(s);
    }
    if let Err(e) = st.save() {
        warn!(error = %e, "reconnect replay: cursor save failed");
    }
    Ok(())
}

/// Reconcile collection membership on reconnect (T9).
///
/// Realtime only streams post-join changes and cursor replay only ever *adds*
/// rows (`sync_seq > cursor`), so a membership change during an outage is invisible
/// to both: a **gained** collection's rows predate the cursor, and a **lost**
/// collection's rows are simply hidden by RLS (never seen as deleted). This closes
/// the gap by diffing the live `my_collection_ids()` set against the last-known set:
///
/// - **gained** → replay from cursor 0 so the now-visible pre-cursor rows land
///   (idempotent: `apply_node_upsert`'s stale-version gate skips rows already
///   current locally). Bounded by RLS to what the user may see.
/// - **lost** → drop that collection's local content via its `has_child` subtree
///   ([`drop_collection_subtree`]) and the roots filed into it through `member_of`
///   ([`drop_lost_member_roots`]), except those also filed into a collection that
///   is not lost.
///
/// Best-effort: a failed fetch leaves the known set untouched and is retried next
/// reconnect. A collection is folded into / removed from the persisted set ONLY
/// once its catch-up replay / subtree drop actually succeeded — a failure is
/// retried next reconnect, never swallowed (the same silent-gap guard the cursor
/// replay uses).
///
/// A read that looks like a wholesale loss ([`is_suspicious_wholesale_loss`]) still
/// applies its gains; its losses wait until later reads corroborate them
/// ([`wholesale_loss_held`]).
///
/// `edges_complete` says the local `has_child` / `member_of` edges are known to be
/// complete (this cycle's replay of nodes and edges finished and left no edge
/// buffered). Only then may a collection be judged a root on this device and dropped
/// for a missing membership edge of the person; otherwise a sub-collection whose
/// parent edge has not arrived yet would look like a root, so the judgment stays
/// with the accessibility probe alone (keep).
///
/// Returns a [`ReconcileWitness`] on EVERY path (including the fail-safe early
/// returns — the reconcile still executed and made its decision this cycle). The
/// witness is the token [`persist_reconnect_cursor`] requires to release the
/// replay's withheld cursor advance, so the cursor cannot advance in a cycle where
/// this function was never called.
pub async fn reconcile_membership(
    config: &SyncConfig,
    jwt: &str,
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    cycle: CycleToken,
    edges_complete: bool,
) -> ReconcileWitness {
    // Timeout-bounded so a hung RPC can't stall the reconnect indefinitely.
    let http = match super::bounded_http_client() {
        Ok(c) => c,
        Err(e) => {
            warn!(error = %e, "membership reconcile: no bounded HTTP client — keeping known set");
            return ReconcileWitness { cycle };
        }
    };
    let current = match fetch_my_collections(
        &http,
        &config.base_url,
        &config.anon_key,
        &config.schema,
        jwt,
    )
    .await
    {
        Ok(c) => c,
        Err(e) => {
            if !repeats_open_expiry(&e) {
                warn!(error = %format!("{e:#}"), "membership reconcile: fetch failed — keeping known set");
            }
            return ReconcileWitness { cycle };
        }
    };

    let known = sync_state.lock().await.known_collections().to_vec();

    // Wholesale-loss guard: an empty `current` when memberships were known, or one
    // that leaves out most of a larger known set, is more likely a transient
    // bad-but-200 RPC than a real change. Its losses are held (no drop) until later
    // reads corroborate them; its gains are additive and apply now.
    let hold_losses = wholesale_loss_held(config, jwt, sync_state, &known, &current).await;
    if hold_losses && current.iter().all(|c| known.contains(c)) {
        // Nothing gained, and the losses wait for corroboration.
        return ReconcileWitness { cycle };
    }

    // Key the delta on ACCESSIBILITY (RLS truth), not raw membership. A
    // sub-collection re-parented under a now-restricted ancestor the user isn't a
    // member of loses access to its whole subtree, yet stays in `my_collection_ids`
    // — so the membership-only diff never drops it and the cursor catch-up
    // (upsert-only) never re-pulls the now-hidden rows. Probe which of the candidate
    // collections (known ∪ current) are still RLS-visible and treat inaccessible-
    // but-still-member collections as lost. The probe is fail-safe: on a suspicious
    // wholesale invisibility (a transient RLS/JWT hiccup hiding everything) the diff falls back to the membership-only diff so
    // it can never mass-drop on a blip, and a probe transport/HTTP failure keeps every
    // loss pending until the next clean probe (gains still apply).
    let candidate: Vec<String> = known
        .iter()
        .chain(current.iter())
        .cloned()
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    // The rows of OTHER people's private collections this device still holds ride on
    // the same probe, so the prune below keys on what the cloud returns for them.
    let own_person = sync_state
        .lock()
        .await
        .bound_person_id()
        .map(str::to_string);
    let foreign_private = match &own_person {
        Some(own) => foreign_private_collections(ns, own).await,
        None => Vec::new(),
    };
    let probe_ids: Vec<String> = candidate
        .iter()
        .chain(foreign_private.iter())
        .cloned()
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    // Known collections that are roots on this device: only for these is the probe
    // blind to a removed membership (see `diff_membership_with_access`).
    let top_level = if edges_complete {
        top_level_collections(ns, &known).await
    } else {
        Vec::new()
    };
    let mut probe_ok = false;
    // The probe was a clean answer that does not look like a wholesale loss: only then
    // may the collections the person never joined be judged too (below).
    let mut access_clean = false;
    let mut delta = match fetch_accessible_collections(
        &http,
        &config.base_url,
        &config.anon_key,
        &config.schema,
        jwt,
        &probe_ids,
    )
    .await
    {
        Ok(accessible) => {
            probe_ok = true;
            let members_accessible: Vec<String> = accessible
                .iter()
                .filter(|a| candidate.contains(a))
                .cloned()
                .collect();
            if !is_suspicious_wholesale_loss(&candidate, &members_accessible) {
                access_clean = true;
                if !hold_losses && !candidate.is_empty() && !members_accessible.is_empty() {
                    prune_foreign_private_collections(
                        ns,
                        sync_state,
                        &foreign_private,
                        &accessible,
                    )
                    .await;
                }
                let top_level = if hold_losses {
                    top_level
                } else {
                    restricted_roots_only(
                        &http,
                        config,
                        jwt,
                        ns,
                        own_person.as_deref(),
                        &current,
                        &accessible,
                        top_level,
                    )
                    .await
                };
                diff_membership_with_access(&known, &current, &accessible, &top_level)
            } else {
                warn!(
                    candidate = candidate.len(),
                    accessible = members_accessible.len(),
                    "membership reconcile: accessibility probe looks like a wholesale loss — suspect, using membership-only diff"
                );
                diff_membership(&known, &current)
            }
        }
        Err(e) => {
            // No evidence of access either way: a collection missing from `current`
            // may be a sub-collection whose own edge is gone yet still reachable
            // through its parent, which only the probe can tell. Keep every loss
            // until the next clean probe; gains are additive and still apply.
            if sync_state.lock().await.note_collection_probe(true) {
                if !repeats_open_expiry(&e) {
                    warn!(error = %format!("{e:#}"), "membership reconcile: accessibility probe failed — keeping every loss until the next clean probe");
                }
            } else {
                debug!(error = %e, "membership reconcile: accessibility probe still failing — keeping every loss");
            }
            let mut d = diff_membership(&known, &current);
            d.lost.clear();
            d
        }
    };
    if probe_ok {
        sync_state.lock().await.note_collection_probe(false);
    }
    if hold_losses {
        delta.lost.clear();
    }
    // A collection the person never joined (it was open when this device pulled it, so
    // it is in neither `known` nor `current`) that was restricted since without them:
    // the content under it is no longer readable to the person, and the cloud sends no
    // delete for a row it merely hides. It goes the way of a lost collection, with the
    // sub-collections filed into it. One removed this way that is open again is pulled
    // again by its own walk (opening it changes no content row, so nothing else would
    // bring the content back, and the cloud's reachability answer covers only
    // collections the person is a member of).
    let mut reopened: Vec<String> = Vec::new();
    if access_clean && !hold_losses && edges_complete {
        let recorded = sync_state
            .lock()
            .await
            .restricted_away_collections()
            .to_vec();
        let step =
            restricted_unjoined_collections(&http, config, jwt, ns, &known, &current, &recorded)
                .await;
        if !step.dropped.is_empty() {
            // On record before anything is removed, so a crash part-way cannot lose the
            // way back.
            let mut st = sync_state.lock().await;
            let mut record = recorded.clone();
            record.extend(step.dropped.iter().cloned());
            st.set_restricted_away_collections(record);
            if let Err(e) = st.save() {
                warn!(error = %e, "membership reconcile: could not record the restricted collections — keeping them this time");
            } else {
                drop(st);
                for id in step.dropped {
                    if !delta.lost.contains(&id) {
                        delta.lost.push(id);
                    }
                }
            }
        }
        reopened = step.reopened;
    }
    // A collection whose last pull stopped at the walk's depth waits before it is walked again.
    {
        let now = std::time::Instant::now();
        let mut st = sync_state.lock().await;
        reopened.retain(|id| st.reopen_due(id, now));
    }
    if !reopened.is_empty() {
        let joined: Vec<String> = known.iter().chain(current.iter()).cloned().collect();
        match pull_reopened_collections(&http, config, jwt, ns, sync_state, &reopened, &joined)
            .await
        {
            ReopenPull::Complete => {
                let mut st = sync_state.lock().await;
                let record: Vec<String> = st
                    .restricted_away_collections()
                    .iter()
                    .filter(|c| !reopened.contains(c))
                    .cloned()
                    .collect();
                st.set_restricted_away_collections(record);
                if let Err(e) = st.save() {
                    warn!(error = %e, "membership reconcile: could not save the record of restricted collections — they are pulled again next reconnect");
                }
                info!(reopened = ?reopened, "membership reconcile: pulled again the collections opened since they were restricted");
            }
            ReopenPull::TooDeep => {
                sync_state.lock().await.defer_reopen(
                    &reopened,
                    std::time::Instant::now() + REOPEN_DEEP_RETRY_AFTER,
                );
                warn!(reopened = reopened.len(), "membership reconcile: the collections opened again are nested deeper than the walk goes — what was found is applied, kept on record, walked again later");
            }
            ReopenPull::Failed => {
                warn!(reopened = reopened.len(), "membership reconcile: the collections opened again could not all be pulled — kept on record, retried next reconnect");
            }
        }
    }
    if delta.is_empty() {
        // Steady state (`known` already equals the accessible set), or only held losses.
        return ReconcileWitness { cycle };
    }
    info!(gained = ?delta.gained, lost = ?delta.lost, "membership reconcile: applying delta");

    // Build the next known set incrementally so only *successfully* reconciled
    // collections are folded in / out; a failure leaves the set unchanged for that
    // collection and is retried next reconnect.
    let mut new_known: std::collections::BTreeSet<String> = known.iter().cloned().collect();

    // Gained: catch up the newly-visible content for all gained collections. SCOPED
    // — the `nodes` table has no collection column and access is
    // reachability-based, so the daemon can't scope by a flat membership list; the
    // cloud `collection_reachable_node_ids` RPC walks the gained collections'
    // has_child/member_of subtree and returns a SUPERSET of the newly-visible ids, and
    // `replay_nodes_by_ids` pulls just those instead of the entire RLS-visible set.
    // RLS still filters the read (over-inclusion is harmless) and the stale-version
    // gate makes re-applying already-current rows a no-op. Fail-safe: on ANY RPC/pull
    // error OR an empty id set (e.g. the RPC isn't deployed on this tenant, or a
    // membership race) fall back to the full from-0 re-pull, so a scoped miss can
    // never silently skip just-gained content. Steady-state this fires once per real
    // gain (the set is folded into `known` on success). The gained collections are
    // marked known only if every row applied.
    if !delta.gained.is_empty() {
        let node_pull = match fetch_reachable_node_ids(
            &http,
            &config.base_url,
            &config.anon_key,
            &config.schema,
            jwt,
            &delta.gained,
        )
        .await
        {
            Ok(ids) if !ids.is_empty() => match replay_nodes_by_ids(
                &http,
                &config.base_url,
                &config.anon_key,
                &config.schema,
                jwt,
                &ids,
            )
            .await
            {
                Ok(applies) => {
                    debug!(
                        reachable_ids = ids.len(),
                        pulled = applies.len(),
                        "membership reconcile: scoped gained node pull"
                    );
                    Ok(applies)
                }
                Err(e) => {
                    if !repeats_open_expiry(&e) {
                        warn!(error = %format!("{e:#}"), "membership reconcile: scoped gained node pull failed — full from-0 re-pull");
                    }
                    replay_nodes_since(
                        &http,
                        &config.base_url,
                        &config.anon_key,
                        &config.schema,
                        jwt,
                        Some(0),
                        OverlapState::default(),
                    )
                    .await
                    .map(|(a, _, _)| a)
                }
            },
            Ok(_) => {
                debug!(
                    "membership reconcile: reachability RPC returned no ids — full from-0 re-pull"
                );
                replay_nodes_since(
                    &http,
                    &config.base_url,
                    &config.anon_key,
                    &config.schema,
                    jwt,
                    Some(0),
                    OverlapState::default(),
                )
                .await
                .map(|(a, _, _)| a)
            }
            Err(e) => {
                warn!(error = %format!("{e:#}"), "membership reconcile: reachability RPC unavailable — full from-0 re-pull");
                replay_nodes_since(
                    &http,
                    &config.base_url,
                    &config.anon_key,
                    &config.schema,
                    jwt,
                    Some(0),
                    OverlapState::default(),
                )
                .await
                .map(|(a, _, _)| a)
            }
        };
        match node_pull {
            Ok(applies) => {
                let n = applies.len();
                let mut all_applied = true;
                let mut skipped_deletes = 0usize;
                let pending_edges = Arc::new(Mutex::new(PendingEdges::default()));
                // Persistent — see the analogous seeding in `run_reconnect_replay`.
                let order_cache: OrderCache = Arc::new(Mutex::new(
                    EdgeCache::persistent(sync_state)
                        .await
                        .with_chat_gate(chat_gate_for(ns, sync_state).await),
                ));
                // Coalesce the gained-collection catch-up into one render burst.
                let mut gained_batch = ChunkedBatch::new(ns, APPLY_PAGE_SIZE);
                for change in &applies {
                    // The from-0 gained replay must NOT apply deletes. The
                    // tombstone branch of `apply_change` deletes the local node with
                    // no version / membership gate (a delete always wins), so a
                    // tombstone row surfaced by this RLS-wide re-pull can wipe a live
                    // local node that is independently reachable via ANOTHER
                    // collection. Deletes belong on the cursor/live path, which
                    // carries the proper gating and per-collection scoping; the
                    // gained replay is purely additive (we just gained access — pull
                    // what's present), so drop tombstone upserts and hard deletes.
                    if is_node_delete(change) {
                        skipped_deletes += 1;
                        continue;
                    }
                    // Node content written outside the reconnect pages still races a
                    // forced replace-with-cloud: one row at a time under the apply gate
                    // (`SyncStateManager::apply_gate`), so a replace is never starved
                    // for the length of the whole gained batch.
                    {
                        let apply_gate = sync_state.lock().await.apply_gate();
                        let _apply_step = apply_gate.lock().await;
                        if !apply_gained_row(ns, sync_state, &pending_edges, &order_cache, change)
                            .await
                        {
                            all_applied = false;
                        }
                    }
                    gained_batch.row_done().await;
                }
                gained_batch.finish(); // flush the coalesced burst

                // The NODE pull above restores node CONTENT but never the has_child /
                // member_of EDGES. On an already-running daemon whose rel_cursor has
                // advanced past the gained collection's pre-existing edges, neither this
                // branch nor the reconnect sweep (which only pulls sync_seq > rel_cursor)
                // would re-pull them, leaving the gained nodes orphaned under their
                // parent until a live edit re-broadcasts an edge. Re-pull edges from 0:
                // additive and idempotent (create_parent_edge), and the upsert-only
                // sync_seq select can't carry a delete, so — unlike nodes — no tombstone
                // gate is needed. Nodes were applied first, so endpoints exist and edges
                // apply rather than buffer (reusing pending_edges / order_cache).
                //
                // Edges stay UNSCOPED (from 0) even though nodes are now scoped
                //: edge rows carry no content (id + endpoints + type), so they
                // are cheap to re-pull, and a from-0 sweep is the simplest way to
                // guarantee every gained-subtree edge lands (an id-scoped edge filter
                // would have to union in_node/out_node membership and risk missing a
                // connecting edge). apply buffers any edge whose endpoints aren't local,
                // and the endpoints of edges outside the gained subtree were pulled by
                // prior sync — so a scoped node set plus a full edge sweep is consistent.
                let mut rel_n = 0usize;
                match replay_relationships_since(
                    &http,
                    &config.base_url,
                    &config.anon_key,
                    &config.schema,
                    jwt,
                    Some(0),
                    OverlapState::default(),
                )
                .await
                {
                    Ok((rel_applies, _, _)) => {
                        rel_n = rel_applies.len();
                        let mut rel_batch = ChunkedBatch::new(ns, APPLY_PAGE_SIZE);
                        for change in rel_applies {
                            if apply_change(ns, &pending_edges, &order_cache, change)
                                .await
                                .is_err()
                            {
                                all_applied = false;
                            }
                            rel_batch.row_done().await;
                        }
                        rel_batch.finish();
                    }
                    Err(e) => {
                        all_applied = false;
                        if !repeats_open_expiry(&e) {
                            warn!(error = %format!("{e:#}"), "membership reconcile: gained-collection edge replay failed — retrying next reconnect");
                        }
                    }
                }

                // Re-derive content mentions for the gained batch now that its nodes
                // (and edges) are present, so cross-references / backlinks among the
                // newly-accessible documents appear rather than staying empty until a
                // later edit. Content-derived analogue of the edge sweep above; one
                // render burst, idempotent.
                reconcile_mentions_chunked(ns, &applies, APPLY_PAGE_SIZE).await;

                if all_applied {
                    for g in &delta.gained {
                        new_known.insert(g.clone());
                    }
                    // A collection removed as restricted that the person was added to
                    // since is caught up here, as a member: off the record.
                    let mut st = sync_state.lock().await;
                    let record: Vec<String> = st
                        .restricted_away_collections()
                        .iter()
                        .filter(|c| !delta.gained.contains(c))
                        .cloned()
                        .collect();
                    st.set_restricted_away_collections(record);
                    drop(st);
                    info!(
                        replayed = n,
                        edges = rel_n,
                        skipped_deletes,
                        gained = delta.gained.len(),
                        "membership reconcile: caught up gained collections"
                    );
                } else {
                    warn!("membership reconcile: some gained-collection rows failed to apply — retrying next reconnect");
                }
            }
            Err(e) => {
                if !repeats_open_expiry(&e) {
                    warn!(error = %format!("{e:#}"), "membership reconcile: gained-collection replay failed — retrying next reconnect");
                }
            }
        }
    }

    // Lost: drop each lost collection's local subtree; only forget it once the drop
    // fully succeeded (a partial drop is retried next reconnect).
    let lost_set: std::collections::HashSet<String> = delta.lost.iter().cloned().collect();
    let lost_cache: Option<OrderCache> = if delta.lost.is_empty() {
        None
    } else {
        Some(Arc::new(Mutex::new(
            EdgeCache::persistent(sync_state)
                .await
                .with_chat_gate(chat_gate_for(ns, sync_state).await),
        )))
    };
    for collection in &delta.lost {
        let members_dropped = match &lost_cache {
            Some(cache) => drop_lost_member_roots(ns, cache, collection, &lost_set).await,
            None => true,
        };
        if members_dropped && drop_collection_subtree(ns, sync_state, collection).await {
            new_known.remove(collection);
        } else {
            warn!(collection = %collection, "membership reconcile: lost-collection drop incomplete — retrying next reconnect");
        }
    }

    {
        let mut st = sync_state.lock().await;
        st.set_known_collections(new_known.into_iter().collect());
        if let Err(e) = st.save() {
            warn!(error = %e, "membership reconcile: known-collections save failed");
        }
    }

    ReconcileWitness { cycle }
}

/// Narrow `top_level` to the roots the cloud-reported restriction lets the missing-edge
/// rule drop (#1025). A root the person has no membership edge on is dropped for that
/// alone only when the cloud answers that it is restricted: an OPEN collection has no
/// person edges at all (opening it deletes them, and removing a member of an open one
/// drops that edge) yet the person still has access.
///
/// Only the roots the rule can drop are asked about: accessible (an inaccessible one is
/// lost on the probe alone), not in `current`, and not the default collection. The
/// person's OWN private collection is never dropped by this rule: it reads restricted
/// before the owner's own edge exists. Anything not answered `true` (open, no row, an
/// error, a tenant without the function) is removed from the list, i.e. kept; it stays
/// in `known`, so the next reconnect asks again.
#[allow(clippy::too_many_arguments)]
async fn restricted_roots_only(
    http: &reqwest::Client,
    config: &SyncConfig,
    jwt: &str,
    ns: &Arc<NodeService>,
    own_person: Option<&str>,
    current: &[String],
    accessible: &[String],
    top_level: Vec<String>,
) -> Vec<String> {
    let mut asked = Vec::new();
    let mut keep = Vec::new();
    for id in top_level {
        let droppable_by_rule = !current.contains(&id)
            && id != nodespace_sync::push::LEGACY_DEFAULT_COLLECTION_ID
            && accessible.contains(&id);
        if !droppable_by_rule {
            keep.push(id);
            continue;
        }
        let owned = match (own_person, ns.get_node(&id).await) {
            (Some(own), Ok(Some(node))) => {
                nodespace_sync::node_kinds::owner_person_id_of(&node.properties) == Some(own)
            }
            _ => false,
        };
        if !owned {
            asked.push(id);
        }
    }
    let restricted = nodespace_sync::pull::membership::fetch_restricted_collections(
        http,
        &config.base_url,
        &config.anon_key,
        &config.schema,
        jwt,
        &asked,
    )
    .await;
    keep.extend(asked.into_iter().filter(|id| restricted.contains(id)));
    keep
}

/// What [`restricted_unjoined_collections`] found.
#[derive(Debug, Default)]
struct UnjoinedStep {
    /// Collections to drop: restricted without the person, with the sub-collections
    /// filed into them.
    dropped: Vec<String>,
    /// Collections removed earlier as restricted that the cloud now answers open.
    reopened: Vec<String>,
}

/// The collections held on this device that the person never joined and the cloud now
/// says are restricted: the person is not in their roster, so nothing under them is
/// readable to the person any more (the access walk stops at the nearest restricted
/// collection and asks for a membership of it). And, from `recorded` (the collections
/// removed that way before), the ones the cloud now answers open.
///
/// A collection is asked about only when it is neither in `known` nor in `current` (a
/// collection the person is or was a member of is the membership diff's business), is
/// not the default collection and is not a private collection (the person's own reads
/// restricted before its edge exists; another person's is the prune's business). Only an
/// id the cloud answers `is_restricted: true` for is dropped: open, no row (unreadable,
/// or a collection the workspace does not hold yet, such as one made here and not sent)
/// and any failure keep the collection. Only an explicit `false` reopens one.
///
/// A sub-collection filed into a dropped collection (`member_of`, at any depth) goes with
/// it when it is not joined either: its row is hidden by its parent's restriction, so the
/// cloud has no answer about it. One the person is a member of stays (its own roster lets
/// the person read it), and so does what is under it.
async fn restricted_unjoined_collections(
    http: &reqwest::Client,
    config: &SyncConfig,
    jwt: &str,
    ns: &Arc<NodeService>,
    known: &[String],
    current: &[String],
    recorded: &[String],
) -> UnjoinedStep {
    let unjoined = |n: &nodespace_core::Node| {
        nodespace_sync::node_kinds::is_collection(&n.node_type)
            && n.id != nodespace_sync::push::LEGACY_DEFAULT_COLLECTION_ID
            && !known.contains(&n.id)
            && !current.contains(&n.id)
            && nodespace_sync::node_kinds::owner_person_id_of(&n.properties).is_none()
    };
    let rows = match ns
        .query_nodes_by_type(nodespace_sync::node_kinds::COLLECTION, true)
        .await
    {
        Ok(rows) => rows,
        Err(e) => {
            warn!(error = %e, "membership reconcile: could not list this device's collections — keeping them");
            return UnjoinedStep::default();
        }
    };
    let local: std::collections::BTreeSet<String> = rows
        .iter()
        .filter(|n| unjoined(n))
        .map(|n| n.id.clone())
        .collect();
    let asked: Vec<String> = local
        .iter()
        .cloned()
        .chain(recorded.iter().filter(|c| !current.contains(c)).cloned())
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    if asked.is_empty() {
        return UnjoinedStep::default();
    }
    let answers = nodespace_sync::pull::membership::fetch_collection_restrictions(
        http,
        &config.base_url,
        &config.anon_key,
        &config.schema,
        jwt,
        &asked,
    )
    .await;
    let mut step = UnjoinedStep {
        reopened: recorded
            .iter()
            .filter(|c| answers.get(*c) == Some(&false))
            .cloned()
            .collect(),
        ..UnjoinedStep::default()
    };
    let mut stack: Vec<String> = local
        .into_iter()
        .filter(|id| answers.get(id) == Some(&true))
        .collect();
    let mut seen = std::collections::HashSet::new();
    while let Some(id) = stack.pop() {
        if !seen.insert(id.clone()) {
            continue;
        }
        match ns.store().get_collection_members(&id, true).await {
            Ok(members) => {
                for m in members.into_iter().filter(|m| unjoined(m)) {
                    // Also filed into a collection the person belongs to: that one may
                    // grant it (the access walk lets a member of any equally near
                    // restricted collection read), so it stays.
                    match ns.store().get_node_memberships(&m.id).await {
                        Ok(parents)
                            if !parents
                                .iter()
                                .any(|p| known.contains(p) || current.contains(p)) =>
                        {
                            stack.push(m.id)
                        }
                        Ok(_) => {}
                        Err(e) => {
                            warn!(collection = %m.id, error = %e, "membership reconcile: could not read where a sub-collection is filed — keeping it");
                        }
                    }
                }
            }
            Err(e) => {
                warn!(collection = %id, error = %e, "membership reconcile: could not list the sub-collections of a restricted collection — they are judged at the next reconnect");
            }
        }
        step.dropped.push(id);
    }
    step.dropped.sort();
    step
}

/// Deepest `has_child` / `member_of` level [`pull_reopened_collections`] walks, as the
/// cloud's own access walk.
const REOPEN_WALK_DEPTH: usize = 64;

/// How long a collection opened again whose subtree is deeper than the walk goes waits
/// before it is walked again.
const REOPEN_DEEP_RETRY_AFTER: std::time::Duration = std::time::Duration::from_secs(6 * 60 * 60);

/// What [`pull_reopened_collections`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReopenPull {
    /// Every read succeeded and every row applied: the collections leave the record.
    Complete,
    /// The subtree goes deeper than [`REOPEN_WALK_DEPTH`]: what was found is applied,
    /// the collections stay on record and are not walked again for
    /// [`REOPEN_DEEP_RETRY_AFTER`].
    TooDeep,
    /// A read or a row failed: the collections stay on record for the next reconnect.
    Failed,
}

/// Pull again the content of collections removed as restricted that are open again
/// (`ids`). The cloud's reachability answer covers only collections the person is a
/// member of, and a from-0 re-read of everything would cost the whole workspace, so the
/// subtree is walked here, one access-checked read of `has_child` / `member_of` edges
/// per level (an edge under a still-restricted sub-collection is not returned, so the
/// walk stops there). The nodes found are read by id and applied like a gained
/// collection's (deletes skipped), then every edge touching them is read and applied.
///
/// A sub-collection found that the cloud answers restricted, and that the person is not
/// a member of, is skipped with its edges: its row is readable but nothing under it is,
/// and the next reconnect would only drop it again. It is put on the record (saved before
/// anything is applied), so that when it opens in turn its content is pulled.
async fn pull_reopened_collections(
    http: &reqwest::Client,
    config: &SyncConfig,
    jwt: &str,
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    ids: &[String],
    joined: &[String],
) -> ReopenPull {
    use nodespace_sync::pull::replay::{relationships_by_end, EdgeEnd};
    let requested = ids;
    let read = |end: EdgeEnd, ids: Vec<String>, types: Option<&'static [&'static str]>| async move {
        relationships_by_end(
            http,
            &config.base_url,
            &config.anon_key,
            &config.schema,
            jwt,
            end,
            &ids,
            types,
        )
        .await
    };
    let mut found: std::collections::BTreeSet<String> = ids.iter().cloned().collect();
    let mut frontier: Vec<String> = ids.to_vec();
    for _ in 0..REOPEN_WALK_DEPTH {
        if frontier.is_empty() {
            break;
        }
        let rels = match read(EdgeEnd::In, frontier, Some(&["has_child", "member_of"])).await {
            Ok(rels) => rels,
            Err(e) => {
                if !repeats_open_expiry(&e) {
                    warn!(error = %format!("{e:#}"), "membership reconcile: walking a collection opened again failed");
                }
                return ReopenPull::Failed;
            }
        };
        frontier = rels
            .into_iter()
            .map(|r| r.out_node)
            .filter(|id| found.insert(id.clone()))
            .collect();
    }
    let too_deep = !frontier.is_empty();
    if too_deep {
        warn!("membership reconcile: a collection opened again is nested deeper than the walk goes — applying what was found");
    }
    let ids: Vec<String> = found.into_iter().collect();
    let mut nodes = match replay_nodes_by_ids(
        http,
        &config.base_url,
        &config.anon_key,
        &config.schema,
        jwt,
        &ids,
    )
    .await
    {
        Ok(nodes) => nodes,
        Err(e) => {
            if !repeats_open_expiry(&e) {
                warn!(error = %format!("{e:#}"), "membership reconcile: reading a collection opened again failed");
            }
            return ReopenPull::Failed;
        }
    };
    // Sub-collections still restricted without the person: their rows stay away.
    let sub_collections: Vec<String> = nodes
        .iter()
        .filter_map(|change| match change {
            RemoteApply::NodeUpsert { node }
                if nodespace_sync::node_kinds::is_collection(&node.node_type)
                    && !requested.contains(&node.id)
                    && !joined.contains(&node.id) =>
            {
                Some(node.id.clone())
            }
            _ => None,
        })
        .collect();
    let hidden: HashSet<String> = if sub_collections.is_empty() {
        HashSet::new()
    } else {
        nodespace_sync::pull::membership::fetch_collection_restrictions(
            http,
            &config.base_url,
            &config.anon_key,
            &config.schema,
            jwt,
            &sub_collections,
        )
        .await
        .into_iter()
        .filter(|(_, restricted)| *restricted)
        .map(|(id, _)| id)
        .collect()
    };
    if !hidden.is_empty() {
        // On record before the collection opened again leaves it: when one of these opens
        // later, only its own row changes, and the record is what brings its content.
        let mut st = sync_state.lock().await;
        let mut record = st.restricted_away_collections().to_vec();
        record.extend(hidden.iter().cloned());
        st.set_restricted_away_collections(record);
        if let Err(e) = st.save() {
            warn!(error = %e, "membership reconcile: could not record the sub-collections still restricted — the collections opened again stay on record");
            return ReopenPull::Failed;
        }
    }
    nodes.retain(|change| match change {
        RemoteApply::NodeUpsert { node } => !hidden.contains(&node.id),
        _ => true,
    });
    let mut edges = Vec::new();
    for end in [EdgeEnd::In, EdgeEnd::Out] {
        match read(end, ids.clone(), None).await {
            Ok(rels) => edges.extend(rels),
            Err(e) => {
                if !repeats_open_expiry(&e) {
                    warn!(error = %format!("{e:#}"), "membership reconcile: reading the edges of a collection opened again failed");
                }
                return ReopenPull::Failed;
            }
        }
    }
    let mut seen_edges = HashSet::new();
    edges.retain(|r| {
        seen_edges.insert(r.id.clone())
            && !hidden.contains(&r.in_node)
            && !hidden.contains(&r.out_node)
    });

    let mut all_applied = true;
    let pending_edges = Arc::new(Mutex::new(PendingEdges::default()));
    let order_cache: OrderCache = Arc::new(Mutex::new(
        EdgeCache::persistent(sync_state)
            .await
            .with_chat_gate(chat_gate_for(ns, sync_state).await),
    ));
    let mut batch = ChunkedBatch::new(ns, APPLY_PAGE_SIZE);
    for change in &nodes {
        if is_node_delete(change) {
            continue;
        }
        let apply_gate = sync_state.lock().await.apply_gate();
        let _apply_step = apply_gate.lock().await;
        if !apply_gained_row(ns, sync_state, &pending_edges, &order_cache, change).await {
            all_applied = false;
        }
        drop(_apply_step);
        batch.row_done().await;
    }
    batch.finish();
    let mut rel_batch = ChunkedBatch::new(ns, APPLY_PAGE_SIZE);
    for rel in edges {
        let change = RemoteApply::RelUpsert { rel: Box::new(rel) };
        if apply_change(ns, &pending_edges, &order_cache, change)
            .await
            .is_err()
        {
            all_applied = false;
        }
        rel_batch.row_done().await;
    }
    rel_batch.finish();
    reconcile_mentions_chunked(ns, &nodes, APPLY_PAGE_SIZE).await;
    match (all_applied, too_deep) {
        (false, _) => ReopenPull::Failed,
        (true, true) => ReopenPull::TooDeep,
        (true, false) => ReopenPull::Complete,
    }
}

/// The collections of `known` that are roots on this device: filed under no other
/// collection and no parent. Only a root's own row is readable by the whole workspace
/// whatever its restriction, which is why the probe cannot show a removed membership
/// for one. A collection with no local row counts as a root (there is nothing to
/// drop, and the known set is cleaned); a read that fails counts as not a root, so
/// the probe alone decides it.
async fn top_level_collections(ns: &Arc<NodeService>, known: &[String]) -> Vec<String> {
    let mut roots = Vec::new();
    for id in known {
        match ns.get_node(id).await {
            Ok(None) => {
                roots.push(id.clone());
                continue;
            }
            Ok(Some(_)) => {}
            Err(_) => continue,
        }
        let Ok(parent) = ns.get_parent(id).await else {
            continue;
        };
        let Ok(filed) = ns.store().get_node_memberships(id).await else {
            continue;
        };
        if parent.is_none() && filed.is_empty() {
            roots.push(id.clone());
        }
    }
    roots
}

/// The ids of the private collections of OTHER people held on this device: a
/// collection row naming an owner that is not `own_person`.
async fn foreign_private_collections(ns: &Arc<NodeService>, own_person: &str) -> Vec<String> {
    let mut out = Vec::new();
    let Ok(rows) = ns
        .query_nodes_by_type(nodespace_sync::node_kinds::COLLECTION, true)
        .await
    else {
        return out;
    };
    for node in rows {
        let owner = nodespace_sync::node_kinds::owner_person_id_of(&node.properties);
        if owner.is_some_and(|o| o != own_person) && !out.contains(&node.id) {
            out.push(node.id);
        }
    }
    out
}

/// Drop the local row of every other person's private collection that the
/// accessibility probe did not return. The cloud hides such a row from everyone but
/// its owner, the workspace owner and the admins, yet a device that pulled it before
/// that rule keeps its copy, because the cloud sends no delete for a row it merely
/// hides. The prune is local only (the delete is applied under the sync origin, never
/// pushed) and is not a membership change.
///
/// Only a row that is bare is dropped: one with a child, or with a document filed
/// into it, is kept, so nothing the person wrote is ever lost to this. A row the probe
/// returned (an admin or the workspace owner still receives it) is kept, and so is any
/// row when the probe was not a clean answer (the caller does not call this then).
async fn prune_foreign_private_collections(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    foreign: &[String],
    accessible: &[String],
) {
    for id in foreign {
        if accessible.contains(id) {
            continue;
        }
        let children = ns.get_children(id).await.map(|c| c.len());
        let members = ns.store().get_collection_members(id, true).await.map(|m| {
            m.iter()
                .filter(|n| !nodespace_sync::node_kinds::is_person(&n.node_type))
                .count()
        });
        if !matches!(children, Ok(0)) || !matches!(members, Ok(0)) {
            warn!(collection = %id, "membership reconcile: another person's private collection holds local content — keeping it");
            continue;
        }
        if drop_collection_subtree(ns, sync_state, id).await {
            info!(collection = %id, "membership reconcile: pruned another person's private collection row the workspace no longer sends");
        }
    }
}

/// Whether the losses of this membership read must be held back: `true` while the read
/// looks like a wholesale loss ([`is_suspicious_wholesale_loss`]) that later reads have
/// not corroborated yet. The same collections must be missing from several reads in a
/// row spread over at least [`SUSPECT_LOSS_SPAN_MINUTES`] minutes
/// ([`SuspectLoss::is_corroborated`]); a read that does not look like a wholesale loss
/// ends the count.
///
/// A suspect read counts only while the workspace status reads active. A suspended or
/// removed identity also reads an empty set, and that case belongs to the status path,
/// never to a collection drop.
async fn wholesale_loss_held(
    config: &SyncConfig,
    jwt: &str,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    known: &[String],
    current: &[String],
) -> bool {
    // A gain grows the known set, which can make the same omission fall under the
    // wholesale threshold; a read that still omits every recorded collection keeps
    // counting, so a gain cannot shorten the corroboration.
    let still_omits_recorded = sync_state
        .lock()
        .await
        .suspect_collection_loss()
        .is_some_and(|rec| {
            !rec.dropped.is_empty()
                && rec
                    .dropped
                    .iter()
                    .all(|d| known.contains(d) && !current.contains(d))
        });
    if !is_suspicious_wholesale_loss(known, current) && !still_omits_recorded {
        let mut st = sync_state.lock().await;
        if st.suspect_collection_loss().is_some() {
            st.set_suspect_collection_loss(None);
            if let Err(e) = st.save() {
                warn!(error = %e, "membership reconcile: suspect-loss save failed");
            }
        }
        return false;
    }
    let dropped = dropped_collections(known, current);
    let shape = if current.is_empty() {
        "returned no collections"
    } else {
        "left out more than half of the known collections"
    };
    if check_workspace_status(config, jwt).await != WorkspaceStatus::Active {
        warn!(
            known = known.len(),
            dropped = dropped.len(),
            "membership reconcile: my_collection_ids {shape} and the workspace is not proven active — holding the losses"
        );
        return true;
    }
    let now = chrono::Utc::now();
    let mut st = sync_state.lock().await;
    let seen = SuspectLoss::observe(st.suspect_collection_loss(), dropped, now);
    let corroborated = seen.is_corroborated(now);
    let (sightings, dropped) = (seen.sightings, seen.dropped.len());
    st.set_suspect_collection_loss(Some(seen));
    if let Err(e) = st.save() {
        warn!(error = %e, "membership reconcile: suspect-loss save failed");
    }
    if corroborated {
        warn!(
            known = known.len(),
            dropped,
            sightings,
            "membership reconcile: my_collection_ids {shape} on every read for {SUSPECT_LOSS_SPAN_MINUTES}+ minutes — applying the losses"
        );
        false
    } else {
        warn!(
            known = known.len(),
            dropped,
            sightings,
            "membership reconcile: my_collection_ids {shape} — suspect, holding the losses until later reads confirm them"
        );
        true
    }
}

/// The AI-chat gate of the database `ns` serves, over its Sync state's setting. Each
/// replay builds its own: the setting is shared through the state, the ids a replay
/// has seen to be chats are not.
async fn chat_gate_for(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
) -> ChatGate {
    ChatGate::new(sync_state.lock().await.chat_sync_setting(), ns.clone())
}

/// Most member roots one lost-collection pass drops. A collection filed with more
/// than this keeps the rest (and its own node, which holds the `member_of` edges the
/// next pass finds them by) for the next reconnect, so one pass stays bounded in time
/// and in the journal it writes.
const MAX_MEMBER_ROOTS_PER_DROP: usize = 500;

/// A node the drop of a lost collection never takes: a collection (its own access is
/// judged on its own), a person (the roster and the bound person are identity, not
/// the collection's documents), an AI chat (local only), a schema, the settings node
/// and a built-in root (seeded on every install; its filing is local only). This is
/// a deliberately safe superset of what the removal wipe keeps.
fn keeps_through_a_collection_loss(node: &nodespace_core::Node) -> bool {
    nodespace_sync::node_kinds::is_collection(&node.node_type)
        || nodespace_sync::node_kinds::is_person(&node.node_type)
        || nodespace_sync::chat_policy::is_chat_family_type(&node.node_type)
        || node.node_type == "schema"
        || nodespace_sync::device_local::is_settings_node(&node.id)
        || nodespace_sync::built_in_policy::is_built_in_root(node)
}

/// Drop the roots filed into the lost collection through `member_of` (and their
/// `has_child` subtrees), which the `has_child` walk of [`drop_collection_subtree`]
/// never reaches. Run BEFORE that drop: deleting the collection removes the edges
/// that name its members.
///
/// A member is kept when it is also filed into a collection that is not lost (the
/// person still reaches it that way), when it is itself a collection (its own access
/// is judged on its own) or an AI chat (local only). Each dropped root goes through
/// the journaled drop: unsynced text is saved to the conflict journal first and a node
/// edited after that is held, not deleted. At most [`MAX_MEMBER_ROOTS_PER_DROP`] roots
/// go per pass. `false` when anything was held, failed or left for the next pass: the
/// collection must then stay known so the rest is retried.
async fn drop_lost_member_roots(
    ns: &Arc<NodeService>,
    order_cache: &OrderCache,
    collection_id: &str,
    lost: &std::collections::HashSet<String>,
) -> bool {
    let members = match ns.store().get_collection_members(collection_id, true).await {
        Ok(m) => m,
        Err(e) => {
            warn!(collection = %collection_id, error = %e, "membership reconcile: could not list the members of the lost collection");
            return false;
        }
    };
    let mut dropped = 0usize;
    let mut complete = true;
    for member in members {
        if keeps_through_a_collection_loss(&member) {
            continue;
        }
        let memberships = match ns.store().get_node_memberships(&member.id).await {
            Ok(m) => m,
            Err(e) => {
                warn!(node_id = %member.id, error = %e, "membership reconcile: could not read a member's collections — keeping it");
                complete = false;
                continue;
            }
        };
        if memberships.iter().any(|c| !lost.contains(c)) {
            continue;
        }
        if dropped >= MAX_MEMBER_ROOTS_PER_DROP {
            complete = false;
            break;
        }
        if super::apply::drop_lost_member_root(ns, order_cache, &member).await {
            dropped += 1;
        } else {
            complete = false;
        }
    }
    if dropped > 0 {
        info!(collection = %collection_id, dropped, "membership reconcile: dropped the lost collection's member_of documents");
    }
    complete
}

/// Delete a collection's local content: its `has_child` descendants (leaves first)
/// then the collection node itself. A no-op for any id not present locally, so a
/// collection that was never synced is harmless to "drop".
///
/// Uses the local `has_child` tree as the collection's footprint. The `member_of`
/// members are dropped before this by [`drop_lost_member_roots`]. Caveat (has_child): a node reachable from two collections' trees
/// would be removed with the first lost one; `has_child` is effectively a
/// single-parent hierarchy, so that overlap is not expected in practice.
///
/// Returns `true` when the drop fully succeeded (including the vacuous "nothing
/// local to drop" case), `false` if any delete errored — the caller keeps a
/// partially-dropped collection in the known set so it is retried next reconnect.
///
/// Each delete runs under [`SyncSubtreeAccessGate::bypass_for_reconcile_wipe`] (sync#426):
/// this function only ever runs on a collection membership diff has already classified as
/// lost, so the Sync subtree access gate would otherwise deny every one of these deletes —
/// the tenant answers exactly the refusal that access loss predicts — and this cleanup
/// could never complete.
pub(super) async fn drop_collection_subtree(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    collection_id: &str,
) -> bool {
    // A local AI chat filed under the collection leaves it first: the wipe removes what
    // came from the workspace, and a chat exists only on this device (ADR-085 §3).
    if !super::apply::move_chats_to_root(ns, collection_id).await {
        warn!(collection = %collection_id, "membership reconcile: an AI chat could not be moved out of the lost collection — keeping its subtree");
        return false;
    }
    let order = subtree_delete_order(ns, collection_id).await;
    let mut dropped = 0usize;
    let mut all_ok = true;
    // The ids this drop took, whichever way it ends: a delete of a node cascades over its
    // descendants, so every id of the order that is gone afterwards counts.
    let mut attempted: Vec<String> = Vec::new();
    for id in order.iter().rev() {
        if let Some(existing) = ns.get_node(id).await.ok().flatten() {
            let version = existing.version;
            let outcome =
                SyncSubtreeAccessGate::bypass_for_reconcile_wipe(|| ns.delete_node(id, version))
                    .await;
            match outcome {
                Ok(_) => dropped += 1,
                Err(e) => {
                    all_ok = false;
                    warn!(node_id = %id, error = %e, "membership reconcile: drop failed");
                }
            }
            attempted.push(id.clone());
        }
    }
    // The pull took these notes away here: their absence is not a delete this device owes.
    let mut gone: Vec<String> = Vec::new();
    for id in attempted {
        if matches!(ns.get_node(&id).await, Ok(None)) {
            gone.push(id);
        }
    }
    sync_state.lock().await.forget_synced_ids(gone.iter());
    if dropped > 0 {
        info!(collection = %collection_id, dropped, "membership reconcile: dropped lost-collection subtree");
    }
    all_ok
}

/// The subtree of `root_id` (parents before children, root first) by iterative DFS,
/// guarding against cycles. Delete it in reverse so children go before parents.
async fn subtree_delete_order(ns: &Arc<NodeService>, root_id: &str) -> Vec<String> {
    let mut stack = vec![root_id.to_string()];
    let mut order: Vec<String> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    while let Some(id) = stack.pop() {
        if !seen.insert(id.clone()) {
            continue;
        }
        if let Ok(children) = ns.get_children(&id).await {
            for c in children {
                stack.push(c.id.clone());
            }
        }
        order.push(id);
    }
    order
}

#[cfg(test)]
tokio::task_local! {
    /// Test seam: runs for each node right before [`drop_journaled_subtree`] checks
    /// and deletes it, i.e. where a person's write lands between the gather and the
    /// delete. The argument is the node about to be checked.
    pub(super) static BEFORE_NODE_DELETE: std::sync::Arc<
        dyn Fn(String) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
            + Send
            + Sync,
    >;
}

#[cfg(test)]
tokio::task_local! {
    /// Test seam: runs for each node after every check of [`drop_journaled_subtree`] has
    /// passed and immediately before the node's delete, i.e. the last instant in which
    /// a write can land that those checks did not see. The argument is the node about to
    /// be deleted.
    pub(super) static BEFORE_LEAF_DELETE: std::sync::Arc<
        dyn Fn(String) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
            + Send
            + Sync,
    >;
}

/// Is `id` still under `root_id`? Walks the parent chain, at most `limit` steps (a
/// subtree is never deeper than its node count, so a longer walk is a cycle and counts as
/// outside).
async fn still_under(
    ns: &Arc<NodeService>,
    id: &str,
    root_id: &str,
    limit: usize,
) -> Result<bool, nodespace_core::NodeServiceError> {
    let mut current = id.to_string();
    for _ in 0..=limit {
        if current == root_id {
            return Ok(true);
        }
        match ns.get_parent(&current).await? {
            Some(parent) => current = parent.id,
            None => return Ok(false),
        }
    }
    Ok(false)
}

/// What [`drop_journaled_subtree`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum JournaledDrop {
    /// Every node in the subtree was deleted (or was already gone).
    Dropped,
    /// A node holding data that is not in the journal (created, or edited past its
    /// journaled version, after the last enumeration) was found. It and everything
    /// not yet deleted were kept; the caller's next pass journals it.
    Held,
    /// The tenant's access check refused the delete of a node in the subtree (the person
    /// cannot read it). Nothing the tenant would not let this device check was deleted:
    /// that node and the rest were kept, and the notes before it in the order were
    /// deleted after their text was recorded. A refusal is the tenant's own answer, not a
    /// fault: the caller holds the removal and carries on, instead of failing the row.
    Denied,
    /// A delete or a read errored; the rest was kept.
    Failed,
}

/// [`drop_collection_subtree`] for a subtree whose data has been written to the
/// conflict journal (`journaled`: node id -> the version it was recorded at), with
/// the journal re-checked against each node IMMEDIATELY before that node is deleted.
///
/// The set of nodes to delete is gathered fresh, so it can contain a node created
/// after the journaling pass; and a journaled node can have been edited since. Either
/// holds text the journal does not, so the drop stops there (`Held`) instead of
/// deleting it. A node that carries no data needs no record. Because the delete runs
/// leaf first, a node with a child left under it (one created after the gather)
/// is also held rather than cascaded away. `root_id` itself is guarded by the
/// caller's snapshot version and, when `root_created` is given, its creation time (a
/// root deleted and created again under the same id restarts its version, so only the
/// creation time tells it from the one that was journaled), not by `journaled`.
///
/// A node moved out of the subtree since the gather is kept (with everything under it),
/// and, when `created` is given (node id -> creation time at journaling), so is a node
/// that carries the journaled id and version but was created again since.
#[cfg(test)]
pub(super) async fn drop_journaled_subtree(
    ns: &Arc<NodeService>,
    root_id: &str,
    journaled: &nodespace_sync::conflict_handling::Journaled,
    created: Option<&super::apply::Created>,
    root_at: Option<i64>,
    root_created: Option<chrono::DateTime<chrono::Utc>>,
    bypass_gate: bool,
) -> JournaledDrop {
    drop_journaled_subtree_reporting(
        ns,
        root_id,
        journaled,
        created,
        root_at,
        root_created,
        bypass_gate,
        &mut Vec::new(),
    )
    .await
}

/// [`drop_journaled_subtree`], also recording in `deleted` the id of every node THIS call
/// deleted (on every outcome, a held or failed cascade included): those are the notes
/// whose journal record is now the only copy.
#[allow(clippy::too_many_arguments)]
pub(super) async fn drop_journaled_subtree_reporting(
    ns: &Arc<NodeService>,
    root_id: &str,
    journaled: &nodespace_sync::conflict_handling::Journaled,
    created: Option<&super::apply::Created>,
    root_at: Option<i64>,
    root_created: Option<chrono::DateTime<chrono::Utc>>,
    bypass_gate: bool,
    deleted: &mut Vec<String>,
) -> JournaledDrop {
    let root = RootGuard {
        id: root_id,
        at: root_at,
        created: root_created,
    };
    if bypass_gate {
        return drop_journaled_subtree_inner(ns, root, journaled, created, true, deleted).await;
    }
    // Each node's own gate check is a tenant round trip: a stalled tenant must cost one
    // timeout for the whole cascade, not one per node.
    SyncSubtreeAccessGate::bounded_cascade(|| {
        drop_journaled_subtree_inner(ns, root, journaled, created, false, deleted)
    })
    .await
}

/// What was journaled of the cascade root: the node is still that one only while its
/// version has not passed `at` and its creation time is `created`.
#[derive(Clone, Copy)]
struct RootGuard<'a> {
    id: &'a str,
    at: Option<i64>,
    created: Option<chrono::DateTime<chrono::Utc>>,
}

enum RootState {
    Unchanged,
    /// Edited past the journaled version, or deleted and created again.
    Changed,
    Unreadable,
}

impl RootGuard<'_> {
    async fn state(&self, ns: &Arc<NodeService>, baseline: Option<i64>) -> RootState {
        match ns.get_node(self.id).await {
            Ok(Some(root))
                if baseline.is_some_and(|at| root.version > at)
                    || self.created.is_some_and(|at| at != root.created_at) =>
            {
                RootState::Changed
            }
            Ok(_) => RootState::Unchanged,
            Err(e) => {
                warn!(node_id = %self.id, error = %e, "conflict drop: cannot read the root — keeping the rest");
                RootState::Unreadable
            }
        }
    }
}

async fn drop_journaled_subtree_inner(
    ns: &Arc<NodeService>,
    root: RootGuard<'_>,
    journaled: &nodespace_sync::conflict_handling::Journaled,
    created: Option<&super::apply::Created>,
    bypass_gate: bool,
    deleted_ids: &mut Vec<String>,
) -> JournaledDrop {
    let root_id = root.id;
    // A local AI chat under the root leaves it first, so neither the delete nor a
    // later pass takes a chat that exists only on this device (ADR-085 §3).
    if !super::apply::move_chats_to_root(ns, root_id).await {
        warn!(node_id = %root_id, "conflict drop: an AI chat could not be moved out of the subtree — keeping it");
        return JournaledDrop::Failed;
    }
    let order = subtree_delete_order(ns, root_id).await;
    // The root's own text is journaled by the caller at `root_at` (its snapshot
    // version); without one, the version it has now is the baseline. An edit to the
    // root after that, while the descendants are being deleted, is not on disk.
    // Fail closed: without a baseline the root cannot be told from an edited one. With no
    // snapshot version the version the root was journaled at (when the journal holds it)
    // is the baseline; failing that, the version it has now.
    let root_baseline = match root.at.or_else(|| journaled.get(root_id).copied()) {
        Some(v) => Some(v),
        None => match ns.get_node(root_id).await {
            Ok(n) => n.map(|n| n.version),
            Err(e) => {
                warn!(node_id = %root_id, error = %e, "conflict drop: cannot read the root's version — keeping the subtree");
                return JournaledDrop::Failed;
            }
        },
    };
    // Check the root BEFORE touching any descendant: the loop below reaches it last,
    // and by then the descendants would be deleted (journaled) around a root that is
    // being kept, leaving it hollowed out. It is checked again right before every delete.
    match root.state(ns, root_baseline).await {
        RootState::Unchanged => {}
        RootState::Changed => {
            warn!(node_id = %root_id, "conflict drop: the root changed after it was journaled — keeping the whole subtree");
            return JournaledDrop::Held;
        }
        RootState::Unreadable => return JournaledDrop::Failed,
    }
    let mut dropped = 0usize;
    for id in order.iter().rev() {
        #[cfg(test)]
        if let Ok(hook) = BEFORE_NODE_DELETE.try_with(Arc::clone) {
            hook(id.clone()).await;
        }
        let existing = match ns.get_node(id).await {
            Ok(Some(n)) => n,
            Ok(None) => continue,
            Err(e) => {
                warn!(node_id = %id, error = %e, "conflict drop: cannot read a node before deleting it — keeping the rest");
                return JournaledDrop::Failed;
            }
        };
        // A node moved out of the subtree since the gather is no longer the cloud's
        // delete to take: it stays where it was moved to, and so does everything
        // under it (reached through its own parents).
        if id != root_id {
            match still_under(ns, id, root_id, order.len()).await {
                Ok(true) => {}
                Ok(false) => {
                    debug!(node_id = %id, "conflict drop: the node was moved out of the subtree — keeping it");
                    continue;
                }
                Err(e) => {
                    warn!(node_id = %id, error = %e, "conflict drop: cannot read a node's parent before deleting it — keeping the rest");
                    return JournaledDrop::Failed;
                }
            }
        }
        if id != root_id
            && super::apply::has_user_data(&existing.content, &existing.properties)
            && (journaled.get(id) != Some(&existing.version)
                // Same id and version, another node: created again since it was recorded.
                || created
                    .and_then(|c| c.get(id))
                    .is_some_and(|at| *at != existing.created_at))
        {
            warn!(node_id = %id, "conflict drop: a node changed after it was journaled — keeping it and the rest of the subtree");
            return JournaledDrop::Held;
        }
        // The root is checked before the first delete, but a person can keep typing in it
        // (or delete it and write it again) while the cascade runs: each node's gate
        // check is a tenant round trip. Look once more right before this delete, so a
        // change that landed mid-cascade stops it here instead of leaving the kept root
        // hollowed out, or taking a new root's text that no journal entry holds. A read
        // that fails stops it too.
        match root.state(ns, root_baseline).await {
            RootState::Unchanged => {}
            RootState::Changed => {
                warn!(node_id = %root_id, "conflict drop: the root changed while its subtree was being deleted — keeping the rest");
                return JournaledDrop::Held;
            }
            RootState::Unreadable => return JournaledDrop::Failed,
        }
        // Delete this one node only, never its children. The order is leaf first, but a
        // child can be created under `id` after the gather and the checks above, and
        // `delete_node` would cascade over it and leave it unrecorded. `delete_leaf_node`
        // looks for children inside its write transaction and refuses (nothing deleted),
        // so the window is closed: the node and the rest are kept and the caller's next
        // pass journals the new child.
        #[cfg(test)]
        if let Ok(hook) = BEFORE_LEAF_DELETE.try_with(Arc::clone) {
            hook(id.clone()).await;
        }
        let version = existing.version;
        let deleted = if bypass_gate {
            SyncSubtreeAccessGate::bypass_for_reconcile_wipe(|| ns.delete_leaf_node(id, version))
                .await
        } else {
            ns.delete_leaf_node(id, version).await
        };
        match deleted {
            Ok(LeafDeleteOutcome::Deleted) => {}
            // Gone since it was read: someone else's delete, nothing of ours to record.
            Ok(LeafDeleteOutcome::NotFound) => continue,
            Ok(LeafDeleteOutcome::HasChildren { child_count }) => {
                warn!(node_id = %id, child_count, "conflict drop: a child appeared under a node being dropped — keeping it and the rest of the subtree");
                return JournaledDrop::Held;
            }
            // The tenant's own refusal (the gate answered, it is not a fault): the node
            // stays, and so does everything not yet deleted.
            Err(NodeServiceError::SubtreeAccessDenied { inaccessible_count }) => {
                warn!(node_id = %id, inaccessible_count, "conflict drop: the tenant's access check refused a node — keeping it and the rest of the subtree");
                return JournaledDrop::Denied;
            }
            Err(e) => {
                warn!(node_id = %id, error = %e, "conflict drop: delete failed — keeping the rest");
                return JournaledDrop::Failed;
            }
        }
        dropped += 1;
        deleted_ids.push(id.clone());
    }
    if dropped > 0 {
        info!(root = %root_id, dropped, "conflict drop: dropped the journaled subtree");
    }
    JournaledDrop::Dropped
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A state for the drop helpers that take one (the tempdir lives as long as the tuple).
    fn scratch_state() -> (tempfile::TempDir, Arc<Mutex<SyncStateManager>>) {
        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("scratch-state.json")).unwrap(),
        ));
        (dir, state)
    }

    use nodespace_core::{InsertPosition, Node, SqliteStore};
    use std::time::Duration;

    /// The progress counter groups digits so a large catch-up count stays
    /// readable on the sync pill.
    #[test]
    fn with_commas_groups_thousands() {
        assert_eq!(with_commas(0), "0");
        assert_eq!(with_commas(42), "42");
        assert_eq!(with_commas(999), "999");
        assert_eq!(with_commas(1_000), "1,000");
        assert_eq!(with_commas(24_191), "24,191");
        assert_eq!(with_commas(1_234_567), "1,234,567");
    }

    fn replayed(id: &str, version: i64, sync_seq: i64) -> RemoteApply {
        RemoteApply::NodeUpsert {
            node: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": id,
                    "node_type": "text",
                    "content": "",
                    "properties": {},
                    "version": version,
                    "sync_seq": sync_seq,
                }))
                .unwrap(),
            ),
        }
    }

    /// The re-read below the cursor returns rows this device already holds; only those are
    /// dropped. A row below the cursor that the device has not got (it committed late) or holds
    /// at an older version stays, as does everything above the cursor, a tombstone, and every
    /// row when there was no cursor.
    #[test]
    fn the_overlap_re_read_drops_only_the_rows_this_device_already_holds() {
        let dir = tempfile::tempdir().unwrap();
        let mut st = SyncStateManager::load(dir.path().join("state.json")).unwrap();
        st.mark_synced("held", 3);
        st.mark_synced("older-held", 3);
        st.mark_synced("above", 3);
        st.mark_synced("deleted", 3);
        let tombstone = RemoteApply::NodeUpsert {
            node: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": "deleted", "node_type": "text", "content": "", "properties": {},
                    "version": 3, "sync_seq": 92, "is_deleted": true,
                }))
                .unwrap(),
            ),
        };
        let page = vec![
            replayed("held", 3, 90),
            replayed("late", 3, 95),
            replayed("older-held", 4, 96),
            replayed("above", 3, 101),
            tombstone,
        ];
        let ids = |rows: &[RemoteApply]| -> Vec<String> {
            rows.iter().map(|c| c.id().to_string()).collect()
        };
        assert_eq!(
            ids(&without_held_overlap(&st, Some(100), page.clone())),
            ["late", "older-held", "above", "deleted"]
        );
        // A row held at a newer version than the cloud row's is held too.
        st.mark_synced("older-held", 5);
        assert_eq!(
            ids(&without_held_overlap(&st, Some(100), page.clone())),
            ["late", "above", "deleted"]
        );
        // No cursor: nothing was re-read, nothing is dropped.
        assert_eq!(
            without_held_overlap(&st, None, page.clone()).len(),
            page.len()
        );
    }

    fn replayed_edge(id: &str, parent: &str, child: &str, seq: i64) -> RemoteApply {
        RemoteApply::RelUpsert {
            rel: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": id, "in_node": parent, "out_node": child,
                    "relationship_type": "has_child", "properties": {}, "sync_seq": seq,
                }))
                .unwrap(),
            ),
        }
    }

    /// The re-read below the cursor returns edges this device already holds; only those are
    /// dropped. An edge below the cursor that the device has not recorded (it committed late),
    /// or holds with other endpoints, stays, as does everything above the cursor and every edge
    /// when there was no cursor.
    #[test]
    fn the_edge_overlap_re_read_drops_only_the_edges_this_device_already_holds() {
        let dir = tempfile::tempdir().unwrap();
        let mut st = SyncStateManager::load(dir.path().join("state.json")).unwrap();
        st.record_edge_endpoints("held", "p", "a");
        st.record_edge_endpoints("moved", "p", "b");
        st.record_edge_endpoints("above", "p", "c");
        let page = vec![
            replayed_edge("held", "p", "a", 90),
            replayed_edge("late", "p", "d", 95),
            replayed_edge("moved", "q", "b", 96),
            replayed_edge("above", "p", "c", 101),
        ];
        let ids = |rows: &[RemoteApply]| -> Vec<String> {
            rows.iter().map(|c| c.id().to_string()).collect()
        };
        assert_eq!(
            ids(&without_held_edge_overlap(&st, Some(100), page.clone())),
            ["late", "moved", "above"]
        );
        assert_eq!(
            without_held_edge_overlap(&st, None, page.clone()).len(),
            page.len()
        );
    }

    /// The merge base a replay page records is the digest of the cloud's own row, not of
    /// whatever the local row holds when it is read afterwards (a key typed in between
    /// would become the "synced" text). A tombstone has none.
    #[test]
    fn the_page_base_is_the_cloud_rows_own_content() {
        let live = RemoteApply::NodeUpsert {
            node: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": "n1", "node_type": "text", "content": "cloud text",
                    "properties": {}, "version": 3, "sync_seq": 7,
                }))
                .unwrap(),
            ),
        };
        let tombstone = RemoteApply::NodeUpsert {
            node: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": "n2", "node_type": "text", "content": "", "properties": {},
                    "version": 4, "sync_seq": 8, "is_deleted": true,
                }))
                .unwrap(),
            ),
        };

        let fingerprints = page_content_fingerprints(&[live, tombstone]);

        assert_eq!(fingerprints.len(), 1);
        assert_eq!(
            fingerprints.get("n1").map(String::as_str),
            Some(
                nodespace_sync::merge::content_fingerprint(
                    "text",
                    "cloud text",
                    &serde_json::json!({}),
                    "active"
                )
                .as_str()
            )
        );
    }

    /// The replay marks a page's converged nodes and NOTHING else.
    ///
    /// A row whose upsert the stale/LWW gate declined is still covered by the
    /// page's caught-up watermark — the cursor owes it nothing — but the local row
    /// kept its own content and never held the cloud row's. Recording it as synced
    /// at the cloud version it just refused is what let a fresh install's
    /// regenerated id look, to the connect-heal sweep, like a row that descends
    /// from the peer's.
    #[test]
    fn markable_nodes_skips_the_rows_the_gate_declined() {
        let page = vec![
            replayed("00000000-0000-4000-8000-000000b00023", 4, 10),
            replayed("00000000-0000-4000-8000-000000b00024", 1, 11),
            replayed("00000000-0000-4000-8000-000000b00025", 9, 12),
        ];
        let outcome = PageApplyOutcome {
            applied_up_to: Some(12),
            applied_count: 3,
            halted: false,
            gate_declined: ["00000000-0000-4000-8000-000000b00024".to_string()]
                .into_iter()
                .collect(),
            held_tombstones: Vec::new(),
        };
        assert_eq!(
            markable_nodes(&page, &outcome),
            vec![
                ("00000000-0000-4000-8000-000000b00023".to_string(), 4),
                ("00000000-0000-4000-8000-000000b00025".to_string(), 9)
            ],
            "the declined row is not recorded as synced at the version it refused"
        );

        // A halted page marks only its applied prefix, and a page that halted
        // before any row marks nothing at all.
        let halted_prefix = PageApplyOutcome {
            applied_up_to: Some(10),
            applied_count: 1,
            halted: true,
            gate_declined: Default::default(),
            held_tombstones: Vec::new(),
        };
        assert_eq!(
            markable_nodes(&page, &halted_prefix),
            vec![("00000000-0000-4000-8000-000000b00023".to_string(), 4)]
        );
        let halted_immediately = PageApplyOutcome {
            applied_up_to: None,
            applied_count: 0,
            halted: true,
            gate_declined: Default::default(),
            held_tombstones: Vec::new(),
        };
        assert!(markable_nodes(&page, &halted_immediately).is_empty());
    }

    /// The conflict-drop path (RLS-rejected insert, delete-wins, lost access) keeps a
    /// local AI chat filed under the dropped root, with its message, as a root.
    #[tokio::test]
    async fn drop_journaled_subtree_keeps_a_chat_filed_inside() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(nodespace_sync::echo::replicated_apply_service(
            &NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        ));
        crate::sync_types::declare_state_fixture(&ns).await;
        let place = |id: &str, ty: &str, parent: Option<&str>| nodespace_core::CreateNodeParams {
            id: Some(id.to_string()),
            node_type: ty.to_string(),
            content: "x".to_string(),
            parent_id: parent.map(str::to_string),
            position: nodespace_core::InsertPositionOwned::End,
            properties: if ty == "ai-chat-native" {
                serde_json::json!({ "agent": "nodespace" })
            } else {
                serde_json::json!({})
            },
            lifecycle_status: None,
        };
        let root = "00000000-0000-4000-8000-000000d0001f";
        let note = "00000000-0000-4000-8000-000000d00020";
        let chat = "00000000-0000-4000-8000-000000d00021";
        let msg = "00000000-0000-4000-8000-000000d00022";
        ns.create_node_with_parent(place(root, "text", None))
            .await
            .unwrap();
        ns.create_node_with_parent(place(note, "text", Some(root)))
            .await
            .unwrap();
        ns.create_node_with_parent(place(chat, "ai-chat-native", Some(root)))
            .await
            .unwrap();
        ns.create_node_with_parent(place(msg, "ai-chat-message", Some(chat)))
            .await
            .unwrap();
        let journaled: nodespace_sync::conflict_handling::Journaled =
            [(note.to_string(), 1), (root.to_string(), 1)]
                .into_iter()
                .collect();
        let _ = drop_journaled_subtree(&ns, root, &journaled, None, None, None, true).await;
        assert!(ns.get_node(chat).await.unwrap().is_some(), "the chat stays");
        assert!(
            ns.get_node(msg).await.unwrap().is_some(),
            "with its message"
        );
        assert!(ns.get_parent(chat).await.unwrap().is_none(), "as a root");
    }

    /// A foreground write made while a long row loop holds its batch open is delivered at
    /// the next chunk boundary, not when the whole loop ends.
    #[tokio::test]
    async fn a_chunked_batch_flushes_a_foreground_event_at_each_chunk_boundary() {
        let (ns, _dir) = drop_test_ns().await;
        let mut events = ns.subscribe_to_events();
        let mut batch = ChunkedBatch::new(&ns, 3);
        ns.create_node(drop_test_node(DROP_ROOT, "typed while the loop runs"))
            .await
            .unwrap();
        batch.row_done().await;
        batch.row_done().await;
        assert!(
            events.try_recv().is_err(),
            "held inside the chunk, before its boundary"
        );
        batch.row_done().await;
        assert!(
            events.try_recv().is_ok(),
            "delivered at the chunk boundary while the loop is still running"
        );
        batch.finish();
    }

    /// The chunked mention sweep derives the same mentions as one pass over the whole
    /// set, across several slices.
    #[tokio::test]
    async fn the_chunked_mention_sweep_covers_every_slice() {
        let (ns, _dir) = drop_test_ns().await;
        let target = "00000000-0000-4000-8000-000000d00040";
        ns.create_node(drop_test_node(target, "target"))
            .await
            .unwrap();
        let mut applies = Vec::new();
        let mut sources = Vec::new();
        for i in 0..5 {
            let id = format!("00000000-0000-4000-8000-000000d0005{i}");
            let content = format!("see [t](nodespace://{target})");
            ns.create_node(drop_test_node(&id, &content)).await.unwrap();
            applies.push(replayed_with_content(&id, &content));
            sources.push(id);
        }
        // Mentions made at create time are removed so the sweep has work to do.
        for id in &sources {
            for m in ns.get_mentions(id).await.unwrap() {
                ns.delete_mention(id, &m).await.unwrap();
            }
        }

        reconcile_mentions_chunked(&ns, &applies, 2).await;

        for id in &sources {
            assert_eq!(
                ns.get_mentions(id).await.unwrap(),
                vec![target.to_string()],
                "{id}"
            );
        }
    }

    fn replayed_with_content(id: &str, content: &str) -> RemoteApply {
        RemoteApply::NodeUpsert {
            node: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": id, "node_type": "text", "content": content,
                    "properties": {}, "version": 1, "sync_seq": 1,
                }))
                .unwrap(),
            ),
        }
    }

    async fn drop_test_ns() -> (Arc<NodeService>, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(nodespace_sync::echo::replicated_apply_service(
            &NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        ));
        crate::sync_types::declare_state_fixture(&ns).await;
        (ns, dir)
    }

    fn drop_test_node(id: &str, content: &str) -> Node {
        Node::new_with_id(
            id.to_string(),
            "text".to_string(),
            content.to_string(),
            serde_json::json!({}),
        )
    }

    const DROP_ROOT: &str = "00000000-0000-4000-8000-000000d00031";
    const DROP_CHILD: &str = "00000000-0000-4000-8000-000000d00032";

    async fn drop_test_tree(ns: &Arc<NodeService>) {
        ns.create_node(drop_test_node(DROP_ROOT, "root"))
            .await
            .unwrap();
        ns.create_node(drop_test_node(DROP_CHILD, "child"))
            .await
            .unwrap();
        ns.create_parent_edge(DROP_CHILD, DROP_ROOT, InsertPosition::End)
            .await
            .unwrap();
    }

    /// A root deleted and created again under the same id mid-cascade restarts at the
    /// same version; with the creation time it was journaled at, the new root (whose text
    /// no journal entry holds) is kept.
    #[tokio::test]
    async fn drop_journaled_subtree_keeps_a_root_created_again_mid_cascade() {
        for stamped in [true, false] {
            let (ns, _dir) = drop_test_ns().await;
            drop_test_tree(&ns).await;
            let root = ns.get_node(DROP_ROOT).await.unwrap().unwrap();
            let child = ns.get_node(DROP_CHILD).await.unwrap().unwrap();
            let journaled: nodespace_sync::conflict_handling::Journaled =
                [(DROP_CHILD.to_string(), child.version)]
                    .into_iter()
                    .collect();
            let ns2 = ns.clone();
            type NodeHook = Arc<
                dyn Fn(String) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
                    + Send
                    + Sync,
            >;
            let hook: NodeHook = Arc::new(move |id| {
                let ns = ns2.clone();
                Box::pin(async move {
                    if id == DROP_CHILD {
                        let r = ns.get_node(DROP_ROOT).await.unwrap().unwrap();
                        ns.delete_node(DROP_ROOT, r.version).await.unwrap();
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                        ns.create_node(drop_test_node(DROP_ROOT, "typed again"))
                            .await
                            .unwrap();
                    }
                })
            });
            let out = BEFORE_NODE_DELETE
                .scope(hook, async {
                    drop_journaled_subtree(
                        &ns,
                        DROP_ROOT,
                        &journaled,
                        None,
                        Some(root.version),
                        stamped.then_some(root.created_at),
                        true,
                    )
                    .await
                })
                .await;
            if stamped {
                assert_eq!(out, JournaledDrop::Held);
                assert_eq!(
                    ns.get_node(DROP_ROOT).await.unwrap().unwrap().content,
                    "typed again"
                );
            } else {
                // Documents why the stamp is needed: by version alone the new root goes.
                assert_eq!(out, JournaledDrop::Dropped);
            }
        }
    }

    /// A delete the access gate refuses is a `Denied` drop (the tenant's own answer), not
    /// a failed or a held one, and nothing above the refused node is touched.
    #[tokio::test]
    async fn drop_journaled_subtree_is_denied_when_a_gated_delete_is_refused() {
        use crate::cloud_sync::subtree_gate::test_support::{
            http_response, mock_postgrest, signed_in_gate,
        };
        let (ns, _dir) = drop_test_ns().await;
        drop_test_tree(&ns).await;
        let body = r#"{"code":"42501","message":"cannot delete a node you cannot access","hint":"access_refused"}"#;
        let (addr, _req_rx) = mock_postgrest(http_response("403 Forbidden", body)).await;
        ns.set_subtree_access_gate(Arc::new(signed_in_gate(format!("http://{addr}")).await));
        let child = ns.get_node(DROP_CHILD).await.unwrap().unwrap();
        let journaled: nodespace_sync::conflict_handling::Journaled =
            [(DROP_CHILD.to_string(), child.version)]
                .into_iter()
                .collect();
        let out = drop_journaled_subtree(&ns, DROP_ROOT, &journaled, None, None, None, false).await;
        assert_eq!(out, JournaledDrop::Denied);
        for id in [DROP_ROOT, DROP_CHILD] {
            assert!(ns.get_node(id).await.unwrap().is_some(), "{id} kept");
        }
    }

    /// A lost collection's wipe removes what came from the workspace and never a
    /// local-only AI chat: a chat filed inside the collection is moved to the root
    /// first, its message with it (ADR-085 §3).
    #[tokio::test]
    async fn drop_collection_subtree_keeps_a_chat_filed_inside() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(nodespace_sync::echo::replicated_apply_service(
            &NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        ));
        crate::sync_types::declare_state_fixture(&ns).await;
        let place = |id: &str, ty: &str, parent: Option<&str>| nodespace_core::CreateNodeParams {
            id: Some(id.to_string()),
            node_type: ty.to_string(),
            content: "x".to_string(),
            parent_id: parent.map(str::to_string),
            position: nodespace_core::InsertPositionOwned::End,
            properties: if ty == "ai-chat-native" {
                serde_json::json!({ "agent": "nodespace" })
            } else {
                serde_json::json!({})
            },
            lifecycle_status: None,
        };
        let coll = "00000000-0000-4000-8000-000000c0001f";
        let note = "00000000-0000-4000-8000-000000c00020";
        let chat = "00000000-0000-4000-8000-000000c00021";
        let msg = "00000000-0000-4000-8000-000000c00022";
        ns.create_node_with_parent(place(coll, "text", None))
            .await
            .unwrap();
        ns.create_node_with_parent(place(note, "text", Some(coll)))
            .await
            .unwrap();
        ns.create_node_with_parent(place(chat, "ai-chat-native", Some(coll)))
            .await
            .unwrap();
        ns.create_node_with_parent(place(msg, "ai-chat-message", Some(chat)))
            .await
            .unwrap();

        assert!(drop_collection_subtree(&ns, &scratch_state().1, coll).await);

        assert!(ns.get_node(coll).await.unwrap().is_none());
        assert!(
            ns.get_node(note).await.unwrap().is_none(),
            "workspace content is dropped"
        );
        assert!(
            ns.get_node(chat).await.unwrap().is_some(),
            "the local-only chat stays"
        );
        assert!(
            ns.get_node(msg).await.unwrap().is_some(),
            "with its message"
        );
        assert!(ns.get_parent(chat).await.unwrap().is_none(), "as a root");
    }

    /// The lost-collection drop removes the collection's whole `has_child` subtree
    /// (collection + descendants) and reports success; a collection with nothing
    /// local is a vacuous success (no-op), never an error.
    #[tokio::test]
    async fn drop_collection_subtree_removes_tree_and_reports_success() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(nodespace_sync::echo::replicated_apply_service(
            &NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        ));
        crate::sync_types::declare_state_fixture(&ns).await;

        // collection → child → grandchild, linked by has_child edges.
        let mk = |id: &str, content: &str| {
            Node::new_with_id(
                id.to_string(),
                "text".to_string(),
                content.to_string(),
                serde_json::json!({}),
            )
        };
        ns.create_node(mk("00000000-0000-4000-8000-000000b0001f", "collection"))
            .await
            .unwrap();
        ns.create_node(mk(
            "00000000-0000-4000-8000-000000b00020",
            "00000000-0000-4000-8000-000000b00020",
        ))
        .await
        .unwrap();
        ns.create_parent_edge(
            "00000000-0000-4000-8000-000000b00020",
            "00000000-0000-4000-8000-000000b0001f",
            InsertPosition::End,
        )
        .await
        .unwrap();
        ns.create_node(mk(
            "00000000-0000-4000-8000-000000b00021",
            "00000000-0000-4000-8000-000000b00021",
        ))
        .await
        .unwrap();
        ns.create_parent_edge(
            "00000000-0000-4000-8000-000000b00021",
            "00000000-0000-4000-8000-000000b00020",
            InsertPosition::End,
        )
        .await
        .unwrap();

        assert!(
            drop_collection_subtree(
                &ns,
                &scratch_state().1,
                "00000000-0000-4000-8000-000000b0001f"
            )
            .await,
            "drop of a fully-present subtree reports success"
        );
        for id in [
            "00000000-0000-4000-8000-000000b0001f",
            "00000000-0000-4000-8000-000000b00020",
            "00000000-0000-4000-8000-000000b00021",
        ] {
            assert!(
                ns.get_node(id).await.ok().flatten().is_none(),
                "{id} should be removed"
            );
        }

        // Dropping a collection with nothing local is a vacuous success.
        assert!(
            drop_collection_subtree(
                &ns,
                &scratch_state().1,
                "00000000-0000-4000-8000-000000b00026"
            )
            .await
        );
    }

    /// sync#426: the gate that correctly denies a synced peer's own delete of a subtree it
    /// cannot fully read must NOT also block the sync service's own reconcile-driven wipe of
    /// a collection membership diff has already classified as lost — that wipe is exactly
    /// what should happen once access is revoked. This wires up the REAL
    /// `SyncSubtreeAccessGate` against a mock tenant armed with the RPC's own genuine refusal
    /// (the answer the tenant truly gives once access is gone) for every node in the subtree:
    /// the wipe must still fully succeed, and — because it never needs to ask — the mock must
    /// never even receive a connection.
    #[tokio::test]
    async fn drop_collection_subtree_wipes_locally_even_when_the_tenant_still_denies_access() {
        use crate::cloud_sync::subtree_gate::test_support::{
            http_response, mock_postgrest, signed_in_gate,
        };

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(nodespace_sync::echo::replicated_apply_service(
            &NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        ));
        crate::sync_types::declare_state_fixture(&ns).await;

        let body = r#"{"code":"42501","message":"cannot delete a node you cannot access","hint":"access_refused"}"#;
        let (addr, mut req_rx) = mock_postgrest(http_response("403 Forbidden", body)).await;
        let gate = signed_in_gate(format!("http://{addr}")).await;
        ns.set_subtree_access_gate(Arc::new(gate));

        let mk = |id: &str, content: &str| {
            Node::new_with_id(
                id.to_string(),
                "text".to_string(),
                content.to_string(),
                serde_json::json!({}),
            )
        };
        ns.create_node(mk("00000000-0000-4000-8000-000000b0001f", "collection"))
            .await
            .unwrap();
        ns.create_node(mk(
            "00000000-0000-4000-8000-000000b00020",
            "00000000-0000-4000-8000-000000b00020",
        ))
        .await
        .unwrap();
        ns.create_parent_edge(
            "00000000-0000-4000-8000-000000b00020",
            "00000000-0000-4000-8000-000000b0001f",
            InsertPosition::End,
        )
        .await
        .unwrap();
        ns.create_node(mk(
            "00000000-0000-4000-8000-000000b00021",
            "00000000-0000-4000-8000-000000b00021",
        ))
        .await
        .unwrap();
        ns.create_parent_edge(
            "00000000-0000-4000-8000-000000b00021",
            "00000000-0000-4000-8000-000000b00020",
            InsertPosition::End,
        )
        .await
        .unwrap();

        assert!(
            drop_collection_subtree(
                &ns,
                &scratch_state().1,
                "00000000-0000-4000-8000-000000b0001f"
            )
            .await,
            "the reconcile wipe must succeed even though the tenant denies every node"
        );
        for id in [
            "00000000-0000-4000-8000-000000b0001f",
            "00000000-0000-4000-8000-000000b00020",
            "00000000-0000-4000-8000-000000b00021",
        ] {
            assert!(
                ns.get_node(id).await.ok().flatten().is_none(),
                "{id} should be removed"
            );
        }
        assert!(
            req_rx.try_recv().is_err(),
            "the reconcile wipe must never call the tenant at all"
        );
    }

    /// The other half of the sync#426 fix: the SAME gate, asked about a node through an
    /// ordinary (non-reconcile) delete, is still denied. Proves the bypass is scoped to
    /// `drop_collection_subtree` and that sync#413's original protection is intact for every
    /// other caller — including a user's own UI delete of a subtree they cannot fully read.
    #[tokio::test]
    async fn direct_delete_outside_reconcile_is_still_denied_by_the_same_gate() {
        use crate::cloud_sync::subtree_gate::test_support::{
            http_response, mock_postgrest, signed_in_gate,
        };

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(nodespace_sync::echo::replicated_apply_service(
            &NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        ));
        crate::sync_types::declare_state_fixture(&ns).await;

        let body = r#"{"code":"42501","message":"cannot delete a node you cannot access","hint":"access_refused"}"#;
        let (addr, _req_rx) = mock_postgrest(http_response("403 Forbidden", body)).await;
        let gate = signed_in_gate(format!("http://{addr}")).await;
        ns.set_subtree_access_gate(Arc::new(gate));

        ns.create_node(Node::new_with_id(
            "00000000-0000-4000-8000-000000b00022".to_string(),
            "text".to_string(),
            "00000000-0000-4000-8000-000000b00022".to_string(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        let existing = ns
            .get_node("00000000-0000-4000-8000-000000b00022")
            .await
            .unwrap()
            .unwrap();

        let err = ns
            .delete_node("00000000-0000-4000-8000-000000b00022", existing.version)
            .await
            .expect_err("a delete outside the reconcile-wipe bypass must still be denied");
        assert!(
            matches!(
                err,
                nodespace_core::NodeServiceError::SubtreeAccessDenied { .. }
            ),
            "expected SubtreeAccessDenied, got {err:?}"
        );
        assert!(
            ns.get_node("00000000-0000-4000-8000-000000b00022")
                .await
                .ok()
                .flatten()
                .is_some(),
            "the node must survive a denied delete"
        );
    }

    async fn state_with_cursor(start: u64) -> Arc<Mutex<SyncStateManager>> {
        let dir = tempfile::tempdir().unwrap();
        // Keep the tempdir alive for the manager's lifetime by leaking it — a test-only
        // convenience so the returned handle owns nothing borrowed.
        let path = dir.keep().join("sync_state.json");
        let mut mgr = SyncStateManager::load(path).unwrap();
        mgr.set_sync_cursor(start);
        Arc::new(Mutex::new(mgr))
    }

    /// The ordering guard: releasing a replay's withheld cursor advance requires a
    /// membership-reconcile witness FROM THE SAME CYCLE. A witness minted in another
    /// cycle (standing in for a refactor that advanced the cursor without a same-cycle
    /// reconcile) is refused — the call errors and the cursor does NOT move.
    #[tokio::test]
    async fn persist_reconnect_cursor_refuses_cross_cycle_and_holds_cursor() {
        let sync_state = state_with_cursor(10).await;

        // A replay caught up to seq 42 in one cycle, but the only witness we hold is
        // from a DIFFERENT cycle.
        let cycle_a = CycleToken::mint();
        let cycle_b = CycleToken::mint();
        assert_ne!(cycle_a, cycle_b, "mint yields distinct cycle tokens");
        let pending = PendingCursorAdvance {
            applied_up_to: Some(42),
            halted: false,
            edges_complete: false,
            cycle: cycle_a,
        };
        let stale_witness = ReconcileWitness { cycle: cycle_b };

        let res = persist_reconnect_cursor(&sync_state, pending, stale_witness).await;
        assert!(res.is_err(), "cross-cycle cursor persist must be refused");
        assert_eq!(
            sync_state.lock().await.last_sync_cursor(),
            Some(10),
            "cursor must NOT advance when the reconcile witness is from another cycle"
        );
    }

    /// The normal path is behavior-unchanged: a same-cycle witness releases the
    /// withheld advance and the cursor moves to the caught-up seq.
    #[tokio::test]
    async fn persist_reconnect_cursor_advances_with_same_cycle_witness() {
        let sync_state = state_with_cursor(10).await;

        let cycle = CycleToken::mint();
        let pending = PendingCursorAdvance {
            applied_up_to: Some(42),
            halted: false,
            edges_complete: false,
            cycle,
        };
        let witness = ReconcileWitness { cycle };

        persist_reconnect_cursor(&sync_state, pending, witness)
            .await
            .expect("same-cycle persist succeeds");
        assert_eq!(
            sync_state.lock().await.last_sync_cursor(),
            Some(42),
            "same-cycle witness releases the withheld cursor advance"
        );
    }

    /// A withheld advance with no new seq (empty replay batch) still persists cleanly
    /// under a same-cycle witness — monotonic, so the cursor is held, and the save
    /// flushes any value the live apply advanced in-memory (behavior preserved).
    #[tokio::test]
    async fn persist_reconnect_cursor_holds_cursor_when_no_new_seq() {
        let sync_state = state_with_cursor(77).await;

        let cycle = CycleToken::mint();
        let pending = PendingCursorAdvance {
            applied_up_to: None,
            halted: false,
            edges_complete: false,
            cycle,
        };
        persist_reconnect_cursor(&sync_state, pending, ReconcileWitness { cycle })
            .await
            .expect("empty-batch persist succeeds");
        assert_eq!(sync_state.lock().await.last_sync_cursor(), Some(77));
    }

    /// The incremental resume checkpoint durably persists the node cursor
    /// mid-replay (survives a reload = a crash-resume point) and is monotonic — a
    /// duplicate/out-of-order lower checkpoint can't rewind it.
    #[tokio::test]
    async fn checkpoint_node_cursor_persists_and_is_monotonic() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sync_state.json");
        let sync_state = Arc::new(Mutex::new(SyncStateManager::load(path.clone()).unwrap()));

        // Mid-replay checkpoint → persisted to disk, so a crash resumes from here.
        checkpoint_node_cursor(&sync_state, 100).await;
        assert_eq!(sync_state.lock().await.last_sync_cursor(), Some(100));
        let reloaded = SyncStateManager::load(path.clone()).unwrap();
        assert_eq!(
            reloaded.last_sync_cursor(),
            Some(100),
            "checkpoint survives reload — the resume point after a crash"
        );

        // A later, higher page advances it.
        checkpoint_node_cursor(&sync_state, 250).await;
        assert_eq!(sync_state.lock().await.last_sync_cursor(), Some(250));

        // A stale/lower checkpoint must NOT rewind (set_sync_cursor is monotonic).
        checkpoint_node_cursor(&sync_state, 50).await;
        assert_eq!(
            sync_state.lock().await.last_sync_cursor(),
            Some(250),
            "a lower checkpoint can't rewind the cursor"
        );
    }

    /// Offline access-revocation, exercised below the HTTP fetch layer: the
    /// upsert-only cursor replay can NEVER remove a row hidden by an access revocation
    /// (it selects `sync_seq > cursor` and only upserts), so the membership reconcile
    /// must drop it. This pins that removal end-to-end — from the access-aware diff
    /// (the reconcile's classification) through the subtree drop against a real local
    /// `NodeService` — which is exactly the work a future refactor that advanced the
    /// cursor without reconciling would silently skip.
    ///
    /// Coverage note: the `my_collection_ids` / accessible-collections HTTP fetches and
    /// the full orchestrator wiring are NOT exercised here (they need a live Supabase
    /// tenant); those are covered by the `--ignored` live tests. This test pins the
    /// local removal logic the guard protects.
    #[tokio::test]
    async fn offline_access_revocation_drops_stale_rows_on_reconnect() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(nodespace_sync::echo::replicated_apply_service(
            &NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        ));
        crate::sync_types::declare_state_fixture(&ns).await;

        // Local state left by a prior online session: a collection subtree we still
        // hold locally and still show as a member of.
        let mk = |id: &str, content: &str| {
            Node::new_with_id(
                id.to_string(),
                "text".to_string(),
                content.to_string(),
                serde_json::json!({}),
            )
        };
        ns.create_node(mk("00000000-0000-4000-8000-000000b0001f", "collection"))
            .await
            .unwrap();
        ns.create_node(mk(
            "00000000-0000-4000-8000-000000b00020",
            "00000000-0000-4000-8000-000000b00020",
        ))
        .await
        .unwrap();
        ns.create_parent_edge(
            "00000000-0000-4000-8000-000000b00020",
            "00000000-0000-4000-8000-000000b0001f",
            InsertPosition::End,
        )
        .await
        .unwrap();

        // While offline, access was revoked: membership is unchanged (`my_collection_ids`
        // still lists it) but RLS now hides it, so the accessibility probe returns empty.
        let known = vec!["00000000-0000-4000-8000-000000b0001f".to_string()];
        let current = vec!["00000000-0000-4000-8000-000000b0001f".to_string()];
        let accessible: Vec<String> = vec![];

        // The access-aware diff classifies it as lost even though raw membership is
        // unchanged — the case the upsert-only replay is blind to.
        let delta = diff_membership_with_access(&known, &current, &accessible, &known);
        assert_eq!(
            delta.lost,
            vec!["00000000-0000-4000-8000-000000b0001f".to_string()],
            "revoked-access collection is classified lost"
        );
        assert!(delta.gained.is_empty());

        // The reconcile's lost path drops the stale subtree the replay left behind.
        for collection in &delta.lost {
            assert!(
                drop_collection_subtree(&ns, &scratch_state().1, collection).await,
                "lost-collection drop succeeds"
            );
        }
        for id in [
            "00000000-0000-4000-8000-000000b0001f",
            "00000000-0000-4000-8000-000000b00020",
        ] {
            assert!(
                ns.get_node(id).await.ok().flatten().is_none(),
                "{id} must be removed on access revocation"
            );
        }
    }

    /// A reconnect page's write and sync marks are one step against a forced
    /// replace-with-cloud: with the apply gate held (a replace in flight), the page
    /// is not written; once released it is.
    #[tokio::test]
    async fn a_reconnect_page_waits_for_the_apply_gate() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        const ID: &str = "00000000-0000-4000-8000-0000000000c1";
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let head = String::from_utf8_lossy(&buf[..n]).to_string();
                    let first = head.lines().next().unwrap_or("").to_string();
                    let body = if first.contains("/rest/v1/nodes") {
                        format!(
                            r#"[{{"id":"{ID}","node_type":"text","content":"from the cloud","properties":{{}},"version":3,"modified_at":"2099-01-01T00:00:00Z","sync_seq":5,"is_deleted":false}}]"#
                        )
                    } else {
                        "[]".to_string()
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(SqliteStore::new(dir.path().join("db")).await.unwrap());
        let ns = Arc::new(nodespace_sync::echo::replicated_apply_service(
            &NodeService::new(&mut store).await.unwrap(),
        ));
        crate::sync_types::declare_state_fixture(&ns).await;
        let sync_state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        let config =
            crate::cloud_sync::subtree_gate::test_support::test_config(format!("http://{addr}"));

        let gate = sync_state.lock().await.apply_gate();
        let held = gate.lock().await;
        let (ns2, state2) = (ns.clone(), sync_state.clone());
        let replay = tokio::spawn(async move {
            let (tx, _rx) = watch::channel(String::new());
            let _ = run_reconnect_replay(
                &config,
                "jwt",
                &ns2,
                &state2,
                CycleToken::mint(),
                &tx,
                &LiveEdges::empty(),
            )
            .await;
        });
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert!(
            ns.get_node(ID).await.unwrap().is_none(),
            "the page must not be written while a replace holds the gate"
        );
        drop(held);
        replay.await.unwrap();
        assert!(ns.get_node(ID).await.unwrap().is_some(), "then it applies");
    }

    /// A cloud mock: the cursor node replay gets `since_rows`, a node fetch by id gets
    /// `by_id_rows`, the edge replay gets `edge_rows`, everything else an empty list.
    async fn spawn_replay_cloud(
        since_rows: String,
        by_id_rows: String,
        edge_rows: String,
    ) -> (String, Arc<std::sync::atomic::AtomicUsize>) {
        let by_id_requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = by_id_requests.clone();
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let (since_rows, by_id_rows, edge_rows) =
                    (since_rows.clone(), by_id_rows.clone(), edge_rows.clone());
                let counter = counter.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let head = String::from_utf8_lossy(&buf[..n]).to_string();
                    let first = head.lines().next().unwrap_or("").to_string();
                    let body = if first.contains("/rest/v1/nodes") {
                        if first.contains("id=in.") {
                            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            by_id_rows
                        } else {
                            since_rows
                        }
                    } else if first.contains("/rest/v1/relationships") {
                        edge_rows
                    } else {
                        "[]".to_string()
                    };
                    // Dated as a cloud dates its answers, with this machine's clock.
                    let date = chrono::Utc::now().format("%a, %d %b %Y %H:%M:%S GMT");
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nDate: {date}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        (format!("http://{addr}"), by_id_requests)
    }

    const REPLAY_PARENT: &str = "00000000-0000-4000-8000-0000000000d1";
    const REPLAY_SIBLING: &str = "00000000-0000-4000-8000-0000000000d2";
    const REPLAY_CHILD: &str = "00000000-0000-4000-8000-0000000000d3";

    /// A replay's database: the parent and one existing child of it, and the cloud
    /// row of a second child that the live stream's edge arrived ahead of.
    async fn replay_fixture(
        since_rows: String,
        by_id_rows: String,
        edge_rows: String,
    ) -> (
        Arc<NodeService>,
        Arc<Mutex<SyncStateManager>>,
        SyncConfig,
        tempfile::TempDir,
        Arc<std::sync::atomic::AtomicUsize>,
    ) {
        let (cloud, by_id_requests) = spawn_replay_cloud(since_rows, by_id_rows, edge_rows).await;
        let (ns, sync_state, config, dir) = replay_fixture_on(cloud).await;
        (ns, sync_state, config, dir, by_id_requests)
    }

    /// [`replay_fixture`] against the cloud mock at `cloud`.
    async fn replay_fixture_on(
        cloud: String,
    ) -> (
        Arc<NodeService>,
        Arc<Mutex<SyncStateManager>>,
        SyncConfig,
        tempfile::TempDir,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(SqliteStore::new(dir.path().join("db")).await.unwrap());
        let ns = Arc::new(nodespace_sync::echo::replicated_apply_service(
            &NodeService::new(&mut store).await.unwrap(),
        ));
        crate::sync_types::declare_state_fixture(&ns).await;
        for (id, content) in [(REPLAY_PARENT, "parent"), (REPLAY_SIBLING, "sibling")] {
            ns.create_node(Node::new_with_id(
                id.into(),
                "text".into(),
                content.into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        }
        ns.create_parent_edge(REPLAY_SIBLING, REPLAY_PARENT, InsertPosition::End)
            .await
            .unwrap();
        let sync_state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        let config = crate::cloud_sync::subtree_gate::test_support::test_config(cloud);
        (ns, sync_state, config, dir)
    }

    fn child_row() -> String {
        format!(
            r#"[{{"id":"{REPLAY_CHILD}","node_type":"text","content":"late child","properties":{{}},"version":1,"modified_at":"2026-01-01T00:00:00Z","sync_seq":5,"is_deleted":false}}]"#
        )
    }

    async fn children_of(ns: &Arc<NodeService>, parent: &str) -> Vec<String> {
        ns.get_children(parent)
            .await
            .unwrap()
            .into_iter()
            .map(|n| n.id)
            .collect()
    }

    /// The live stream delivers a parent link ahead of its note and buffers it; the
    /// catch-up then brings the note. The catch-up must work on the live buffer, or
    /// the link waits for a node that has already landed and the note stays
    /// detached until the daemon restarts.
    #[tokio::test]
    async fn a_replay_attaches_the_edge_the_live_stream_buffered() {
        let (ns, sync_state, config, _dir, _requests) =
            replay_fixture(child_row(), "[]".into(), "[]".into()).await;
        let live = LiveEdges::empty();
        live.pending_edges
            .lock()
            .await
            .push(super::super::apply::PendingEdge::HasChild {
                child: REPLAY_CHILD.into(),
                parent: REPLAY_PARENT.into(),
                edge_at: None,
                order: None,
                exact: false,
            });

        let (tx, _rx) = watch::channel(String::new());
        run_reconnect_replay(
            &config,
            "jwt",
            &ns,
            &sync_state,
            CycleToken::mint(),
            &tx,
            &live,
        )
        .await;

        assert!(ns.get_node(REPLAY_CHILD).await.unwrap().is_some());
        assert_eq!(
            children_of(&ns, REPLAY_PARENT).await,
            vec![REPLAY_SIBLING.to_string(), REPLAY_CHILD.to_string()],
            "the buffered link attached the note that the replay landed"
        );
        assert!(live.pending_edges.lock().await.is_empty());
    }

    /// A tombstone the tenant's access check refuses (the person can never read part of its
    /// subtree) no longer stops the replay: the row after it is applied, the cursor passes
    /// both, the subtree stays, and the removal is remembered, durably, for the next
    /// catch-up. Before, the replay halted on it at every cycle and pulled nothing after it.
    #[tokio::test]
    async fn a_replay_goes_on_past_a_tombstone_the_access_gate_refuses() {
        use crate::cloud_sync::subtree_gate::test_support::{
            http_response, mock_postgrest, signed_in_gate,
        };
        let tombstone_row = format!(
            r#"{{"id":"{REPLAY_PARENT}","node_type":"text","content":"","properties":{{}},"version":3,"modified_at":"2026-01-01T00:00:00Z","sync_seq":3,"is_deleted":true}}"#
        );
        let child = child_row();
        let since = format!("[{tombstone_row},{}]", &child[1..child.len() - 1]);
        let (ns, sync_state, config, dir, _requests) =
            replay_fixture(since, "[]".into(), "[]".into()).await;
        let body = r#"{"code":"42501","message":"cannot delete a node you cannot access","hint":"access_refused"}"#;
        let (addr, _req_rx) = mock_postgrest(http_response("403 Forbidden", body)).await;
        ns.set_subtree_access_gate(Arc::new(signed_in_gate(format!("http://{addr}")).await));
        let journal = Arc::new(nodespace_sync::conflict_journal::ConflictJournal::at(
            dir.path().join("journal.jsonl"),
            nodespace_sync::conflict_journal::ConflictJournal::DEFAULT_MAX_BYTES,
            nodespace_sync::conflict_journal::notice_channel(),
        ));
        let live = LiveEdges::empty();
        let (tx, _rx) = watch::channel(String::new());

        let pending = super::super::apply::with_task_journal(
            journal,
            run_reconnect_replay(
                &config,
                "jwt",
                &ns,
                &sync_state,
                CycleToken::mint(),
                &tx,
                &live,
            ),
        )
        .await
        .expect("the replay ran");

        assert!(!pending.halted, "the replay did not halt on the refusal");
        assert_eq!(
            pending.applied_up_to,
            Some(5),
            "the cursor passed both rows"
        );
        assert!(
            ns.get_node(REPLAY_CHILD).await.unwrap().is_some(),
            "the row after the tombstone was applied"
        );
        for id in [REPLAY_PARENT, REPLAY_SIBLING] {
            assert!(ns.get_node(id).await.unwrap().is_some(), "{id} kept");
        }
        let mut st = sync_state.lock().await;
        assert_eq!(st.held_tombstones(), [REPLAY_PARENT]);
        st.save().unwrap();
        let reloaded = SyncStateManager::load(dir.path().join("state.json")).unwrap();
        assert_eq!(reloaded.held_tombstones(), [REPLAY_PARENT], "durable");
    }

    /// A page whose rows were written but whose local versions cannot be read leaves
    /// them without a sync mark. A pulled note keeps the creation time it has in the
    /// workspace, here from before this device bound, so its write-ahead flag stays: a
    /// removal after a restart still wipes it, without journaling the cloud's text.
    #[tokio::test]
    async fn a_pulled_note_the_page_could_not_mark_is_still_wiped_at_removal() {
        const PULLED: &str = "00000000-0000-4000-8000-0000000009c1";
        let since = format!(
            r#"[{{"id":"{PULLED}","node_type":"text","content":"written elsewhere","properties":{{"text":{{}}}},"version":1,"created_at":"2020-01-01T00:00:00Z","modified_at":"2020-01-01T00:00:00Z","sync_seq":5,"is_deleted":false}}]"#
        );
        let (ns, sync_state, config, dir, _requests) =
            replay_fixture(since, "[]".into(), "[]".into()).await;
        {
            let mut st = sync_state.lock().await;
            st.set_bound_person_id("00000000-0000-4000-8000-000000c0ffee", "uid-me");
            st.save().unwrap();
        }
        super::FAIL_PAGE_VERSION_READ.with(|f| f.set(true));
        let mut live = LiveEdges::empty();
        live.order_cache = Arc::new(Mutex::new(EdgeCache::persistent(&sync_state).await));
        let (tx, _rx) = watch::channel(String::new());
        let replay = run_reconnect_replay(
            &config,
            "jwt",
            &ns,
            &sync_state,
            CycleToken::mint(),
            &tx,
            &live,
        )
        .await;
        super::FAIL_PAGE_VERSION_READ.with(|f| f.set(false));
        let _pending = replay.expect("the replay ran");
        let pulled = ns.get_node(PULLED).await.unwrap().expect("written");
        assert_eq!(pulled.created_at.to_rfc3339(), "2020-01-01T00:00:00+00:00");
        assert!(!sync_state.lock().await.has_synced_id(PULLED), "no mark");

        let restarted = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        let journal = Arc::new(nodespace_sync::conflict_journal::ConflictJournal::at(
            dir.path().join("journal.jsonl"),
            nodespace_sync::conflict_journal::ConflictJournal::DEFAULT_MAX_BYTES,
            nodespace_sync::conflict_journal::notice_channel(),
        ));
        super::super::status::wipe_workspace_data(&ns, &restarted, &journal)
            .await
            .unwrap();
        assert!(
            ns.get_node(PULLED).await.unwrap().is_none(),
            "the pulled note survived the removal wipe"
        );
        assert!(journal.read_unsynced_notes().is_empty());
    }

    /// The settling read of the notes below the cursor halts on a row that committed late below
    /// it (here a store error). The overlap must not settle: the device has waited the settle
    /// time, but the row was not applied, so the next catch-up reads below the cursor again
    /// and meets the row again, rather than starting at the cursor and skipping it for good.
    #[tokio::test]
    async fn a_note_page_that_halts_in_the_settling_read_does_not_settle_the_overlap() {
        use crate::cloud_sync::apply::FAIL_NODE_CREATES;
        const LATE: &str = "00000000-0000-4000-8000-0000000009b1";
        let since = format!(
            r#"[{{"id":"{LATE}","node_type":"text","content":"late","properties":{{}},"version":1,"modified_at":"2026-01-01T00:00:00Z","sync_seq":5,"is_deleted":false}},
                {{"id":"00000000-0000-4000-8000-0000000009b2","node_type":"ai-chat","content":"a chat","properties":{{"agent":"a"}},"version":1,"modified_at":"2026-01-01T00:00:00Z","sync_seq":6,"is_deleted":false}}]"#
        );
        // (The AI chat row, with chat sync off, puts the page on the per-row path.)
        let (ns, sync_state, config, _dir, _requests) =
            replay_fixture(since, "[]".into(), "[]".into()).await;
        let waited = OverlapState {
            settled_through: None,
            waiting: Some(nodespace_sync::pull::replay::OverlapWait {
                cursor: 9,
                since: chrono::Utc::now().timestamp()
                    - nodespace_sync::pull::replay::OVERLAP_SETTLE_SECS
                    - 60,
            }),
        };
        {
            let mut st = sync_state.lock().await;
            st.set_sync_cursor(9);
            st.keep_node_overlap(waited);
        }
        FAIL_NODE_CREATES.with(|f| {
            *f.borrow_mut() = Some((LATE.to_string(), || {
                NodeServiceError::QueryFailed("trigger refused the row".into())
            }))
        });
        let mut live = LiveEdges::empty();
        live.order_cache = Arc::new(Mutex::new(EdgeCache::persistent(&sync_state).await));
        let (tx, _rx) = watch::channel(String::new());
        let mut halts = Vec::new();
        for _ in 0..2 {
            let pending = run_reconnect_replay(
                &config,
                "jwt",
                &ns,
                &sync_state,
                CycleToken::mint(),
                &tx,
                &live,
            )
            .await
            .expect("the replay ran");
            halts.push(pending.halted);
            assert_eq!(
                sync_state.lock().await.node_overlap(),
                waited,
                "a halted page settles nothing"
            );
        }
        FAIL_NODE_CREATES.with(|f| *f.borrow_mut() = None);
        assert_eq!(
            halts,
            [true, true],
            "the next catch-up reads below the cursor again and meets the late row"
        );
        assert!(ns.get_node(LATE).await.unwrap().is_none());
    }

    /// A row that halts the replay again and again whatever the error says (here a store error
    /// that looks like a lasting refusal) does not stop the catch-up for ever: the first
    /// `MAX_CONSECUTIVE_HALTS - 1` replays halt in front of it with the cursor held, and the next
    /// sets it aside, goes on to the row behind it and passes both.
    #[tokio::test]
    async fn a_replay_sets_a_row_aside_after_it_has_halted_the_catch_up_too_many_times() {
        use crate::cloud_sync::apply::{FAIL_NODE_CREATES, MAX_CONSECUTIVE_HALTS};
        const STUCK: &str = "00000000-0000-4000-8000-0000000009a1";
        const BEHIND: &str = "00000000-0000-4000-8000-0000000009a2";
        let since = format!(
            r#"[{{"id":"{STUCK}","node_type":"text","content":"stuck","properties":{{}},"version":1,"modified_at":"2026-01-01T00:00:00Z","sync_seq":5,"is_deleted":false}},
                {{"id":"{BEHIND}","node_type":"text","content":"behind","properties":{{}},"version":1,"modified_at":"2026-01-01T00:00:00Z","sync_seq":6,"is_deleted":false}},
                {{"id":"00000000-0000-4000-8000-0000000009a3","node_type":"ai-chat","content":"a chat","properties":{{"agent":"a"}},"version":1,"modified_at":"2026-01-01T00:00:00Z","sync_seq":7,"is_deleted":false}}]"#
        );
        // (The AI chat row, with chat sync off, puts the page on the per-row path.)
        let (ns, sync_state, config, _dir, _requests) =
            replay_fixture(since, "[]".into(), "[]".into()).await;
        FAIL_NODE_CREATES.with(|f| {
            *f.borrow_mut() = Some((STUCK.to_string(), || {
                NodeServiceError::QueryFailed("trigger refused the row".into())
            }))
        });
        let mut live = LiveEdges::empty();
        live.order_cache = Arc::new(Mutex::new(EdgeCache::persistent(&sync_state).await));
        let (tx, _rx) = watch::channel(String::new());
        for attempt in 1..MAX_CONSECUTIVE_HALTS {
            let pending = run_reconnect_replay(
                &config,
                "jwt",
                &ns,
                &sync_state,
                CycleToken::mint(),
                &tx,
                &live,
            )
            .await
            .expect("the replay ran");
            assert!(pending.halted, "replay {attempt} halts in front of the row");
            assert!(
                ns.get_node(BEHIND).await.unwrap().is_none(),
                "nothing behind it applies"
            );
        }
        let pending = run_reconnect_replay(
            &config,
            "jwt",
            &ns,
            &sync_state,
            CycleToken::mint(),
            &tx,
            &live,
        )
        .await
        .expect("the replay ran");
        FAIL_NODE_CREATES.with(|f| *f.borrow_mut() = None);
        assert!(
            !pending.halted,
            "the replay that reaches the bound does not halt"
        );
        assert_eq!(
            pending.applied_up_to,
            Some(7),
            "the cursor passes both rows"
        );
        assert!(
            ns.get_node(BEHIND).await.unwrap().is_some(),
            "the row behind applies"
        );
        assert!(
            ns.get_node(STUCK).await.unwrap().is_none(),
            "the stuck row stays untouched"
        );
        assert_eq!(
            sync_state.lock().await.parked_row_count(),
            1,
            "and is set aside"
        );
    }

    /// The buffered link carries the sender's sibling order, and the siblings' orders
    /// are in the live cache: the replay places the note by them, not at the end.
    #[tokio::test]
    async fn a_replay_places_the_buffered_edge_by_the_live_sibling_orders() {
        let (ns, sync_state, config, _dir, _requests) =
            replay_fixture(child_row(), "[]".into(), "[]".into()).await;
        let live = LiveEdges::empty();
        super::super::apply::note_cloud_order(
            &live.order_cache,
            REPLAY_PARENT,
            REPLAY_SIBLING,
            2.0,
        )
        .await;
        super::super::apply::note_cloud_order(&live.order_cache, REPLAY_PARENT, REPLAY_CHILD, 1.0)
            .await;
        live.pending_edges
            .lock()
            .await
            .push(super::super::apply::PendingEdge::HasChild {
                child: REPLAY_CHILD.into(),
                parent: REPLAY_PARENT.into(),
                edge_at: None,
                order: None,
                exact: false,
            });

        let (tx, _rx) = watch::channel(String::new());
        run_reconnect_replay(
            &config,
            "jwt",
            &ns,
            &sync_state,
            CycleToken::mint(),
            &tx,
            &live,
        )
        .await;

        assert_eq!(
            children_of(&ns, REPLAY_PARENT).await,
            vec![REPLAY_CHILD.to_string(), REPLAY_SIBLING.to_string()],
            "order 1.0 comes before the sibling at 2.0"
        );
    }

    /// The edge reaches the device, its note does not: it lies below the node cursor
    /// and Realtime never brought it. The edge sweep buffers the edge; the same cycle
    /// fetches the note by id and attaches it, with no restart and no later cycle.
    #[tokio::test]
    async fn a_replay_fetches_the_node_a_buffered_edge_waits_for() {
        let (ns, sync_state, config, _dir, _requests) =
            replay_fixture("[]".into(), child_row(), parent_edge_row()).await;
        let live = LiveEdges::empty();

        let (tx, _rx) = watch::channel(String::new());
        run_reconnect_replay(
            &config,
            "jwt",
            &ns,
            &sync_state,
            CycleToken::mint(),
            &tx,
            &live,
        )
        .await;

        assert_eq!(
            children_of(&ns, REPLAY_PARENT).await,
            vec![REPLAY_SIBLING.to_string(), REPLAY_CHILD.to_string()]
        );
        assert!(live.pending_edges.lock().await.is_empty());
    }

    /// The edge replay reaches an edge whose child the cloud does not give this cycle (not
    /// readable yet, or late): the replay must not fail or drop the edge. It waits in the
    /// buffer with both ends, the edge cursor stays below it, and the edge attaches when
    /// the child lands afterwards.
    #[tokio::test]
    async fn a_replay_keeps_an_edge_whose_child_is_missing_and_attaches_it_when_it_lands() {
        let (ns, sync_state, config, _dir, _requests) =
            replay_fixture("[]".into(), "[]".into(), parent_edge_row()).await;
        let live = LiveEdges::empty();
        let (tx, _rx) = watch::channel(String::new());

        run_reconnect_replay(
            &config,
            "jwt",
            &ns,
            &sync_state,
            CycleToken::mint(),
            &tx,
            &live,
        )
        .await;

        assert_eq!(
            children_of(&ns, REPLAY_PARENT).await,
            vec![REPLAY_SIBLING.to_string()],
            "the child is not here, so the edge is not applied"
        );
        {
            let buf = live.pending_edges.lock().await;
            assert_eq!(buf.len(), 1, "the edge waits, it is not dropped");
            assert!(matches!(
                &buf[0],
                super::super::apply::PendingEdge::HasChild { child, parent, .. }
                    if child == REPLAY_CHILD && parent == REPLAY_PARENT
            ));
            assert_eq!(buf.dropped(), 0);
        }
        assert_ne!(
            sync_state.lock().await.last_rel_cursor(),
            Some(9),
            "the edge cursor does not pass an edge that has not applied"
        );

        // The child lands afterwards (the live stream): the waiting edge attaches.
        super::super::apply::apply_change(
            &ns,
            &live.pending_edges,
            &live.order_cache,
            child_upsert(),
        )
        .await
        .unwrap();
        assert_eq!(
            children_of(&ns, REPLAY_PARENT).await,
            vec![REPLAY_SIBLING.to_string(), REPLAY_CHILD.to_string()]
        );
        assert!(live.pending_edges.lock().await.is_empty());
    }

    fn child_upsert() -> RemoteApply {
        let nodes: Vec<nodespace_sync::pull::supabase::SupabaseNode> =
            serde_json::from_str(&child_row()).unwrap();
        RemoteApply::NodeUpsert {
            node: Box::new(nodes.into_iter().next().unwrap()),
        }
    }

    const TYPED_SRC: &str = "00000000-0000-4000-8000-0000000000e1";
    const TYPED_DST: &str = "00000000-0000-4000-8000-0000000000e2";

    fn typed_edge_rows() -> String {
        format!(
            r#"[{{"id":"{}","in_node":"{TYPED_SRC}","out_node":"{TYPED_DST}","relationship_type":"blocks","properties":{{"why":"x"}},"sync_seq":9,"created_at":"2026-01-01T00:00:00Z"}}]"#,
            nodespace_sync::push::supabase::edge_id(TYPED_SRC, TYPED_DST, "blocks")
        )
    }

    fn task_row(id: &str) -> String {
        format!(
            r#"[{{"id":"{id}","node_type":"task","content":"a task","properties":{{}},"version":1,"modified_at":"2026-01-01T00:00:00Z","sync_seq":5,"is_deleted":false}}]"#
        )
    }

    fn task_upsert(id: &str) -> RemoteApply {
        let nodes: Vec<nodespace_sync::pull::supabase::SupabaseNode> =
            serde_json::from_str(&task_row(id)).unwrap();
        RemoteApply::NodeUpsert {
            node: Box::new(nodes.into_iter().next().unwrap()),
        }
    }

    async fn make_task(ns: &Arc<NodeService>, id: &str) {
        ns.create_node(Node::new_with_id(
            id.into(),
            "task".into(),
            "a task".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
    }

    async fn blocks_edge_held(ns: &Arc<NodeService>) -> Option<serde_json::Value> {
        ns.get_related_nodes_with_edges(TYPED_SRC, "blocks", "out")
            .await
            .unwrap()
            .into_iter()
            .find(|(n, _)| n.id == TYPED_DST)
            .map(|(_, props)| props)
    }

    /// The edge replay reaches a typed edge (`blocks`) whose source or target this device
    /// does not hold and the cloud does not give this cycle. The replay must not fail, drop
    /// the edge or show it as refused: it waits in the buffer, the edge cursor stays below
    /// it, and it applies, with its properties, when the missing node lands afterwards.
    #[tokio::test]
    async fn a_replay_keeps_a_typed_edge_whose_end_is_missing_and_applies_it_when_it_lands() {
        for missing in [TYPED_DST, TYPED_SRC] {
            let (ns, sync_state, config, _dir, _requests) =
                replay_fixture("[]".into(), "[]".into(), typed_edge_rows()).await;
            let present = if missing == TYPED_DST {
                TYPED_SRC
            } else {
                TYPED_DST
            };
            make_task(&ns, present).await;
            let live = LiveEdges::empty();
            let (tx, _rx) = watch::channel(String::new());
            run_reconnect_replay(
                &config,
                "jwt",
                &ns,
                &sync_state,
                CycleToken::mint(),
                &tx,
                &live,
            )
            .await;

            assert!(blocks_edge_held(&ns).await.is_none(), "{missing}");
            {
                let buf = live.pending_edges.lock().await;
                assert_eq!(buf.len(), 1, "the edge waits, it is not dropped");
                assert!(matches!(
                    &buf[0],
                    super::super::apply::PendingEdge::Typed { in_node, out_node, kind, .. }
                        if in_node == TYPED_SRC && out_node == TYPED_DST && kind == "blocks"
                ));
                assert_eq!(buf.dropped(), 0);
            }
            {
                let st = sync_state.lock().await;
                assert_ne!(
                    st.last_rel_cursor(),
                    Some(9),
                    "the cursor does not pass an edge that has not applied"
                );
                assert!(st.status_notice().is_none(), "waiting is not a refusal");
            }

            // The missing end lands (the live stream): the waiting edge applies.
            super::super::apply::apply_change(
                &ns,
                &live.pending_edges,
                &live.order_cache,
                task_upsert(missing),
            )
            .await
            .unwrap();
            assert_eq!(
                blocks_edge_held(&ns).await,
                Some(serde_json::json!({ "why": "x" })),
                "{missing}"
            );
            assert!(live.pending_edges.lock().await.is_empty());

            // The next cycle finds it applied and releases the cursor.
            run_reconnect_replay(
                &config,
                "jwt",
                &ns,
                &sync_state,
                CycleToken::mint(),
                &tx,
                &live,
            )
            .await;
            assert_eq!(sync_state.lock().await.last_rel_cursor(), Some(9));
        }
    }

    /// The same edge when the cloud does give the missing end by id: the replay fetches it
    /// and the edge applies in the same cycle, releasing the cursor.
    #[tokio::test]
    async fn a_replay_fetches_the_end_a_buffered_typed_edge_waits_for() {
        let (ns, sync_state, config, _dir, requests) =
            replay_fixture("[]".into(), task_row(TYPED_DST), typed_edge_rows()).await;
        make_task(&ns, TYPED_SRC).await;
        sync_state.lock().await.set_rel_cursor(1);
        let live = LiveEdges::empty();
        let (tx, _rx) = watch::channel(String::new());
        run_reconnect_replay(
            &config,
            "jwt",
            &ns,
            &sync_state,
            CycleToken::mint(),
            &tx,
            &live,
        )
        .await;
        assert_eq!(requests.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(blocks_edge_held(&ns).await.is_some());
        assert!(live.pending_edges.lock().await.is_empty());
        assert_eq!(sync_state.lock().await.last_rel_cursor(), Some(9));
    }

    /// The buffer is memory only; what survives a restart is the held edge cursor. A new
    /// session (an empty buffer, the same state file) replays the row again, buffers it
    /// again and applies it when the end arrives.
    #[tokio::test]
    async fn a_typed_edge_waiting_for_its_end_is_rebuilt_by_the_replay_after_a_restart() {
        let (ns, sync_state, config, _dir, _requests) =
            replay_fixture("[]".into(), "[]".into(), typed_edge_rows()).await;
        make_task(&ns, TYPED_SRC).await;
        let (tx, _rx) = watch::channel(String::new());
        run_reconnect_replay(
            &config,
            "jwt",
            &ns,
            &sync_state,
            CycleToken::mint(),
            &tx,
            &LiveEdges::empty(),
        )
        .await;
        assert_ne!(sync_state.lock().await.last_rel_cursor(), Some(9));

        // Restart: the state is reloaded from its file, the buffer is gone, and the cloud
        // now gives the target.
        sync_state.lock().await.save().unwrap();
        let path = _dir.path().join("state.json");
        let sync_state = Arc::new(Mutex::new(SyncStateManager::load(path).unwrap()));
        let (cloud, _requests) =
            spawn_replay_cloud("[]".into(), task_row(TYPED_DST), typed_edge_rows()).await;
        let config = crate::cloud_sync::subtree_gate::test_support::test_config(cloud);
        let live = LiveEdges::empty();
        assert!(live.pending_edges.lock().await.is_empty());
        run_reconnect_replay(
            &config,
            "jwt",
            &ns,
            &sync_state,
            CycleToken::mint(),
            &tx,
            &live,
        )
        .await;
        assert!(blocks_edge_held(&ns).await.is_some());
        assert_eq!(sync_state.lock().await.last_rel_cursor(), Some(9));
    }

    /// An end that never arrives does not loop: every cycle re-reads the row but the buffer
    /// keeps the one entry, the node is asked for once (not every cycle), and nothing is
    /// written.
    #[tokio::test]
    async fn a_typed_edge_whose_end_never_arrives_is_buffered_once_and_the_end_asked_for_once() {
        let (ns, sync_state, config, _dir, requests) =
            replay_fixture("[]".into(), "[]".into(), typed_edge_rows()).await;
        make_task(&ns, TYPED_SRC).await;
        let live = LiveEdges::empty();
        let (tx, _rx) = watch::channel(String::new());
        for _ in 0..3 {
            run_reconnect_replay(
                &config,
                "jwt",
                &ns,
                &sync_state,
                CycleToken::mint(),
                &tx,
                &live,
            )
            .await;
        }
        assert_eq!(live.pending_edges.lock().await.len(), 1);
        assert_eq!(
            requests.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "an end the cloud did not give is not asked for every cycle"
        );
        assert!(blocks_edge_held(&ns).await.is_none());
    }

    /// A note deleted here whose delete has not reached the cloud yet, then named by a
    /// buffered link: the by-id fetch must not bring the cloud's live copy back.
    #[tokio::test]
    async fn a_replay_does_not_refetch_a_note_deleted_here_but_not_yet_pushed() {
        let (ns, sync_state, config, _dir, _requests) =
            replay_fixture("[]".into(), child_row(), parent_edge_row()).await;
        sync_state.lock().await.mark_pending_delete(REPLAY_CHILD);
        let live = LiveEdges::empty();
        let (tx, _rx) = watch::channel(String::new());
        run_reconnect_replay(
            &config,
            "jwt",
            &ns,
            &sync_state,
            CycleToken::mint(),
            &tx,
            &live,
        )
        .await;
        assert!(
            ns.get_node(REPLAY_CHILD).await.unwrap().is_none(),
            "the note stays deleted"
        );
    }

    /// The cursor replay itself: a page row for a note with an owed delete is not
    /// written, and the same row is written once nothing is owed.
    #[tokio::test]
    async fn the_cursor_replay_does_not_write_a_note_whose_delete_is_still_owed() {
        for owed in [true, false] {
            let (ns, sync_state, config, _dir, _requests) =
                replay_fixture(child_row(), "[]".into(), "[]".into()).await;
            if owed {
                sync_state.lock().await.mark_pending_delete(REPLAY_CHILD);
            }
            let (tx, _rx) = watch::channel(String::new());
            run_reconnect_replay(
                &config,
                "jwt",
                &ns,
                &sync_state,
                CycleToken::mint(),
                &tx,
                &LiveEdges::empty(),
            )
            .await;
            assert_eq!(
                ns.get_node(REPLAY_CHILD).await.unwrap().is_some(),
                !owed,
                "owed delete: {owed}"
            );
        }
    }

    /// A replay page flags every row before it writes the page. A page that halts on an
    /// earlier row never reaches a later one, which stays flagged although nothing of
    /// the cloud's was written: here the person's own unpushed edit of a pushed note.
    /// A removal before the next replay must still save that edit; the flag used to
    /// read as "the cloud holds this text" and the edit was wiped unsaved.
    #[tokio::test]
    async fn a_row_a_halted_page_never_wrote_keeps_the_persons_unsynced_edit() {
        const ROOT: &str = "00000000-0000-4000-8000-0000000008a1";
        const KID: &str = "00000000-0000-4000-8000-0000000008a2";
        const MINE: &str = "00000000-0000-4000-8000-0000000008a3";
        const CHAT: &str = "00000000-0000-4000-8000-0000000008a4";
        // The cloud deleted ROOT, still holds MINE as pushed, and holds an AI chat, which
        // puts the page on the per-row path while chat sync is off.
        let page = format!(
            r#"[{{"id":"{ROOT}","node_type":"text","content":"","properties":{{}},"version":4,"modified_at":"2026-01-01T00:00:00Z","sync_seq":5,"is_deleted":true}},
                {{"id":"{MINE}","node_type":"text","content":"my note, pushed","properties":{{}},"version":1,"modified_at":"2026-01-01T00:00:00Z","sync_seq":6,"is_deleted":false}},
                {{"id":"{CHAT}","node_type":"ai-chat","content":"a chat","properties":{{"agent":"a"}},"version":1,"modified_at":"2026-01-01T00:00:00Z","sync_seq":7,"is_deleted":false}}]"#
        );
        let (ns, sync_state, config, dir, _requests) =
            replay_fixture(page, "[]".into(), "[]".into()).await;
        for (id, content) in [(ROOT, "root text"), (KID, "kid text")] {
            ns.create_node(Node::new_with_id(
                id.into(),
                "text".into(),
                content.into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        }
        ns.create_parent_edge(KID, ROOT, InsertPosition::End)
            .await
            .unwrap();
        // MINE was pushed at local v1, then edited here and not pushed.
        ns.create_node(Node::new_with_id(
            MINE.into(),
            "text".into(),
            "my note, pushed".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        {
            let mut st = sync_state.lock().await;
            st.mark_synced(MINE, 1);
            st.confirm_local(MINE, 1);
            st.flush_node_marks().unwrap();
        }
        ns.update_node(
            MINE,
            1,
            nodespace_core::NodeUpdate {
                content: Some("my edit, never pushed".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        // ROOT's tombstone cannot journal KID's text (the journal cannot rotate onto a
        // non-empty `.1`), so the page halts on its first row.
        let broken = Arc::new(nodespace_sync::conflict_journal::ConflictJournal::at(
            dir.path().join("broken.jsonl"),
            1,
            nodespace_sync::conflict_journal::notice_channel(),
        ));
        std::fs::create_dir_all(broken.rotated_path().join("keep")).unwrap();

        let (tx, _rx) = watch::channel(String::new());
        let pending = super::super::apply::with_task_journal(
            broken,
            run_reconnect_replay(
                &config,
                "jwt",
                &ns,
                &sync_state,
                CycleToken::mint(),
                &tx,
                &LiveEdges::empty(),
            ),
        )
        .await;
        assert!(pending.is_some_and(|p| p.halted), "the page halted");
        assert!(ns.get_node(ROOT).await.unwrap().is_some(), "ROOT kept");
        assert_eq!(
            ns.get_node(MINE).await.unwrap().unwrap().content,
            "my edit, never pushed",
            "the page never wrote MINE"
        );
        assert!(
            sync_state
                .lock()
                .await
                .get_node_state(MINE)
                .unwrap()
                .incoming_from_cloud,
            "the halted page left MINE flagged"
        );

        let journal = Arc::new(nodespace_sync::conflict_journal::ConflictJournal::at(
            dir.path().join("journal.jsonl"),
            nodespace_sync::conflict_journal::ConflictJournal::DEFAULT_MAX_BYTES,
            nodespace_sync::conflict_journal::notice_channel(),
        ));
        super::super::status::wipe_workspace_data(&ns, &sync_state, &journal)
            .await
            .unwrap();

        assert!(ns.get_node(MINE).await.unwrap().is_none(), "wiped");
        let saved = journal.read_unsynced_notes();
        assert!(
            saved.iter().any(|n| n.content == "my edit, never pushed"),
            "the unsynced edit escaped the journal: {saved:?}"
        );
    }

    /// The gained-collection replay applies rows through `apply_gained_row`: a note
    /// with an owed delete is skipped there too, and a note re-created locally under
    /// the same id is not.
    #[tokio::test]
    async fn a_gained_row_for_a_note_with_an_owed_delete_is_skipped_unless_it_exists_again() {
        let (ns, sync_state, _config, _dir, _requests) =
            replay_fixture("[]".into(), "[]".into(), "[]".into()).await;
        sync_state.lock().await.mark_pending_delete(REPLAY_CHILD);
        let live = LiveEdges::empty();
        let change = child_upsert();
        assert!(
            apply_gained_row(
                &ns,
                &sync_state,
                &live.pending_edges,
                &live.order_cache,
                &change
            )
            .await
        );
        assert!(ns.get_node(REPLAY_CHILD).await.unwrap().is_none());

        ns.create_node(Node::new_with_id(
            REPLAY_CHILD.into(),
            "text".into(),
            "re-created".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        assert!(
            !local_delete_owed(&ns, &sync_state, &change).await,
            "a note that exists again is not skipped"
        );
    }

    /// A gained row whose content the local row already holds, at a lower version than the
    /// cloud's, writes nothing; the mark is made at the local version, so the person's
    /// next edit is still seen as unsynced and pushed.
    #[tokio::test]
    async fn a_gained_row_left_as_it_was_does_not_hide_the_next_local_edit() {
        let (ns, sync_state, _config, _dir, _requests) =
            replay_fixture("[]".into(), "[]".into(), "[]".into()).await;
        let mut node = Node::new_with_id(
            REPLAY_CHILD.into(),
            "text".into(),
            "same text".into(),
            serde_json::json!({}),
        );
        node.version = 1;
        ns.create_node(node).await.unwrap();
        let RemoteApply::NodeUpsert { node: mut row } = child_upsert() else {
            unreachable!()
        };
        row.content = "same text".into();
        row.version = 3;
        row.properties = serde_json::json!({ "text": {} });
        row.modified_at = "2099-01-01T00:00:00Z".parse().unwrap();
        let live = LiveEdges::empty();
        assert!(
            apply_gained_row(
                &ns,
                &sync_state,
                &live.pending_edges,
                &live.order_cache,
                &RemoteApply::NodeUpsert { node: row }
            )
            .await
        );
        assert_eq!(ns.get_node(REPLAY_CHILD).await.unwrap().unwrap().version, 1);

        ns.update_node(
            REPLAY_CHILD,
            1,
            nodespace_core::NodeUpdate {
                content: Some("typed after the replay".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let local = std::collections::HashMap::from([(REPLAY_CHILD.to_string(), 2u64)]);
        assert_eq!(
            sync_state.lock().await.find_unsynced_nodes(&local),
            vec![REPLAY_CHILD.to_string()],
            "the edit made after the replay is still owed to the cloud"
        );
    }

    fn parent_edge_row() -> String {
        format!(
            r#"[{{"id":"{}","in_node":"{REPLAY_PARENT}","out_node":"{REPLAY_CHILD}","relationship_type":"has_child","properties":{{"order":2.0}},"sync_seq":9,"created_at":"2026-01-01T00:00:00Z"}}]"#,
            nodespace_sync::push::supabase::edge_id(REPLAY_PARENT, REPLAY_CHILD, "has_child")
        )
    }

    /// A database that already holds its notes reaches the cold relationship sweep (a
    /// restore, a rebuild, a rebind with the data kept: the rel cursor is gone). The
    /// sibling is under the parent here, as the edge this device held from the cloud
    /// says, and a peer has since moved it under another note. The sweep must move it,
    /// not record the skipped edge as applied and move the cursor past it.
    #[tokio::test]
    async fn a_cold_sweep_moves_a_note_this_database_holds_under_its_cloud_parent() {
        const NEW_PARENT: &str = "00000000-0000-4000-8000-0000000000d4";
        let edges = format!(
            r#"[{{"id":"{}","in_node":"{NEW_PARENT}","out_node":"{REPLAY_SIBLING}","relationship_type":"has_child","properties":{{"order":1.0}},"sync_seq":9,"created_at":"2099-01-01T00:00:00Z"}}]"#,
            nodespace_sync::push::supabase::edge_id(NEW_PARENT, REPLAY_SIBLING, "has_child")
        );
        let (ns, sync_state, config, _dir, _requests) =
            replay_fixture("[]".into(), "[]".into(), edges).await;
        ns.create_node(Node::new_with_id(
            NEW_PARENT.into(),
            "text".into(),
            "new parent".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        sync_state.lock().await.record_edge_endpoints(
            &nodespace_sync::push::supabase::edge_id(REPLAY_PARENT, REPLAY_SIBLING, "has_child"),
            REPLAY_PARENT,
            REPLAY_SIBLING,
        );
        assert_eq!(
            sync_state.lock().await.last_rel_cursor(),
            None,
            "a cold sweep"
        );

        let (tx, _rx) = watch::channel(String::new());
        run_reconnect_replay(
            &config,
            "jwt",
            &ns,
            &sync_state,
            CycleToken::mint(),
            &tx,
            &LiveEdges::empty(),
        )
        .await;

        assert_eq!(
            children_of(&ns, NEW_PARENT).await,
            vec![REPLAY_SIBLING.to_string()],
            "the note is under its cloud parent"
        );
        assert!(children_of(&ns, REPLAY_PARENT).await.is_empty());
        assert_eq!(sync_state.lock().await.last_rel_cursor(), Some(9));
    }

    /// A log writer for the tests below that read what the catch-up said.
    #[derive(Clone, Default)]
    struct LogBuf(Arc<std::sync::Mutex<Vec<u8>>>);
    impl std::io::Write for LogBuf {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogBuf {
        type Writer = LogBuf;
        fn make_writer(&'a self) -> LogBuf {
            self.clone()
        }
    }
    impl LogBuf {
        fn capture(&self) -> tracing::subscriber::DefaultGuard {
            crate::test_log::keep_every_callsite_enabled();
            tracing::subscriber::set_default(
                tracing_subscriber::fmt()
                    .with_writer(self.clone())
                    .with_ansi(false)
                    .with_max_level(tracing::Level::INFO)
                    .finish(),
            )
        }
        fn text(&self) -> String {
            String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
        }
    }

    /// The sequence behind the cold sweep's foreign-key failure on a real device: a row core
    /// refuses for what it carries (there, a field the type does not declare, refused as an
    /// invalid update) halted the node replay at every cycle, so the notes behind it never
    /// landed, and the cold relationship sweep, which runs after a halted replay too, named
    /// them. The refused row is set aside now: the note behind it lands, the replay does not
    /// halt, and the cold sweep finds both nodes of every link it carries.
    #[tokio::test]
    async fn a_row_core_refuses_does_not_keep_the_notes_behind_it_from_the_cold_sweep() {
        const REFUSED: &str = "00000000-0000-4000-8000-0000000009b1";
        let since = format!(
            r#"[{{"id":"{REFUSED}","node_type":"task","content":"refused","properties":{{"task":{{"status":"not-a-status"}}}},"version":1,"modified_at":"2026-01-01T00:00:00Z","sync_seq":4,"is_deleted":false}},
                {{"id":"{REPLAY_CHILD}","node_type":"text","content":"behind","properties":{{}},"version":1,"modified_at":"2026-01-01T00:00:00Z","sync_seq":5,"is_deleted":false}}]"#
        );
        let (ns, sync_state, config, _dir, _requests) =
            replay_fixture(since, "[]".into(), parent_edge_row()).await;
        let mut live = LiveEdges::empty();
        live.order_cache = Arc::new(Mutex::new(EdgeCache::persistent(&sync_state).await));
        let logs = LogBuf::default();
        let _guard = logs.capture();

        let (tx, _rx) = watch::channel(String::new());
        let pending = run_reconnect_replay(
            &config,
            "jwt",
            &ns,
            &sync_state,
            CycleToken::mint(),
            &tx,
            &live,
        )
        .await
        .expect("the replay ran");

        assert!(!pending.halted, "the refused row does not halt the replay");
        assert_eq!(
            pending.applied_up_to,
            Some(5),
            "the cursor passes both rows"
        );
        assert_eq!(sync_state.lock().await.parked_row_count(), 1);
        assert_eq!(
            children_of(&ns, REPLAY_PARENT).await,
            vec![REPLAY_SIBLING.to_string(), REPLAY_CHILD.to_string()],
            "the link to the note behind the refused row applies"
        );
        assert_eq!(
            sync_state.lock().await.last_rel_cursor(),
            Some(9),
            "the cold sweep applied every link on the fast path"
        );
        let text = logs.text();
        assert!(!text.contains("bulk has_child failed"), "{text}");
        assert!(!text.contains("buffered until it lands"), "{text}");
    }

    /// A replay that halts in front of a row (a busy store: a few tries are allowed before it
    /// is set aside) still runs the cold relationship sweep, and a link to a note behind the
    /// halted row names a node this device does not hold. The sweep no longer fails on the
    /// foreign key for it: the other links land in bulk, this one waits, the note is fetched
    /// by id and the link attaches, and then the cursor passes the batch.
    #[tokio::test]
    async fn a_halted_replay_leaves_no_foreign_key_failure_in_the_cold_sweep() {
        use crate::cloud_sync::apply::FAIL_NODE_CREATES;
        const STUCK: &str = "00000000-0000-4000-8000-0000000009c1";
        const HERE: &str = "00000000-0000-4000-8000-0000000009c2";
        // The AI chat row (chat sync off) puts the page on the per-row path, where the
        // injected failure is consulted.
        let since = format!(
            r#"[{{"id":"{STUCK}","node_type":"text","content":"stuck","properties":{{}},"version":1,"modified_at":"2026-01-01T00:00:00Z","sync_seq":4,"is_deleted":false}},
                {{"id":"{REPLAY_CHILD}","node_type":"text","content":"behind","properties":{{}},"version":1,"modified_at":"2026-01-01T00:00:00Z","sync_seq":5,"is_deleted":false}},
                {{"id":"00000000-0000-4000-8000-0000000009c3","node_type":"ai-chat","content":"a chat","properties":{{"agent":"a"}},"version":1,"modified_at":"2026-01-01T00:00:00Z","sync_seq":6,"is_deleted":false}}]"#
        );
        let edges = format!(
            r#"[{{"id":"{}","in_node":"{REPLAY_PARENT}","out_node":"{HERE}","relationship_type":"has_child","properties":{{"order":1.0}},"sync_seq":8,"created_at":"2026-01-01T00:00:00Z"}},
                {{"id":"{}","in_node":"{REPLAY_PARENT}","out_node":"{REPLAY_CHILD}","relationship_type":"has_child","properties":{{"order":2.0}},"sync_seq":9,"created_at":"2026-01-01T00:00:00Z"}}]"#,
            nodespace_sync::push::supabase::edge_id(REPLAY_PARENT, HERE, "has_child"),
            nodespace_sync::push::supabase::edge_id(REPLAY_PARENT, REPLAY_CHILD, "has_child")
        );
        let (ns, sync_state, config, _dir, _requests) =
            replay_fixture(since, child_row(), edges).await;
        ns.create_node(Node::new_with_id(
            HERE.into(),
            "text".into(),
            "here".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        FAIL_NODE_CREATES.with(|f| {
            *f.borrow_mut() = Some((STUCK.to_string(), || {
                NodeServiceError::QueryFailed("database is locked".into())
            }))
        });
        let mut live = LiveEdges::empty();
        live.order_cache = Arc::new(Mutex::new(EdgeCache::persistent(&sync_state).await));
        let logs = LogBuf::default();
        let _guard = logs.capture();

        let (tx, _rx) = watch::channel(String::new());
        let pending = run_reconnect_replay(
            &config,
            "jwt",
            &ns,
            &sync_state,
            CycleToken::mint(),
            &tx,
            &live,
        )
        .await
        .expect("the replay ran");
        FAIL_NODE_CREATES.with(|f| *f.borrow_mut() = None);

        assert!(pending.halted, "the replay halts in front of the stuck row");
        let text = logs.text();
        assert!(
            !text.contains("bulk has_child failed"),
            "no foreign-key failure: {text}"
        );
        assert!(
            text.contains("buffered until it lands") && text.contains(REPLAY_CHILD),
            "the link waiting for the note is named: {text}"
        );
        assert_eq!(
            sync_state.lock().await.last_rel_cursor(),
            Some(9),
            "the waiting link attached in this cycle, so the cursor passes the batch"
        );
        assert_eq!(
            children_of(&ns, REPLAY_PARENT).await,
            vec![
                REPLAY_SIBLING.to_string(),
                HERE.to_string(),
                REPLAY_CHILD.to_string()
            ],
            "the link landed in bulk, and the waiting one attached once its note was fetched"
        );
    }

    /// A note the cloud does not give this person (deleted, or not theirs to read)
    /// is asked for once: its edge stays buffered, and the next cycles do not repeat
    /// the fetch for it.
    #[tokio::test]
    async fn a_replay_does_not_ask_again_for_a_node_the_cloud_did_not_give() {
        let (ns, sync_state, config, _dir, requests) =
            replay_fixture("[]".into(), "[]".into(), parent_edge_row()).await;
        sync_state.lock().await.set_rel_cursor(1);
        let live = LiveEdges::empty();
        let (tx, _rx) = watch::channel(String::new());
        for _ in 0..3 {
            run_reconnect_replay(
                &config,
                "jwt",
                &ns,
                &sync_state,
                CycleToken::mint(),
                &tx,
                &live,
            )
            .await;
        }

        assert!(ns.get_node(REPLAY_CHILD).await.unwrap().is_none());
        assert_eq!(
            requests.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "one fetch for the id, not one per cycle"
        );
        assert_eq!(
            live.pending_edges.lock().await.len(),
            1,
            "the link is held once, however many cycles pulled it"
        );
        assert_eq!(
            sync_state.lock().await.last_rel_cursor(),
            Some(8),
            "the edge is still waiting for its node: the cursor stays just below it"
        );
    }

    /// A cloud mock that answers the edge replay by `sync_seq`, as the workspace does: the
    /// probe gets the highest edge, a window `(gt, lte]` only the edges inside it. A node
    /// fetch by id gets `by_id_rows`, the cursor node replay nothing. It records the lower
    /// bound of every edge window asked for and counts the fetches by id.
    struct SeqCloud {
        url: String,
        by_id_requests: Arc<std::sync::atomic::AtomicUsize>,
        edge_window_starts: Arc<std::sync::Mutex<Vec<u64>>>,
        edges: Arc<std::sync::Mutex<Vec<(u64, String)>>>,
        fail_edges_by_id: Arc<std::sync::atomic::AtomicBool>,
    }

    impl SeqCloud {
        fn by_id_requests(&self) -> usize {
            self.by_id_requests
                .load(std::sync::atomic::Ordering::SeqCst)
        }

        /// The lower bounds of the edge windows asked for since the last call.
        fn take_edge_window_starts(&self) -> Vec<u64> {
            std::mem::take(&mut *self.edge_window_starts.lock().unwrap())
        }

        /// The workspace deletes the edge at `seq` (a hard delete: it is simply gone).
        fn delete_edge(&self, seq: u64) {
            self.edges.lock().unwrap().retain(|(s, _)| *s != seq);
        }

        /// The workspace commits a new edge `row` at `seq`.
        fn add_edge(&self, seq: u64, row: String) {
            self.edges.lock().unwrap().push((seq, row));
        }

        /// The workspace's edge at `seq` becomes `row`.
        fn replace_edge(&self, seq: u64, row: String) {
            for (s, r) in self.edges.lock().unwrap().iter_mut() {
                if *s == seq {
                    *r = row.clone();
                }
            }
        }

        /// Make a read of edges by id fail (`true`) or answer (`false`).
        fn fail_edges_by_id(&self, fail: bool) {
            self.fail_edges_by_id
                .store(fail, std::sync::atomic::Ordering::SeqCst);
        }
    }

    async fn spawn_seq_cloud(by_id_rows: String, edges: Vec<(u64, String)>) -> SeqCloud {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let by_id_requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let edge_window_starts = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (counter, starts) = (by_id_requests.clone(), edge_window_starts.clone());
        let edges = Arc::new(std::sync::Mutex::new(edges));
        let fail_edges_by_id = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (shared_edges, shared_fail) = (edges.clone(), fail_edges_by_id.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let by_id_rows = by_id_rows.clone();
                let edges = shared_edges.lock().unwrap().clone();
                let fail = shared_fail.load(std::sync::atomic::Ordering::SeqCst);
                let (counter, starts) = (counter.clone(), starts.clone());
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let head = String::from_utf8_lossy(&buf[..n]).to_string();
                    let first = head.lines().next().unwrap_or("").to_string();
                    let bound = |op: &str| -> Option<u64> {
                        let at = first.find(&format!("sync_seq={op}."))? + op.len() + 10;
                        let digits: String = first[at..]
                            .chars()
                            .take_while(char::is_ascii_digit)
                            .collect();
                        digits.parse().ok()
                    };
                    let mut status = "200 OK";
                    let body = if first.contains("/rest/v1/relationships")
                        && first.contains("id=in.")
                    {
                        // Edges read by id: those whose id the request names.
                        if fail {
                            status = "503 Service Unavailable";
                            "{}".to_string()
                        } else {
                            let rows: Vec<String> = edges
                                .iter()
                                .filter(|(_, row)| {
                                    let v: serde_json::Value = serde_json::from_str(row).unwrap();
                                    first.contains(v["id"].as_str().unwrap())
                                })
                                .map(|(_, row)| row.clone())
                                .collect();
                            format!("[{}]", rows.join(","))
                        }
                    } else if first.contains("/rest/v1/nodes") {
                        if first.contains("id=in.") {
                            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            by_id_rows
                        } else {
                            "[]".to_string()
                        }
                    } else if first.contains("/rest/v1/relationships") {
                        let rows: Vec<&String> = match (bound("gt"), bound("lte")) {
                            (Some(lo), Some(hi)) => {
                                starts.lock().unwrap().push(lo);
                                edges
                                    .iter()
                                    .filter(|(seq, _)| *seq > lo && *seq <= hi)
                                    .map(|(_, row)| row)
                                    .collect()
                            }
                            // The probe for the highest edge.
                            _ => edges
                                .iter()
                                .max_by_key(|(seq, _)| *seq)
                                .map(|(_, row)| row)
                                .into_iter()
                                .collect(),
                        };
                        format!(
                            "[{}]",
                            rows.into_iter().cloned().collect::<Vec<_>>().join(",")
                        )
                    } else {
                        "[]".to_string()
                    };
                    // Dated as a cloud dates its answers, with this machine's clock.
                    let date = chrono::Utc::now().format("%a, %d %b %Y %H:%M:%S GMT");
                    let resp = format!(
                        "HTTP/1.1 {status}\r\nDate: {date}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        SeqCloud {
            url: format!("http://{addr}"),
            by_id_requests,
            edge_window_starts,
            edges,
            fail_edges_by_id,
        }
    }

    const TYPED_OTHER: &str = "00000000-0000-4000-8000-0000000000e3";

    /// One cloud edge row of `kind` from `in_node` to `out_node` at `seq`.
    fn edge_row(in_node: &str, out_node: &str, kind: &str, properties: &str, seq: u64) -> String {
        format!(
            r#"{{"id":"{}","in_node":"{in_node}","out_node":"{out_node}","relationship_type":"{kind}","properties":{properties},"sync_seq":{seq},"created_at":"2026-01-01T00:00:00Z"}}"#,
            nodespace_sync::push::supabase::edge_id(in_node, out_node, kind)
        )
    }

    /// The cloud row of a node the workspace deleted.
    fn tombstone_row(id: &str, node_type: &str) -> String {
        format!(
            r#"[{{"id":"{id}","node_type":"{node_type}","content":"","properties":{{}},"version":2,"modified_at":"2026-01-01T00:00:00Z","sync_seq":3,"is_deleted":true}}]"#
        )
    }

    async fn run_cycle(
        config: &SyncConfig,
        ns: &Arc<NodeService>,
        sync_state: &Arc<Mutex<SyncStateManager>>,
        live: &LiveEdges,
    ) {
        let (tx, _rx) = watch::channel(String::new());
        run_reconnect_replay(config, "jwt", ns, sync_state, CycleToken::mint(), &tx, live).await;
    }

    /// The lowest edge in the workspace points at a task the workspace deleted: it can
    /// never attach. The catch-up settles it once the node comes back deleted, and the edge
    /// cursor passes the whole batch, so the next catch-up reads only the overlap window
    /// below the cursor instead of every edge again, and does not ask for the node again.
    #[tokio::test]
    async fn an_edge_into_a_node_the_cloud_deleted_does_not_hold_the_edge_cursor() {
        let cloud = spawn_seq_cloud(
            tombstone_row(TYPED_DST, "task"),
            vec![
                (5000, edge_row(TYPED_SRC, TYPED_DST, "blocks", "{}", 5000)),
                (9000, edge_row(TYPED_SRC, TYPED_OTHER, "blocks", "{}", 9000)),
            ],
        )
        .await;
        let (ns, sync_state, config, _dir) = replay_fixture_on(cloud.url.clone()).await;
        make_task(&ns, TYPED_SRC).await;
        make_task(&ns, TYPED_OTHER).await;
        let live = LiveEdges::empty();
        assert_eq!(sync_state.lock().await.last_rel_cursor(), None);

        run_cycle(&config, &ns, &sync_state, &live).await;

        assert_eq!(
            sync_state.lock().await.last_rel_cursor(),
            Some(9000),
            "the edge into the deleted node is settled: the cursor passes the batch"
        );
        assert!(
            live.pending_edges.lock().await.is_empty(),
            "nothing waits for it"
        );
        assert!(
            blocks_edge_held(&ns).await.is_none(),
            "the edge is not applied"
        );
        assert!(ns.get_node(TYPED_DST).await.unwrap().is_none());
        assert_eq!(cloud.by_id_requests(), 1);
        assert_eq!(cloud.take_edge_window_starts().first(), Some(&0));

        // No cloud changes: the next two catch-ups read only the overlap window.
        for _ in 0..2 {
            run_cycle(&config, &ns, &sync_state, &live).await;
            let starts = cloud.take_edge_window_starts();
            assert!(
                !starts.is_empty()
                    && starts
                        .iter()
                        .all(|lo| *lo >= 9000 - nodespace_sync::pull::replay::OVERLAP),
                "edge windows read below the overlap window: {starts:?}"
            );
            assert_eq!(sync_state.lock().await.last_rel_cursor(), Some(9000));
        }
        assert_eq!(
            cloud.by_id_requests(),
            1,
            "the deleted node is not asked for again"
        );
    }

    /// A wait for the overlap below `cursor` that began `ago` seconds before now.
    fn overlap_waiting_since(cursor: u64, ago: i64) -> OverlapState {
        OverlapState {
            settled_through: None,
            waiting: Some(nodespace_sync::pull::replay::OverlapWait {
                cursor,
                since: chrono::Utc::now().timestamp() - ago,
            }),
        }
    }

    /// A quiet device: its edges are all here and nothing new comes. Once a catch-up has
    /// read the overlap below the edge cursor the settle time after the device knew the
    /// cursor, the rows below it are final, that is kept with the cursor, and every later
    /// catch-up reads the position of the table and no edge.
    #[tokio::test]
    async fn a_quiet_device_reads_no_edge_once_the_overlap_below_its_cursor_has_settled() {
        let cloud = spawn_seq_cloud(
            "[]".into(),
            vec![
                (8500, edge_row(TYPED_SRC, TYPED_OTHER, "blocks", "{}", 8500)),
                (9000, edge_row(TYPED_OTHER, TYPED_SRC, "blocks", "{}", 9000)),
            ],
        )
        .await;
        let (ns, sync_state, config, _dir) = replay_fixture_on(cloud.url.clone()).await;
        make_task(&ns, TYPED_SRC).await;
        make_task(&ns, TYPED_OTHER).await;
        let live = LiveEdges::empty();

        run_cycle(&config, &ns, &sync_state, &live).await;
        assert_eq!(sync_state.lock().await.last_rel_cursor(), Some(9000));
        assert_eq!(cloud.take_edge_window_starts().first(), Some(&0));
        let waiting = sync_state.lock().await.rel_overlap();
        assert_eq!(
            waiting.waiting.map(|w| w.cursor),
            Some(9000),
            "the cursor waits to settle: {waiting:?}"
        );
        assert_eq!(waiting.settled_through, None);

        // The next catch-up comes the settle time later: it reads the overlap once more.
        sync_state
            .lock()
            .await
            .keep_rel_overlap(overlap_waiting_since(
                9000,
                nodespace_sync::pull::replay::OVERLAP_SETTLE_SECS + 5,
            ));
        run_cycle(&config, &ns, &sync_state, &live).await;
        let starts = cloud.take_edge_window_starts();
        assert!(
            !starts.is_empty()
                && starts
                    .iter()
                    .all(|lo| *lo >= 9000 - nodespace_sync::pull::replay::OVERLAP),
            "the settling read covers the overlap: {starts:?}"
        );
        assert_eq!(
            sync_state.lock().await.rel_overlap(),
            OverlapState {
                settled_through: Some(9000),
                waiting: None
            }
        );

        // From now on nothing new means no edge read at all.
        for _ in 0..3 {
            run_cycle(&config, &ns, &sync_state, &live).await;
            assert_eq!(
                cloud.take_edge_window_starts(),
                Vec::<u64>::new(),
                "only the position is read"
            );
            assert_eq!(sync_state.lock().await.last_rel_cursor(), Some(9000));
        }

        // A late edge committing now below the cursor would have taken its number before the
        // cursor's top edge, more than the settle time ago: no transaction is open that long.
        // A new edge above the cursor is read from the cursor up.
        cloud.add_edge(9100, edge_row(TYPED_SRC, TYPED_DST, "blocks", "{}", 9100));
        run_cycle(&config, &ns, &sync_state, &live).await;
        assert_eq!(cloud.take_edge_window_starts(), vec![9000]);
    }

    /// An edge in the overlap below the cursor that waits for its node keeps the overlap from
    /// settling, however long the device has known the cursor: the rows below it are read
    /// again until every one of them applied or is kept. The sweep's log line names the
    /// cursor as stored, not the sweep's own lower advance.
    #[tokio::test]
    async fn an_edge_waiting_in_the_overlap_keeps_it_from_settling_and_the_log_names_the_stored_cursor(
    ) {
        let cloud = spawn_seq_cloud(
            "[]".into(),
            vec![
                (8500, edge_row(TYPED_SRC, TYPED_DST, "blocks", "{}", 8500)),
                (9000, edge_row(TYPED_SRC, TYPED_OTHER, "blocks", "{}", 9000)),
            ],
        )
        .await;
        let (ns, sync_state, config, _dir) = replay_fixture_on(cloud.url.clone()).await;
        make_task(&ns, TYPED_SRC).await;
        make_task(&ns, TYPED_OTHER).await;
        let old = overlap_waiting_since(9000, 3600);
        {
            let mut st = sync_state.lock().await;
            st.set_rel_cursor(9000);
            st.keep_rel_overlap(old);
        }
        let live = LiveEdges::empty();
        let logs = LogBuf::default();
        let _guard = logs.capture();

        run_cycle(&config, &ns, &sync_state, &live).await;

        assert_eq!(live.pending_edges.lock().await.len(), 1, "the edge waits");
        assert_eq!(
            sync_state.lock().await.rel_overlap(),
            old,
            "not settled while an edge below the cursor waits"
        );
        let text = logs.text();
        let sweep: Vec<&str> = text
            .lines()
            .filter(|l| l.contains("relationship reconciliation sweep"))
            .collect();
        assert_eq!(sweep.len(), 1, "{text}");
        assert!(
            sweep[0].contains("rel_cursor=Some(9000)") && sweep[0].contains("had_gap=true"),
            "the stored cursor: {}",
            sweep[0]
        );

        // The next catch-up reads the overlap again.
        run_cycle(&config, &ns, &sync_state, &live).await;
        assert!(cloud.take_edge_window_starts().iter().any(|lo| *lo <= 8500));
    }

    /// The edge into the deleted node lies inside the overlap window, so every catch-up
    /// re-reads it. It is settled each time without asking the cloud for the node again
    /// and without holding the cursor.
    #[tokio::test]
    async fn a_deleted_node_named_by_an_edge_in_the_overlap_window_is_asked_for_once() {
        let cloud = spawn_seq_cloud(
            tombstone_row(TYPED_DST, "task"),
            vec![
                (8500, edge_row(TYPED_SRC, TYPED_DST, "blocks", "{}", 8500)),
                (9000, edge_row(TYPED_SRC, TYPED_OTHER, "blocks", "{}", 9000)),
            ],
        )
        .await;
        let (ns, sync_state, config, _dir) = replay_fixture_on(cloud.url.clone()).await;
        make_task(&ns, TYPED_SRC).await;
        make_task(&ns, TYPED_OTHER).await;
        let live = LiveEdges::empty();

        for _ in 0..3 {
            run_cycle(&config, &ns, &sync_state, &live).await;
            assert_eq!(sync_state.lock().await.last_rel_cursor(), Some(9000));
            assert!(live.pending_edges.lock().await.is_empty());
        }
        assert_eq!(
            cloud.by_id_requests(),
            1,
            "one fetch for the deleted node, not one per cycle"
        );
        assert!(blocks_edge_held(&ns).await.is_none());
    }

    /// A note this device dropped after a conflict (the workspace's delete won over an edit
    /// made here) is named by the lowest parent link of a from-scratch edge sweep. The sweep
    /// settles that link once the note comes back deleted, and the cursor passes the batch.
    #[tokio::test]
    async fn an_edge_into_a_note_dropped_after_a_conflict_does_not_hold_the_edge_cursor() {
        const NEW_CHILD: &str = "00000000-0000-4000-8000-0000000000d4";
        let cloud = spawn_seq_cloud(
            tombstone_row(REPLAY_CHILD, "text"),
            vec![
                (
                    5000,
                    edge_row(
                        REPLAY_PARENT,
                        REPLAY_CHILD,
                        "has_child",
                        r#"{"order":2.0}"#,
                        5000,
                    ),
                ),
                (
                    9000,
                    edge_row(
                        REPLAY_PARENT,
                        NEW_CHILD,
                        "has_child",
                        r#"{"order":3.0}"#,
                        9000,
                    ),
                ),
            ],
        )
        .await;
        let (ns, sync_state, config, _dir) = replay_fixture_on(cloud.url.clone()).await;
        for (id, content) in [(REPLAY_CHILD, "edited here"), (NEW_CHILD, "new child")] {
            ns.create_node(Node::new_with_id(
                id.into(),
                "text".into(),
                content.into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        }
        // The conflict drop: the edit is journaled and the note removed here.
        let child = ns.get_node(REPLAY_CHILD).await.unwrap().unwrap();
        let journaled: nodespace_sync::conflict_handling::Journaled =
            [(REPLAY_CHILD.to_string(), child.version)]
                .into_iter()
                .collect();
        assert_eq!(
            drop_journaled_subtree(
                &ns,
                REPLAY_CHILD,
                &journaled,
                None,
                Some(child.version),
                None,
                true
            )
            .await,
            JournaledDrop::Dropped
        );
        assert!(ns.get_node(REPLAY_CHILD).await.unwrap().is_none());
        let live = LiveEdges::empty();

        run_cycle(&config, &ns, &sync_state, &live).await;

        assert_eq!(
            children_of(&ns, REPLAY_PARENT).await,
            vec![REPLAY_SIBLING.to_string(), NEW_CHILD.to_string()]
        );
        assert!(
            ns.get_node(REPLAY_CHILD).await.unwrap().is_none(),
            "the dropped note stays gone"
        );
        assert!(live.pending_edges.lock().await.is_empty());
        assert_eq!(sync_state.lock().await.last_rel_cursor(), Some(9000));

        run_cycle(&config, &ns, &sync_state, &live).await;
        assert_eq!(cloud.by_id_requests(), 1);
        assert!(cloud
            .take_edge_window_starts()
            .last()
            .is_some_and(|lo| *lo >= 9000 - nodespace_sync::pull::replay::OVERLAP));
    }

    /// How many catch-ups an edge waiting for its node may hold the edge cursor.
    const BOUND: u32 = MAX_CATCH_UP_RETRIES;

    fn cursor_below(cursor: Option<u64>, seq: u64) -> bool {
        cursor.is_none_or(|c| c < seq)
    }

    /// The lowest edge in the workspace points at a task the cloud never gives this
    /// device. It holds the edge cursor for a bounded number of catch-ups, then stops: the
    /// cursor passes the batch, later catch-ups read only the overlap window, the edge is
    /// still waiting, the daemon says so once, the status text shows it as not applied, and
    /// the edge applies, with its properties, when the task lands (and leaves the text).
    /// Run from scratch (batched sweep) and from a cursor (per-row sweep).
    #[tokio::test]
    async fn an_edge_whose_node_never_arrives_stops_holding_the_edge_cursor() {
        for start in [None, Some(1)] {
            let cloud = spawn_seq_cloud(
                "[]".into(),
                vec![
                    (
                        5000,
                        edge_row(TYPED_SRC, TYPED_DST, "blocks", r#"{"why":"x"}"#, 5000),
                    ),
                    (9000, edge_row(TYPED_SRC, TYPED_OTHER, "blocks", "{}", 9000)),
                ],
            )
            .await;
            let (ns, sync_state, config, _dir) = replay_fixture_on(cloud.url.clone()).await;
            make_task(&ns, TYPED_SRC).await;
            make_task(&ns, TYPED_OTHER).await;
            if let Some(c) = start {
                sync_state.lock().await.set_rel_cursor(c);
            }
            let live = LiveEdges::empty();
            let logs = LogBuf::default();
            let _guard = logs.capture();

            for cycle in 1..BOUND {
                run_cycle(&config, &ns, &sync_state, &live).await;
                assert!(
                    cursor_below(sync_state.lock().await.last_rel_cursor(), 5000),
                    "{start:?}: catch-up {cycle}: the waiting edge still holds the cursor"
                );
                assert!(
                    sync_state.lock().await.status_notice().is_none(),
                    "{start:?}: catch-up {cycle}: nothing shown while it holds the cursor"
                );
            }
            run_cycle(&config, &ns, &sync_state, &live).await;
            assert_eq!(
                sync_state.lock().await.last_rel_cursor(),
                Some(9000),
                "{start:?}: after the bound the cursor passes the waiting edge"
            );
            assert_eq!(live.pending_edges.lock().await.len(), 1, "still waiting");
            assert!(blocks_edge_held(&ns).await.is_none());
            let notice = sync_state.lock().await.status_notice();
            assert!(
                notice.as_deref().is_some_and(|n| n
                    .starts_with("1 relationship(s) between items are not applied")
                    && n.contains("(blocks)")),
                "{start:?}: shown as not applied: {notice:?}"
            );

            cloud.take_edge_window_starts();
            for _ in 0..3 {
                run_cycle(&config, &ns, &sync_state, &live).await;
                let starts = cloud.take_edge_window_starts();
                assert!(
                    !starts.is_empty()
                        && starts
                            .iter()
                            .all(|lo| *lo >= 9000 - nodespace_sync::pull::replay::OVERLAP),
                    "{start:?}: edge windows read below the overlap window: {starts:?}"
                );
                assert_eq!(sync_state.lock().await.last_rel_cursor(), Some(9000));
            }
            let text = logs.text();
            let released: Vec<&str> = text
                .lines()
                .filter(|l| l.contains("no longer holds the relationship cursor"))
                .collect();
            assert_eq!(released.len(), 1, "{start:?}: logged once: {text}");
            assert!(
                released[0].contains(TYPED_DST),
                "names the edge: {}",
                released[0]
            );

            // The task lands: the waiting edge applies.
            apply_change(
                &ns,
                &live.pending_edges,
                &live.order_cache,
                task_upsert(TYPED_DST),
            )
            .await
            .unwrap();
            assert_eq!(
                blocks_edge_held(&ns).await,
                Some(serde_json::json!({"why":"x"})),
                "{start:?}: applied with its properties"
            );
            run_cycle(&config, &ns, &sync_state, &live).await;
            assert!(
                sync_state.lock().await.waiting_edges().is_empty(),
                "{start:?}: an applied edge is no longer kept as waiting"
            );
            assert!(
                sync_state.lock().await.status_notice().is_none(),
                "{start:?}: an applied edge is no longer shown"
            );
        }
    }

    /// The edges of the restart tests: a `blocks` edge into a task the cloud never gives,
    /// at 5000, and one that applies, at 9000.
    async fn waiting_edge_cloud(props: &str) -> SeqCloud {
        spawn_seq_cloud(
            "[]".into(),
            vec![
                (5000, edge_row(TYPED_SRC, TYPED_DST, "blocks", props, 5000)),
                (9000, edge_row(TYPED_SRC, TYPED_OTHER, "blocks", "{}", 9000)),
            ],
        )
        .await
    }

    /// Run catch-ups until the edge into the missing task no longer holds the cursor, save
    /// the state and "restart": the state is read again and the buffer starts empty.
    async fn wait_out_then_restart(
        cloud: &SeqCloud,
    ) -> (
        Arc<NodeService>,
        Arc<Mutex<SyncStateManager>>,
        SyncConfig,
        tempfile::TempDir,
        LiveEdges,
    ) {
        let (ns, sync_state, config, dir) = replay_fixture_on(cloud.url.clone()).await;
        make_task(&ns, TYPED_SRC).await;
        make_task(&ns, TYPED_OTHER).await;
        let live = LiveEdges::empty();
        for _ in 0..BOUND {
            run_cycle(&config, &ns, &sync_state, &live).await;
        }
        assert_eq!(sync_state.lock().await.last_rel_cursor(), Some(9000));
        assert_eq!(sync_state.lock().await.waiting_edges().len(), 1);
        sync_state.lock().await.save().unwrap();
        drop(sync_state);
        let sync_state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        assert_eq!(sync_state.lock().await.last_rel_cursor(), Some(9000));
        (ns, sync_state, config, dir, LiveEdges::empty())
    }

    /// A waiting edge the cursor has passed survives a daemon restart: the first catch-up of
    /// the new session reads it from the workspace, puts its current row back in the buffer,
    /// and it applies, with the workspace's current properties, when its node lands.
    #[tokio::test]
    async fn a_waiting_edge_the_cursor_passed_is_applied_after_a_restart() {
        let cloud = waiting_edge_cloud(r#"{"why":"x"}"#).await;
        let (ns, sync_state, config, _dir, live) = wait_out_then_restart(&cloud).await;
        // Changed in the workspace while this device was away.
        cloud.replace_edge(
            5000,
            edge_row(TYPED_SRC, TYPED_DST, "blocks", r#"{"why":"y"}"#, 5000),
        );

        run_cycle(&config, &ns, &sync_state, &live).await;
        assert_eq!(sync_state.lock().await.last_rel_cursor(), Some(9000));
        assert_eq!(
            live.pending_edges.lock().await.len(),
            1,
            "back in the buffer"
        );

        apply_change(
            &ns,
            &live.pending_edges,
            &live.order_cache,
            task_upsert(TYPED_DST),
        )
        .await
        .unwrap();
        assert_eq!(
            blocks_edge_held(&ns).await,
            Some(serde_json::json!({"why":"y"})),
            "applied with the workspace's current properties"
        );
        run_cycle(&config, &ns, &sync_state, &live).await;
        assert!(sync_state.lock().await.waiting_edges().is_empty());
    }

    /// The first catch-up after a restart cannot read the kept edge (the workspace does not
    /// answer): nothing is forgotten, although the edge is not in the buffer and the cursor is
    /// past it. The next catch-up puts it back, and it applies when its node lands.
    #[tokio::test]
    async fn a_failed_read_of_a_waiting_edge_after_a_restart_loses_nothing() {
        let cloud = waiting_edge_cloud("{}").await;
        let (ns, sync_state, config, _dir, live) = wait_out_then_restart(&cloud).await;

        cloud.fail_edges_by_id(true);
        for _ in 0..2 {
            run_cycle(&config, &ns, &sync_state, &live).await;
            assert_eq!(
                sync_state.lock().await.waiting_edges().len(),
                1,
                "kept while it cannot be read"
            );
        }
        assert!(live.pending_edges.lock().await.is_empty());

        cloud.fail_edges_by_id(false);
        run_cycle(&config, &ns, &sync_state, &live).await;
        assert_eq!(
            live.pending_edges.lock().await.len(),
            1,
            "back in the buffer"
        );
        apply_change(
            &ns,
            &live.pending_edges,
            &live.order_cache,
            task_upsert(TYPED_DST),
        )
        .await
        .unwrap();
        assert!(blocks_edge_held(&ns).await.is_some());
    }

    /// The workspace deleted the waiting edge while this device was away (a hard delete: no
    /// row says so). The first catch-up after the restart finds it gone, forgets it, and it
    /// never applies when its node lands.
    #[tokio::test]
    async fn a_waiting_edge_deleted_in_the_workspace_while_away_is_not_put_back() {
        let cloud = waiting_edge_cloud("{}").await;
        let (ns, sync_state, config, _dir, live) = wait_out_then_restart(&cloud).await;
        cloud.delete_edge(5000);

        run_cycle(&config, &ns, &sync_state, &live).await;
        assert!(sync_state.lock().await.waiting_edges().is_empty());
        assert!(live.pending_edges.lock().await.is_empty());
        apply_change(
            &ns,
            &live.pending_edges,
            &live.order_cache,
            task_upsert(TYPED_DST),
        )
        .await
        .unwrap();
        assert!(blocks_edge_held(&ns).await.is_none(), "not resurrected");
    }

    /// The node landed (both ends are here) but the edge never applied: a crash between the
    /// node's write and the buffer's drain. The first catch-up after the restart applies it.
    #[tokio::test]
    async fn a_waiting_edge_whose_nodes_landed_without_it_applies_after_a_restart() {
        let cloud = waiting_edge_cloud("{}").await;
        let (ns, sync_state, config, _dir, live) = wait_out_then_restart(&cloud).await;
        // The node's write, with no drain after it.
        make_task(&ns, TYPED_DST).await;
        assert!(blocks_edge_held(&ns).await.is_none());

        run_cycle(&config, &ns, &sync_state, &live).await;
        assert!(blocks_edge_held(&ns).await.is_some(), "applied");
        assert!(sync_state.lock().await.waiting_edges().is_empty());
    }

    /// A parent link kept waiting is deleted by the workspace and the delete arrives as an id
    /// only, whose endpoints this device never recorded (the link never applied). The kept
    /// record and the buffered link go at once, so the note never lands under that parent.
    #[tokio::test]
    async fn an_id_only_delete_of_a_waiting_parent_link_forgets_it() {
        const NEVER_CHILD: &str = "00000000-0000-4000-8000-0000000000d6";
        let row = edge_row(
            REPLAY_PARENT,
            NEVER_CHILD,
            "has_child",
            r#"{"order":3.0}"#,
            5000,
        );
        let cloud = spawn_seq_cloud("[]".into(), vec![(5000, row)]).await;
        let (ns, sync_state, config, _dir) = replay_fixture_on(cloud.url.clone()).await;
        let live = LiveEdges::new(
            Arc::new(Mutex::new(PendingEdges::default())),
            Arc::new(Mutex::new(EdgeCache::persistent(&sync_state).await)),
        );
        for _ in 0..BOUND {
            run_cycle(&config, &ns, &sync_state, &live).await;
        }
        assert_eq!(sync_state.lock().await.last_rel_cursor(), Some(5000));
        assert_eq!(sync_state.lock().await.waiting_edges().len(), 1);
        assert_eq!(live.pending_edges.lock().await.len(), 1);

        let id = nodespace_sync::push::supabase::edge_id(REPLAY_PARENT, NEVER_CHILD, "has_child");
        cloud.delete_edge(5000);
        apply_change(
            &ns,
            &live.pending_edges,
            &live.order_cache,
            RemoteApply::RelDeleteById { id },
        )
        .await
        .unwrap();
        assert!(sync_state.lock().await.waiting_edges().is_empty());
        assert!(live.pending_edges.lock().await.is_empty());
        ns.create_node(Node::new_with_id(
            NEVER_CHILD.into(),
            "text".into(),
            "late".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        run_cycle(&config, &ns, &sync_state, &live).await;
        assert!(!children_of(&ns, REPLAY_PARENT)
            .await
            .contains(&NEVER_CHILD.to_string()));
    }

    /// The waiting edge cannot be written to disk: the cursor never passes it, however many
    /// catch-ups run.
    #[tokio::test]
    async fn a_waiting_edge_that_cannot_be_kept_keeps_holding_the_cursor() {
        let cloud = waiting_edge_cloud("{}").await;
        let (ns, sync_state, config, _dir) = replay_fixture_on(cloud.url.clone()).await;
        make_task(&ns, TYPED_SRC).await;
        make_task(&ns, TYPED_OTHER).await;
        sync_state.lock().await.break_waiting_edges_storage();
        let live = LiveEdges::empty();
        for cycle in 0..BOUND + 2 {
            run_cycle(&config, &ns, &sync_state, &live).await;
            assert!(
                cursor_below(sync_state.lock().await.last_rel_cursor(), 5000),
                "catch-up {cycle}: the cursor passed an edge kept nowhere"
            );
        }
    }

    /// A sweep holds back 501 typed edges waiting for tasks: the lowest, into a task the cloud
    /// never gives, is dropped from the full buffer, and the cloud gives the other 500 tasks by
    /// id, so every edge left still waiting has left the buffer. The cursor passes the batch
    /// only once the dropped edge is kept on disk: when it cannot be written, the cursor stays
    /// below it.
    #[tokio::test]
    async fn an_edge_dropped_from_a_full_buffer_that_cannot_be_kept_holds_the_cursor() {
        const OTHERS: u64 = 500;
        let other = |i: u64| format!("00000000-0000-4000-8000-{:012x}", 0xf00000 + i);
        let tasks: Vec<String> = (0..OTHERS)
            .map(|i| {
                let row = task_row(&other(i));
                row[1..row.len() - 1].to_string()
            })
            .collect();
        let mut edges = vec![(100, edge_row(TYPED_SRC, TYPED_DST, "blocks", "{}", 100))];
        edges.extend((0..OTHERS).map(|i| {
            (
                101 + i,
                edge_row(TYPED_SRC, &other(i), "blocks", "{}", 101 + i),
            )
        }));
        for broken in [false, true] {
            let cloud = spawn_seq_cloud(format!("[{}]", tasks.join(",")), edges.clone()).await;
            let (ns, sync_state, config, _dir) = replay_fixture_on(cloud.url.clone()).await;
            make_task(&ns, TYPED_SRC).await;
            sync_state.lock().await.set_rel_cursor(1);
            if broken {
                sync_state.lock().await.break_waiting_edges_storage();
            }
            let live = LiveEdges::empty();
            run_cycle(&config, &ns, &sync_state, &live).await;

            assert!(live.pending_edges.lock().await.is_empty(), "{broken}");
            assert!(blocks_edge_held(&ns).await.is_none(), "{broken}");
            let cursor = sync_state.lock().await.last_rel_cursor();
            if broken {
                assert!(
                    cursor_below(cursor, 100),
                    "the cursor passed an edge kept nowhere: {cursor:?}"
                );
            } else {
                assert_eq!(cursor, Some(100 + OTHERS), "kept, so the cursor passes it");
                let kept = sync_state.lock().await.waiting_edges();
                assert_eq!(kept.len(), 1);
                assert_eq!(kept[0].out_node, TYPED_DST);
            }
        }
    }

    /// A from-scratch (batched) sweep defers two parent links: one to a note the cloud gives
    /// as deleted, one to a note it never gives. The first is settled; the second still holds
    /// the cursor below it until the bound, then the cursor passes the batch.
    #[tokio::test]
    async fn a_batched_sweep_with_a_deleted_and_a_missing_node_holds_below_the_missing_one() {
        const NEVER_CHILD: &str = "00000000-0000-4000-8000-0000000000d6";
        const NEW_CHILD: &str = "00000000-0000-4000-8000-0000000000d4";
        let link = |child: &str, order: &str, seq: u64| {
            (seq, edge_row(REPLAY_PARENT, child, "has_child", order, seq))
        };
        let cloud = spawn_seq_cloud(
            tombstone_row(REPLAY_CHILD, "text"),
            vec![
                link(REPLAY_CHILD, r#"{"order":2.0}"#, 5000),
                link(NEVER_CHILD, r#"{"order":3.0}"#, 7000),
                link(NEW_CHILD, r#"{"order":4.0}"#, 9000),
            ],
        )
        .await;
        let (ns, sync_state, config, _dir) = replay_fixture_on(cloud.url.clone()).await;
        ns.create_node(Node::new_with_id(
            NEW_CHILD.into(),
            "text".into(),
            "new child".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        let live = LiveEdges::empty();

        run_cycle(&config, &ns, &sync_state, &live).await;
        let cursor = sync_state.lock().await.last_rel_cursor();
        assert!(
            cursor_below(cursor, 7000) && !cursor_below(cursor, 5000),
            "past the settled link, below the waiting one: {cursor:?}"
        );
        assert_eq!(live.pending_edges.lock().await.len(), 1);
        assert!(children_of(&ns, REPLAY_PARENT)
            .await
            .contains(&NEW_CHILD.to_string()));
        for _ in 1..BOUND {
            run_cycle(&config, &ns, &sync_state, &live).await;
        }
        assert_eq!(sync_state.lock().await.last_rel_cursor(), Some(9000));
        assert_eq!(live.pending_edges.lock().await.len(), 1, "still waiting");
    }

    /// A sweep whose cursor a buffered edge held: once the fetch has attached that edge
    /// the cursor passes the batch, so the next cycle does not pull it all again; and
    /// the cycle reports that it found something, so another follows.
    #[tokio::test]
    async fn a_replay_releases_the_edge_cursor_once_the_buffered_edge_attached() {
        let (ns, sync_state, config, _dir, _requests) =
            replay_fixture("[]".into(), child_row(), parent_edge_row()).await;
        sync_state.lock().await.set_rel_cursor(1);
        let live = LiveEdges::empty();

        let (tx, _rx) = watch::channel(String::new());
        run_reconnect_replay(
            &config,
            "jwt",
            &ns,
            &sync_state,
            CycleToken::mint(),
            &tx,
            &live,
        )
        .await;

        assert_eq!(
            children_of(&ns, REPLAY_PARENT).await,
            vec![REPLAY_SIBLING.to_string(), REPLAY_CHILD.to_string()]
        );
        assert_eq!(sync_state.lock().await.last_rel_cursor(), Some(9));
        assert!(live.take_pulled(), "edges past the highest seen: new");
        run_reconnect_replay(
            &config,
            "jwt",
            &ns,
            &sync_state,
            CycleToken::mint(),
            &tx,
            &live,
        )
        .await;
        assert!(!live.take_pulled(), "the same edges again: nothing new");
    }

    /// The relationship catch-up brings `mentions` rows like any other edge: a note
    /// whose text names another, with no edge here because the target arrived later,
    /// gets its edge from the replay, and the edge cursor moves past it.
    #[tokio::test]
    async fn a_replay_applies_a_mention_edge() {
        const MENTION_TARGET: &str = "00000000-0000-4000-8000-0000000000d5";
        let edge = format!(
            r#"[{{"id":"{}","in_node":"{REPLAY_CHILD}","out_node":"{MENTION_TARGET}","relationship_type":"mentions","properties":{{}},"sync_seq":9,"created_at":"2026-01-01T00:00:00Z"}}]"#,
            nodespace_sync::push::supabase::edge_id(REPLAY_CHILD, MENTION_TARGET, "mentions")
        );
        let (ns, sync_state, config, _dir, _requests) =
            replay_fixture("[]".into(), "[]".into(), edge).await;
        // The note names a target that was not here when it landed, so it has no edge.
        ns.create_node(Node::new_with_id(
            REPLAY_CHILD.into(),
            "text".into(),
            format!("see [t](nodespace://{MENTION_TARGET})"),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_node(Node::new_with_id(
            MENTION_TARGET.into(),
            "text".into(),
            "the target".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        assert!(ns.get_mentions(REPLAY_CHILD).await.unwrap().is_empty());
        sync_state.lock().await.set_rel_cursor(1);
        let live = LiveEdges::empty();

        let (tx, _rx) = watch::channel(String::new());
        run_reconnect_replay(
            &config,
            "jwt",
            &ns,
            &sync_state,
            CycleToken::mint(),
            &tx,
            &live,
        )
        .await;

        assert_eq!(
            ns.get_mentions(REPLAY_CHILD).await.unwrap(),
            vec![MENTION_TARGET.to_string()]
        );
        assert_eq!(sync_state.lock().await.last_rel_cursor(), Some(9));
    }

    /// A membership edge that cannot apply yet waits: the cursor stays held just below it
    /// (a guard against releasing it, not a test of the fetch).
    #[tokio::test]
    async fn a_deferred_membership_edge_keeps_the_edge_cursor_held() {
        let edge = format!(
            r#"[{{"id":"{}","in_node":"{REPLAY_PARENT}","out_node":"{REPLAY_CHILD}","relationship_type":"member_of","properties":{{}},"sync_seq":9,"created_at":"2026-01-01T00:00:00Z"}}]"#,
            nodespace_sync::push::postgrest::member_of_edge_id(REPLAY_PARENT, REPLAY_CHILD)
        );
        let (ns, sync_state, config, _dir, _requests) =
            replay_fixture("[]".into(), "[]".into(), edge).await;
        sync_state.lock().await.set_rel_cursor(1);
        let live = LiveEdges::empty();

        let (tx, _rx) = watch::channel(String::new());
        run_reconnect_replay(
            &config,
            "jwt",
            &ns,
            &sync_state,
            CycleToken::mint(),
            &tx,
            &live,
        )
        .await;

        assert_eq!(
            sync_state.lock().await.last_rel_cursor(),
            Some(8),
            "the member that has not landed holds the cursor"
        );
    }

    async fn edges_complete_after_replay(edge_rows: String) -> bool {
        let (ns, sync_state, config, _dir, _requests) =
            replay_fixture("[]".into(), "[]".into(), edge_rows).await;
        // A warm sweep (the per-row path).
        sync_state.lock().await.set_rel_cursor(1);
        let (tx, _rx) = watch::channel(String::new());
        run_reconnect_replay(
            &config,
            "jwt",
            &ns,
            &sync_state,
            CycleToken::mint(),
            &tx,
            &LiveEdges::empty(),
        )
        .await
        .expect("the node replay answered")
        .edges_complete
    }

    /// An edge sweep that applies everything it carries makes the local edges complete.
    #[tokio::test]
    async fn a_clean_edge_sweep_reports_the_edges_complete() {
        assert!(edges_complete_after_replay("[]".into()).await);
    }

    /// An edge still waiting for its node (buffered) leaves the edges incomplete.
    #[tokio::test]
    async fn a_buffered_edge_does_not_report_the_edges_complete() {
        assert!(!edges_complete_after_replay(parent_edge_row()).await);
    }

    /// A failed edge sweep leaves the node replay un-halted and nothing buffered, yet
    /// the local edges are not known to be complete.
    #[tokio::test]
    async fn a_failed_edge_sweep_does_not_report_the_edges_complete() {
        assert!(!edges_complete_after_replay("this is not json".into()).await);
    }

    /// An edge that fails to apply is held back without a buffer entry; the sweep is
    /// not complete although the buffer is empty.
    #[tokio::test]
    async fn an_edge_held_back_unbuffered_does_not_report_the_edges_complete() {
        // The sibling is a child of the parent: making the parent a child of the
        // sibling closes a cycle, which cannot apply.
        let cycle = format!(
            r#"[{{"id":"{}","in_node":"{REPLAY_SIBLING}","out_node":"{REPLAY_PARENT}","relationship_type":"has_child","properties":{{"order":1.0}},"sync_seq":9,"created_at":"2026-01-01T00:00:00Z"}}]"#,
            nodespace_sync::push::supabase::edge_id(REPLAY_SIBLING, REPLAY_PARENT, "has_child")
        );
        assert!(!edges_complete_after_replay(cycle).await);
    }

    async fn held_back_edge_replay(live: &LiveEdges) -> bool {
        let (ns, sync_state, config, _dir, _requests) =
            replay_fixture("[]".into(), child_row(), parent_edge_row()).await;
        sync_state.lock().await.set_rel_cursor(1);
        let (tx, _rx) = watch::channel(String::new());
        run_reconnect_replay(
            &config,
            "jwt",
            &ns,
            &sync_state,
            CycleToken::mint(),
            &tx,
            live,
        )
        .await
        .expect("the node replay answered")
        .edges_complete
    }

    /// Held-back edges that later attach (their node is fetched by id) make the
    /// sweep complete after all.
    #[tokio::test]
    async fn held_back_edges_that_later_attach_report_the_edges_complete() {
        let live = LiveEdges::empty();
        assert!(held_back_edge_replay(&live).await);
        assert!(live.pending_edges.lock().await.is_empty());
    }

    /// An edge dropped from a full buffer while a sweep held edges back may be one of
    /// them: the held edges no longer show in the buffer, but the sweep is not complete.
    #[tokio::test]
    async fn an_edge_dropped_from_a_full_buffer_does_not_report_the_edges_complete() {
        let live = LiveEdges::empty();
        {
            let mut buf = live.pending_edges.lock().await;
            for i in 0..super::super::apply::MAX_PENDING_EDGES {
                buf.push(super::super::apply::PendingEdge::HasChild {
                    child: format!("00000000-0000-4000-8000-{i:012x}"),
                    parent: REPLAY_SIBLING.into(),
                    edge_at: None,
                    order: None,
                    exact: false,
                });
            }
        }
        assert!(!held_back_edge_replay(&live).await);
    }

    /// Re-pulling rows an earlier cycle already saw is nothing new, so a held node
    /// cursor does not chain follow-up cycles.
    #[tokio::test]
    async fn a_replay_of_rows_already_seen_finds_nothing_new() {
        let (ns, sync_state, config, _dir, _requests) =
            replay_fixture(child_row(), "[]".into(), "[]".into()).await;
        let live = LiveEdges::empty();
        let (tx, _rx) = watch::channel(String::new());
        let cycle = || async {
            run_reconnect_replay(
                &config,
                "jwt",
                &ns,
                &sync_state,
                CycleToken::mint(),
                &tx,
                &live,
            )
            .await;
        };
        cycle().await;
        assert!(live.take_pulled(), "the first sight of the row is new");
        cycle().await;
        assert!(!live.take_pulled(), "the same row again is not");
    }

    /// The values of a PostgREST `eq.` or `in.(...)` filter (plain or quoted items).
    fn postgrest_values(filter: &str) -> Vec<String> {
        if let Some(value) = filter.strip_prefix("eq.") {
            return vec![value.to_string()];
        }
        filter
            .strip_prefix("in.(")
            .and_then(|list| list.strip_suffix(')'))
            .unwrap_or_default()
            .split(',')
            .map(|item| item.trim_matches('"').to_string())
            .filter(|item| !item.is_empty())
            .collect()
    }

    /// A workspace for the membership reconcile that answers the accessibility probe
    /// the way PostgREST does: it applies the probe's `node_type` and `id` filters to
    /// the `collections` rows (`(id, cloud node_type)`). `my_collection_ids` answers
    /// `current`, the reachability call `reachable`, a node fetch by id the matching
    /// `rows`, the workspace status an active row, everything else an empty list.
    async fn spawn_membership_cloud(
        collections: Vec<(String, String)>,
        current: Vec<String>,
        reachable: Vec<String>,
        rows: Vec<serde_json::Value>,
    ) -> String {
        spawn_membership_cloud_with_status("active", collections, current, reachable, rows).await
    }

    /// [`spawn_membership_cloud`] whose workspace status row reads `status`.
    async fn spawn_membership_cloud_with_status(
        status: &'static str,
        collections: Vec<(String, String)>,
        current: Vec<String>,
        reachable: Vec<String>,
        rows: Vec<serde_json::Value>,
    ) -> String {
        spawn_membership_cloud_full(status, 200, collections, current, reachable, rows).await
    }

    /// [`spawn_membership_cloud_with_status`] whose accessibility probe answers HTTP
    /// `probe_http`.
    async fn spawn_membership_cloud_full(
        status: &'static str,
        probe_http: u16,
        collections: Vec<(String, String)>,
        current: Vec<String>,
        reachable: Vec<String>,
        rows: Vec<serde_json::Value>,
    ) -> String {
        spawn_membership_cloud_restriction(
            status,
            probe_http,
            Restriction::AllRestricted,
            collections,
            current,
            reachable,
            rows,
        )
        .await
    }

    /// How the mock answers `collection_restriction` (cloud migration 34).
    #[derive(Clone)]
    enum Restriction {
        /// Every asked id is restricted: a tenant where each top-level collection is
        /// restricted, so a missing own edge means the person was removed.
        AllRestricted,
        /// Exactly these rows are answered; an id not listed has no row.
        Rows(Vec<(String, bool)>),
        /// The RPC answers this HTTP status with an error body (404 = no migration 34).
        Http(u16),
        /// A 200 answer that is not the documented array.
        Garbage,
    }

    /// Every id the mock was asked about, one entry per `collection_restriction` call.
    type RestrictionCalls = Arc<std::sync::Mutex<Vec<Vec<String>>>>;

    /// [`spawn_membership_cloud_full`] with the answer of `collection_restriction`.
    async fn spawn_membership_cloud_restriction(
        status: &'static str,
        probe_http: u16,
        restriction: Restriction,
        collections: Vec<(String, String)>,
        current: Vec<String>,
        reachable: Vec<String>,
        rows: Vec<serde_json::Value>,
    ) -> String {
        spawn_membership_cloud_recording(
            status,
            probe_http,
            restriction,
            Arc::default(),
            collections,
            current,
            reachable,
            rows,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn spawn_membership_cloud_recording(
        status: &'static str,
        probe_http: u16,
        restriction: Restriction,
        restriction_calls: RestrictionCalls,
        collections: Vec<(String, String)>,
        current: Vec<String>,
        reachable: Vec<String>,
        rows: Vec<serde_json::Value>,
    ) -> String {
        spawn_membership_cloud_logged(
            status,
            probe_http,
            restriction,
            restriction_calls,
            Arc::default(),
            collections,
            current,
            reachable,
            rows,
        )
        .await
    }

    /// Every request target (path and query) the mock received, in order.
    type RequestLog = Arc<std::sync::Mutex<Vec<String>>>;

    /// A row of `rows` that clamps every edge read by an end to `n` rows, as a server's
    /// `max-rows` does.
    fn max_rows(n: usize) -> serde_json::Value {
        serde_json::json!({ "max_rows": n })
    }

    /// The fewest rows the workspace answers one request with, which Sync assumes.
    const FLOOR: usize = nodespace_sync::MAX_ROWS_FLOOR;

    /// `n` more documents filed into collection 1, nodes and `member_of` edges, whose edge
    /// ids sort before every other edge's: with `n` = [`FLOOR`] they fill the first page of
    /// the collection's member read, so the rest of it is on a page of its own.
    fn filed_fillers(n: usize) -> Vec<serde_json::Value> {
        (0..n)
            .flat_map(|i| {
                let doc = format!("00000000-0000-4000-8000-0000000a{i:04x}");
                [
                    cloud_node(doc.clone(), "text", 100),
                    serde_json::json!({
                        "id": format!("00000000-0000-4000-8000-0000000{i:05x}"),
                        "in_node": coll(1), "out_node": doc,
                        "relationship_type": "member_of", "properties": {}, "sync_seq": 100
                    }),
                ]
            })
            .collect()
    }

    /// A row of `rows` that makes every edge read by an end ignore the `id=gt.` bound: a
    /// server that does not page answers the first page again.
    fn repeats_pages() -> serde_json::Value {
        serde_json::json!({ "repeat_pages": true })
    }

    /// A row of `rows` that makes the mock answer 500 to every edge read by an end
    /// (`in_node` / `out_node`): a cloud failing part-way through a re-open pull.
    fn failing_edge_reads() -> serde_json::Value {
        serde_json::json!({ "fail_edge_reads_by_end": true })
    }

    /// [`spawn_membership_cloud_recording`] that also logs every request in `requests`.
    /// Edge reads answer the edge rows among `rows` (those with a `relationship_type`)
    /// with PostgREST's `in_node` / `out_node` / `relationship_type` / `id` filters
    /// applied, highest `sync_seq` first.
    #[allow(clippy::too_many_arguments)]
    async fn spawn_membership_cloud_logged(
        status: &'static str,
        probe_http: u16,
        restriction: Restriction,
        restriction_calls: RestrictionCalls,
        requests: RequestLog,
        collections: Vec<(String, String)>,
        current: Vec<String>,
        reachable: Vec<String>,
        rows: Vec<serde_json::Value>,
    ) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let (collections, current, reachable, rows) = (
                    collections.clone(),
                    current.clone(),
                    reachable.clone(),
                    rows.clone(),
                );
                let (restriction, restriction_calls, requests) = (
                    restriction.clone(),
                    restriction_calls.clone(),
                    requests.clone(),
                );
                tokio::spawn(async move {
                    // Read the whole request: a 200-id restriction call is larger than one
                    // read and its body may follow the head in a later packet.
                    let mut raw: Vec<u8> = Vec::new();
                    let mut buf = vec![0u8; 8192];
                    loop {
                        let n = sock.read(&mut buf).await.unwrap_or(0);
                        raw.extend_from_slice(&buf[..n]);
                        let text = String::from_utf8_lossy(&raw).to_string();
                        let Some((h, b)) = text.split_once("\r\n\r\n") else {
                            if n == 0 {
                                break;
                            }
                            continue;
                        };
                        let want = h
                            .lines()
                            .find_map(|l| {
                                l.to_ascii_lowercase()
                                    .strip_prefix("content-length:")
                                    .and_then(|v| v.trim().parse::<usize>().ok())
                            })
                            .unwrap_or(0);
                        if b.len() >= want || n == 0 {
                            break;
                        }
                    }
                    let head = String::from_utf8_lossy(&raw).to_string();
                    let target = head
                        .lines()
                        .next()
                        .and_then(|line| line.split_whitespace().nth(1))
                        .unwrap_or("/")
                        .to_string();
                    let url = reqwest::Url::parse(&format!("http://mock{target}")).unwrap();
                    let param = |name: &str| {
                        url.query_pairs()
                            .find(|(k, _)| k == name)
                            .map(|(_, v)| v.into_owned())
                    };
                    requests.lock().unwrap().push(target.clone());
                    let mut restriction_http = 200;
                    let by_end = param("in_node").is_some() || param("out_node").is_some();
                    let fail_by_end = by_end
                        && rows
                            .iter()
                            .any(|r| r.get("fail_edge_reads_by_end").is_some());
                    let max_rows = rows
                        .iter()
                        .find_map(|r| r.get("max_rows").and_then(|v| v.as_u64()))
                        .map_or(usize::MAX, |v| v as usize);
                    let repeat_pages = rows.iter().any(|r| r.get("repeat_pages").is_some());
                    let body = match url.path() {
                        "/rest/v1/rpc/collection_restriction" => {
                            let request = head.split("\r\n\r\n").nth(1).unwrap_or("");
                            let asked: Vec<String> =
                                serde_json::from_str::<serde_json::Value>(request)
                                    .ok()
                                    .and_then(|v| v["p_collections"].as_array().cloned())
                                    .unwrap_or_default()
                                    .iter()
                                    .filter_map(|v| v.as_str().map(str::to_string))
                                    .collect();
                            restriction_calls.lock().unwrap().push(asked.clone());
                            let row = |id: &str, r: bool| serde_json::json!({ "collection_id": id, "is_restricted": r });
                            match &restriction {
                                Restriction::AllRestricted => {
                                    asked.iter().map(|id| row(id, true)).collect::<Vec<_>>().into()
                                }
                                Restriction::Rows(rows) => rows
                                    .iter()
                                    .filter(|(id, _)| asked.contains(id))
                                    .map(|(id, r)| row(id, *r))
                                    .collect::<Vec<_>>()
                                    .into(),
                                Restriction::Http(code) => {
                                    restriction_http = *code;
                                    serde_json::json!({ "code": "PGRST202", "message": "no function" })
                                }
                                Restriction::Garbage => serde_json::json!({ "oops": 1 }),
                            }
                            .to_string()
                        }
                        "/rest/v1/rpc/my_tenant_memberships" => serde_json::json!([{
                            "tenant": "tenant_demo", "schema": "tenant_demo", "status": status
                        }])
                        .to_string(),
                        "/rest/v1/rpc/my_collection_ids" => serde_json::json!(current).to_string(),
                        "/rest/v1/rpc/collection_reachable_node_ids" => {
                            serde_json::json!(reachable).to_string()
                        }
                        // The edge rows among `rows` (those with a `relationship_type`),
                        // highest `sync_seq` first, for the probe and the window read alike.
                        "/rest/v1/relationships" => {
                            // `id=gt.<id>` is a keyset page's lower bound, not a filter.
                            let after: Option<String> =
                                param("id").and_then(|v| v.strip_prefix("gt.").map(str::to_string));
                            let later_page = after.is_some();
                            let filters: Vec<(&str, Vec<String>)> =
                                ["in_node", "out_node", "relationship_type", "id"]
                                    .into_iter()
                                    .filter(|k| *k != "id" || !later_page)
                                    .filter_map(|k| param(k).map(|v| (k, postgrest_values(&v))))
                                    .collect();
                            // Deleted in the workspace once the first page was read.
                            let deleted: Vec<String> = rows
                                .iter()
                                .filter_map(|r| r.get("deleted_after_first_page"))
                                .filter_map(|v| v.as_str().map(str::to_string))
                                .collect();
                            let mut edges: Vec<serde_json::Value> = rows
                                .iter()
                                .filter(|r| r.get("relationship_type").is_some())
                                .filter(|r| {
                                    filters.iter().all(|(k, vals)| {
                                        r[*k].as_str().is_some_and(|v| vals.iter().any(|x| x == v))
                                    })
                                })
                                .cloned()
                                .collect();
                            if fail_by_end || !by_end {
                                edges.sort_by_key(|r| std::cmp::Reverse(r["sync_seq"].as_i64()));
                                serde_json::Value::Array(edges).to_string()
                            } else {
                                // A read by an end pages like PostgREST: in `id` order, after
                                // the `id=gt.` bound, at most `limit` rows and never more than
                                // the server's `max-rows`.
                                edges.sort_by(|a, b| a["id"].as_str().cmp(&b["id"].as_str()));
                                let left: Vec<serde_json::Value> = edges
                                    .into_iter()
                                    .filter(|r| {
                                        let id = r["id"].as_str().unwrap_or_default();
                                        (repeat_pages || after.as_deref().is_none_or(|a| id > a))
                                            && !(later_page && deleted.iter().any(|d| d == id))
                                    })
                                    .collect();
                                let limit: usize = param("limit")
                                    .and_then(|v| v.parse().ok())
                                    .unwrap_or(usize::MAX)
                                    .min(max_rows);
                                let page: Vec<serde_json::Value> =
                                    left.into_iter().take(limit).collect();
                                serde_json::Value::Array(page).to_string()
                            }
                        }
                        "/rest/v1/nodes" => match (param("node_type"), param("id")) {
                            (Some(_), Some(_)) if probe_http != 200 => "[]".to_string(),
                            (Some(types), Some(ids)) => {
                                let (types, ids) =
                                    (postgrest_values(&types), postgrest_values(&ids));
                                let visible: Vec<serde_json::Value> = collections
                                    .iter()
                                    .filter(|(id, ty)| ids.contains(id) && types.contains(ty))
                                    .map(|(id, _)| serde_json::json!({ "id": id }))
                                    .collect();
                                serde_json::Value::Array(visible).to_string()
                            }
                            (None, Some(ids)) => {
                                let ids = postgrest_values(&ids);
                                let found: Vec<serde_json::Value> = rows
                                    .iter()
                                    .filter(|r| r.get("relationship_type").is_none())
                                    .filter(|r| {
                                        r["id"]
                                            .as_str()
                                            .is_some_and(|id| ids.iter().any(|i| i == id))
                                    })
                                    .cloned()
                                    .collect();
                                serde_json::Value::Array(found).to_string()
                            }
                            _ => "[]".to_string(),
                        },
                        _ => "[]".to_string(),
                    };
                    let probe_failed = url.path() == "/rest/v1/nodes"
                        && param("node_type").is_some()
                        && param("id").is_some()
                        && probe_http != 200;
                    let code = if probe_failed {
                        probe_http
                    } else if fail_by_end {
                        500
                    } else {
                        restriction_http
                    };
                    let resp = format!(
                        "HTTP/1.1 {code} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        format!("http://{addr}")
    }

    /// A database with Sync's state fields declared and its Sync state, both in `dir`.
    async fn membership_fixture(
        dir: &std::path::Path,
        known: &[&str],
    ) -> (Arc<NodeService>, Arc<Mutex<SyncStateManager>>) {
        let mut store = Arc::new(SqliteStore::new(dir.join("db")).await.unwrap());
        let ns = Arc::new(nodespace_sync::echo::replicated_apply_service(
            &NodeService::new_with_extensions(
                &mut store,
                crate::sync_settings::daemon_extensions().data(),
            )
            .await
            .unwrap(),
        ));
        crate::sync_types::declare_state_fixture(&ns).await;
        let sync_state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.join("state.json")).unwrap(),
        ));
        sync_state
            .lock()
            .await
            .set_known_collections(known.iter().map(|c| c.to_string()).collect());
        (ns, sync_state)
    }

    const PLAIN_COLLECTION: &str = "00000000-0000-4000-8000-0000000000e1";
    const TYPED_COLLECTION: &str = "00000000-0000-4000-8000-0000000000e2";
    const FILED_NOTE: &str = "00000000-0000-4000-8000-0000000000e3";

    /// The cloud rows of two of the workspace's collections.
    fn mixed_collection_rows() -> Vec<(String, String)> {
        vec![
            (PLAIN_COLLECTION.into(), "collection".into()),
            (TYPED_COLLECTION.into(), "collection".into()),
        ]
    }

    /// A known collection whose cloud row is typed `collection` is still accessible, so
    /// the reconcile keeps it and the notes under it on this device.
    #[tokio::test]
    async fn a_known_collection_that_is_still_accessible_is_kept() {
        let cloud = spawn_membership_cloud(
            mixed_collection_rows(),
            vec![PLAIN_COLLECTION.into(), TYPED_COLLECTION.into()],
            vec![],
            vec![],
        )
        .await;
        let dir = tempfile::tempdir().unwrap();
        let (ns, sync_state) =
            membership_fixture(dir.path(), &[PLAIN_COLLECTION, TYPED_COLLECTION]).await;
        // The local type plays no part here: the probe reads the cloud row's type.
        for (id, content) in [(TYPED_COLLECTION, "Team"), (FILED_NOTE, "a note in Team")] {
            ns.create_node(Node::new_with_id(
                id.into(),
                "text".into(),
                content.into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        }
        ns.create_parent_edge(FILED_NOTE, TYPED_COLLECTION, InsertPosition::End)
            .await
            .unwrap();
        let config = crate::cloud_sync::subtree_gate::test_support::test_config(cloud);

        let _witness =
            reconcile_membership(&config, "jwt", &ns, &sync_state, CycleToken::mint(), true).await;

        for id in [TYPED_COLLECTION, FILED_NOTE] {
            assert!(
                ns.get_node(id).await.unwrap().is_some(),
                "{id} must stay: the collection is still accessible"
            );
        }
        assert_eq!(
            sync_state.lock().await.known_collections(),
            [PLAIN_COLLECTION.to_string(), TYPED_COLLECTION.to_string()],
            "the typed collection stays known"
        );
    }

    /// A collection gained while offline is caught up: the notes filed into it before the gain (below the cursor) arrive.
    #[tokio::test]
    async fn a_gained_collection_is_caught_up() {
        let rows = vec![
            serde_json::json!({
                "id": TYPED_COLLECTION, "node_type": "collection", "content": "Team",
                "properties": {}, "version": 1, "modified_at": "2026-01-01T00:00:00Z",
                "sync_seq": 3, "is_deleted": false
            }),
            serde_json::json!({
                "id": FILED_NOTE, "node_type": "text", "content": "filed before the gain",
                "properties": {}, "version": 1, "modified_at": "2026-01-01T00:00:00Z",
                "sync_seq": 4, "is_deleted": false
            }),
        ];
        let cloud = spawn_membership_cloud(
            mixed_collection_rows(),
            vec![PLAIN_COLLECTION.into(), TYPED_COLLECTION.into()],
            vec![TYPED_COLLECTION.into(), FILED_NOTE.into()],
            rows,
        )
        .await;
        let dir = tempfile::tempdir().unwrap();
        let (ns, sync_state) = membership_fixture(dir.path(), &[PLAIN_COLLECTION]).await;
        let config = crate::cloud_sync::subtree_gate::test_support::test_config(cloud);

        let _witness =
            reconcile_membership(&config, "jwt", &ns, &sync_state, CycleToken::mint(), true).await;

        assert!(
            ns.get_node(FILED_NOTE).await.unwrap().is_some(),
            "the note filed into the gained collection is pulled"
        );
        assert_eq!(
            sync_state.lock().await.known_collections(),
            [PLAIN_COLLECTION.to_string(), TYPED_COLLECTION.to_string()],
            "the gained collection is known once caught up"
        );
    }

    // ── the wholesale-loss guard ────────────────────────────────────────────

    use nodespace_sync::pull::membership::SUSPECT_LOSS_SIGHTINGS;

    /// The id of test collection `n`.
    fn coll(n: u8) -> String {
        format!("00000000-0000-4000-8000-0000000001{n:02x}")
    }

    /// The id of the note filed under test collection `n`.
    fn coll_note(n: u8) -> String {
        format!("00000000-0000-4000-8000-0000000002{n:02x}")
    }

    /// Collections `ns` known to the device, each held locally with a note under it.
    async fn known_collections_with_notes(
        dir: &std::path::Path,
        ns_known: &[u8],
    ) -> (Arc<NodeService>, Arc<Mutex<SyncStateManager>>) {
        let ids: Vec<String> = ns_known.iter().map(|n| coll(*n)).collect();
        let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
        let (ns, sync_state) = membership_fixture(dir, &refs).await;
        for n in ns_known {
            for (id, content) in [(coll(*n), "a collection"), (coll_note(*n), "a note")] {
                ns.create_node(Node::new_with_id(
                    id,
                    "text".into(),
                    content.into(),
                    serde_json::json!({}),
                ))
                .await
                .unwrap();
            }
            ns.create_parent_edge(&coll_note(*n), &coll(*n), InsertPosition::End)
                .await
                .unwrap();
        }
        (ns, sync_state)
    }

    fn member_note(n: u8, k: u8) -> String {
        format!("00000000-0000-4000-8000-00000003{n:02x}{k:02x}")
    }

    /// Collections `colls` as real `collection` roots, each note of `notes` (a root
    /// text node with text of its own) filed into the collections named by index.
    async fn filed_fixture(
        dir: &std::path::Path,
        colls: &[u8],
        notes: &[(u8, &[u8])],
    ) -> (Arc<NodeService>, Arc<Mutex<SyncStateManager>>) {
        let ids: Vec<String> = colls.iter().map(|n| coll(*n)).collect();
        let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
        let (ns, st) = membership_fixture(dir, &refs).await;
        for n in colls {
            ns.create_node(Node::new_with_id(
                coll(*n),
                "collection".into(),
                "a collection".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        }
        for (k, into) in notes {
            let id = member_note(0, *k);
            ns.create_node(Node::new_with_id(
                id.clone(),
                "text".into(),
                "filed note".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
            for c in *into {
                ns.create_relationship(&id, "member_of", &coll(*c), serde_json::json!({}))
                    .await
                    .unwrap();
            }
        }
        (ns, st)
    }

    /// A document filed into a revoked collection only through `member_of` (and a
    /// child under it) is dropped with the collection; the collection's `has_child`
    /// walk alone never reaches it.
    #[tokio::test]
    async fn a_member_of_only_document_is_dropped_when_its_collection_is_lost() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = filed_fixture(dir.path(), &[1, 2], &[(1, &[1])]).await;
        let doc = member_note(0, 1);
        let kid = member_note(0, 2);
        ns.create_node(Node::new_with_id(
            kid.clone(),
            "text".into(),
            "under the document".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_parent_edge(&kid, &doc, InsertPosition::End)
            .await
            .unwrap();
        // Still a member, but the row is hidden: the access-aware diff calls it lost.
        let cloud = spawn_membership_cloud(typed(&[2]), colls(&[1, 2]), vec![], vec![]).await;

        reconcile_against(cloud, &ns, &st).await;

        assert!(ns.get_node(&coll(1)).await.unwrap().is_none());
        assert!(
            ns.get_node(&doc).await.unwrap().is_none(),
            "document dropped"
        );
        assert!(ns.get_node(&kid).await.unwrap().is_none(), "its child too");
        assert_eq!(st.lock().await.known_collections(), colls(&[2]));
    }

    /// What the lost-collection drop takes away (the collection, the documents filed only
    /// into it, what is under them) leaves the record of held notes; a collection the
    /// person still reaches stays recorded.
    #[tokio::test]
    async fn a_lost_collections_notes_leave_the_record_of_held_notes() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = filed_fixture(dir.path(), &[1, 2], &[(1, &[1])]).await;
        let doc = member_note(0, 1);
        let kid = member_note(0, 2);
        ns.create_node(Node::new_with_id(
            kid.clone(),
            "text".into(),
            "under the document".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_parent_edge(&kid, &doc, InsertPosition::End)
            .await
            .unwrap();
        {
            let mut state = st.lock().await;
            for id in [coll(1), coll(2), doc.clone(), kid.clone()] {
                state.record_synced_id(&id);
            }
        }
        let cloud = spawn_membership_cloud(typed(&[2]), colls(&[1, 2]), vec![], vec![]).await;

        reconcile_against(cloud, &ns, &st).await;

        let state = st.lock().await;
        assert!(
            !state.has_synced_id(&coll(1)),
            "the lost collection's own row"
        );
        assert!(
            !state.has_synced_id(&doc),
            "the document filed only into it"
        );
        assert!(!state.has_synced_id(&kid), "what is under the document");
        assert!(state.has_synced_id(&coll(2)), "a collection that stays");
    }

    /// Another person's private collection row the workspace no longer sends is dropped
    /// here by the prune: it leaves the record, the person's own private row stays.
    #[tokio::test]
    async fn a_pruned_private_row_leaves_the_record_of_held_notes() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = bound_fixture(dir.path()).await;
        private_row(&ns, OTHERS_PRIVATE, OTHER).await;
        private_row(&ns, MY_PRIVATE, ME).await;
        {
            let mut state = st.lock().await;
            state.record_synced_id(OTHERS_PRIVATE);
            state.record_synced_id(MY_PRIVATE);
        }
        let cloud = spawn_membership_cloud(typed(&[1]), colls(&[1]), vec![], vec![]).await;

        reconcile_against(cloud, &ns, &st).await;

        let state = st.lock().await;
        assert!(!state.has_synced_id(OTHERS_PRIVATE));
        assert!(state.has_synced_id(MY_PRIVATE));
    }

    /// A document also filed into a collection the person still reaches stays, as
    /// does everything under it; one filed only into the lost collection goes.
    #[tokio::test]
    async fn a_document_filed_into_a_still_granted_collection_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = filed_fixture(dir.path(), &[1, 2], &[(1, &[1, 2]), (2, &[1])]).await;
        // Collection 2 stays visible and joined; collection 1 is hidden.
        let cloud = spawn_membership_cloud(typed(&[2]), colls(&[1, 2]), vec![], vec![]).await;

        reconcile_against(cloud, &ns, &st).await;

        assert!(ns.get_node(&coll(1)).await.unwrap().is_none());
        assert!(
            ns.get_node(&member_note(0, 1)).await.unwrap().is_some(),
            "reachable through the other collection"
        );
        assert!(
            ns.get_node(&member_note(0, 2)).await.unwrap().is_none(),
            "filed only into the lost one"
        );
        assert_eq!(st.lock().await.known_collections(), colls(&[2]));
    }

    /// Unsynced text of a dropped document is saved to the conflict journal before
    /// the document goes.
    #[tokio::test]
    async fn a_dropped_member_documents_unsynced_text_is_journaled_first() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = filed_fixture(dir.path(), &[1, 2], &[(1, &[1])]).await;
        let journal = Arc::new(nodespace_sync::conflict_journal::ConflictJournal::at(
            dir.path().join("journal.jsonl"),
            1000,
            nodespace_sync::conflict_journal::notice_channel(),
        ));
        let cloud = spawn_membership_cloud(typed(&[2]), colls(&[1, 2]), vec![], vec![]).await;

        super::super::apply::with_task_journal(journal.clone(), reconcile_against(cloud, &ns, &st))
            .await;

        assert!(ns.get_node(&member_note(0, 1)).await.unwrap().is_none());
        let saved: Vec<_> = journal.read_all().into_iter().map(|e| e.node_id).collect();
        assert_eq!(saved, vec![member_note(0, 1)], "its text is on record");
    }

    /// More filed documents than one pass drops: the reconcile drops a bounded number,
    /// keeps the collection known (and its node, which holds the edges), and the next
    /// reconnect finishes.
    #[tokio::test]
    async fn a_pass_drops_a_bounded_number_of_member_documents() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = filed_fixture(dir.path(), &[1, 2], &[]).await;
        let total = MAX_MEMBER_ROOTS_PER_DROP + 3;
        for k in 0..total {
            let id = format!("00000000-0000-4000-8000-00000004{k:04x}");
            ns.create_node(Node::new_with_id(
                id.clone(),
                "text".into(),
                String::new(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
            ns.create_relationship(&id, "member_of", &coll(1), serde_json::json!({}))
                .await
                .unwrap();
        }
        let members = || async {
            ns.store()
                .get_collection_members(&coll(1), true)
                .await
                .unwrap()
                .len()
        };
        let cloud = || spawn_membership_cloud(typed(&[2]), colls(&[1, 2]), vec![], vec![]);

        reconcile_against(cloud().await, &ns, &st).await;

        assert_eq!(members().await, 3, "the pass stopped at the bound");
        assert!(ns.get_node(&coll(1)).await.unwrap().is_some());
        assert_eq!(
            st.lock().await.known_collections(),
            colls(&[1, 2]),
            "the collection stays known while documents are left"
        );

        reconcile_against(cloud().await, &ns, &st).await;

        assert!(ns.get_node(&coll(1)).await.unwrap().is_none());
        assert_eq!(st.lock().await.known_collections(), colls(&[2]));
    }

    /// People filed into a lost collection (the roster, the bound person) are identity,
    /// not documents: they stay, with a plain document next to them going.
    #[tokio::test]
    async fn people_filed_into_a_lost_collection_are_kept() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = filed_fixture(dir.path(), &[1, 2], &[(1, &[1])]).await;
        let teammate = member_note(0, 9);
        ns.create_node(Node::new_with_id(
            teammate.clone(),
            "person".into(),
            String::new(),
            serde_json::json!({ "first_name": "A", "last_name": "Teammate" }),
        ))
        .await
        .unwrap();
        ns.create_relationship(&teammate, "member_of", &coll(1), serde_json::json!({}))
            .await
            .unwrap();
        let cloud = spawn_membership_cloud(typed(&[2]), colls(&[1, 2]), vec![], vec![]).await;

        reconcile_against(cloud, &ns, &st).await;

        assert!(ns.get_node(&member_note(0, 1)).await.unwrap().is_none());
        assert!(
            ns.get_node(&teammate).await.unwrap().is_some(),
            "a person is not the collection's document"
        );
    }

    /// A built-in root (a seeded item) that a person filed into a lost collection is not
    /// the collection's document: it stays.
    #[tokio::test]
    async fn a_built_in_root_filed_into_a_lost_collection_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = filed_fixture(dir.path(), &[1, 2], &[(1, &[1])]).await;
        let seeded = member_note(0, 8);
        ns.create_node(Node::new_with_id(
            seeded.clone(),
            "text".into(),
            "a seeded item".into(),
            serde_json::json!({ "_seed": { "version": 1 } }),
        ))
        .await
        .unwrap();
        ns.create_relationship(&seeded, "member_of", &coll(1), serde_json::json!({}))
            .await
            .unwrap();
        let cloud = spawn_membership_cloud(typed(&[2]), colls(&[1, 2]), vec![], vec![]).await;

        reconcile_against(cloud, &ns, &st).await;

        assert!(ns.get_node(&member_note(0, 1)).await.unwrap().is_none());
        assert!(ns.get_node(&seeded).await.unwrap().is_some());
    }

    /// A collection nested in the lost one is judged on its own: still accessible, it
    /// stays with its documents.
    #[tokio::test]
    async fn a_nested_collection_that_is_still_accessible_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = filed_fixture(dir.path(), &[1, 2], &[(2, &[2])]).await;
        ns.create_relationship(&coll(2), "member_of", &coll(1), serde_json::json!({}))
            .await
            .unwrap();
        let cloud = spawn_membership_cloud(typed(&[2]), colls(&[1, 2]), vec![], vec![]).await;

        reconcile_against(cloud, &ns, &st).await;

        assert!(ns.get_node(&coll(1)).await.unwrap().is_none());
        assert!(ns.get_node(&coll(2)).await.unwrap().is_some());
        assert!(ns.get_node(&member_note(0, 2)).await.unwrap().is_some());
        assert_eq!(st.lock().await.known_collections(), colls(&[2]));
    }

    async fn holds(ns: &Arc<NodeService>, n: u8) -> bool {
        ns.get_node(&coll(n)).await.unwrap().is_some()
            && ns.get_node(&coll_note(n)).await.unwrap().is_some()
    }

    fn typed(ids: &[u8]) -> Vec<(String, String)> {
        ids.iter()
            .map(|n| (coll(*n), "collection".to_string()))
            .collect()
    }

    fn colls(ids: &[u8]) -> Vec<String> {
        ids.iter().map(|n| coll(*n)).collect()
    }

    async fn reconcile_against(
        base: String,
        ns: &Arc<NodeService>,
        st: &Arc<Mutex<SyncStateManager>>,
    ) {
        reconcile_against_edges(base, ns, st, true).await;
    }

    async fn reconcile_against_edges(
        base: String,
        ns: &Arc<NodeService>,
        st: &Arc<Mutex<SyncStateManager>>,
        edges_complete: bool,
    ) {
        let config = crate::cloud_sync::subtree_gate::test_support::test_config(base);
        let _witness =
            reconcile_membership(&config, "jwt", ns, st, CycleToken::mint(), edges_complete).await;
    }

    /// Move the first sighting of the suspect loss on record `minutes` into the past.
    async fn backdate_suspect_loss(st: &Arc<Mutex<SyncStateManager>>, minutes: i64) {
        let mut st = st.lock().await;
        let mut loss = st
            .suspect_collection_loss()
            .cloned()
            .expect("a suspect loss on record");
        loss.first_seen -= chrono::Duration::minutes(minutes);
        st.set_suspect_collection_loss(Some(loss));
    }

    /// The person left three of five collections and joined a sixth. The read leaves
    /// out more than half of the known set, so the three losses wait for corroboration,
    /// but the gained collection is caught up at once: the note filed into it before
    /// the gain arrives. The guard used to return before the gain, and since nothing
    /// then changed the known set it did so on every later read.
    #[tokio::test]
    async fn a_suspect_loss_holds_its_drops_but_still_catches_up_a_gained_collection() {
        let rows = vec![
            serde_json::json!({
                "id": coll(6), "node_type": "collection", "content": "Joined",
                "properties": {}, "version": 1, "modified_at": "2026-01-01T00:00:00Z",
                "sync_seq": 3, "is_deleted": false
            }),
            serde_json::json!({
                "id": coll_note(6), "node_type": "text", "content": "filed before the gain",
                "properties": {}, "version": 1, "modified_at": "2026-01-01T00:00:00Z",
                "sync_seq": 4, "is_deleted": false
            }),
        ];
        let cloud = spawn_membership_cloud(
            typed(&[1, 2, 6]),
            colls(&[1, 2, 6]),
            vec![coll(6), coll_note(6)],
            rows,
        )
        .await;
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = known_collections_with_notes(dir.path(), &[1, 2, 3, 4, 5]).await;

        reconcile_against(cloud, &ns, &st).await;

        assert!(
            ns.get_node(&coll_note(6)).await.unwrap().is_some(),
            "the note filed into the gained collection is pulled"
        );
        for n in [3, 4, 5] {
            assert!(
                holds(&ns, n).await,
                "collection {n}: a suspect loss is not dropped yet"
            );
        }
        assert_eq!(
            st.lock().await.known_collections(),
            colls(&[1, 2, 3, 4, 5, 6]),
            "the gain is known; the held losses stay known"
        );
        let loss = st.lock().await.suspect_collection_loss().cloned();
        assert_eq!(
            loss.map(|l| (l.dropped, l.sightings)),
            Some((colls(&[3, 4, 5]), 1)),
            "the suspect loss is on record"
        );
    }

    /// The same loss read again and again is real once it has lasted: three reads over
    /// ten minutes drop the lost collections. Fewer reads, or three in a burst, drop
    /// nothing. The next normal read ends the record.
    #[tokio::test]
    async fn a_suspect_loss_read_three_times_over_ten_minutes_is_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = known_collections_with_notes(dir.path(), &[1, 2, 3, 4, 5]).await;
        let suspect = || spawn_membership_cloud(typed(&[1]), colls(&[1]), vec![], vec![]);

        for _ in 0..SUSPECT_LOSS_SIGHTINGS {
            reconcile_against(suspect().await, &ns, &st).await;
        }
        for n in [2, 3, 4, 5] {
            assert!(
                holds(&ns, n).await,
                "collection {n}: three reads in a burst drop nothing"
            );
        }

        backdate_suspect_loss(&st, SUSPECT_LOSS_SPAN_MINUTES).await;
        reconcile_against(suspect().await, &ns, &st).await;

        assert!(holds(&ns, 1).await, "the collection still read is kept");
        for n in [2, 3, 4, 5] {
            assert!(
                ns.get_node(&coll(n)).await.unwrap().is_none()
                    && ns.get_node(&coll_note(n)).await.unwrap().is_none(),
                "collection {n}: the corroborated loss is dropped"
            );
        }
        assert_eq!(st.lock().await.known_collections(), colls(&[1]));

        reconcile_against(suspect().await, &ns, &st).await;
        assert!(
            st.lock().await.suspect_collection_loss().is_none(),
            "a normal read ends the record"
        );
    }

    /// A read that shows the known collections again ends the count: the next suspect
    /// read starts over, so a flaky answer that comes and goes never adds up.
    #[tokio::test]
    async fn a_normal_read_between_suspect_reads_starts_the_count_again() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = known_collections_with_notes(dir.path(), &[1, 2, 3, 4, 5]).await;
        let suspect = || spawn_membership_cloud(typed(&[1]), colls(&[1]), vec![], vec![]);
        let all = [1, 2, 3, 4, 5];

        for _ in 0..2 {
            reconcile_against(suspect().await, &ns, &st).await;
        }
        reconcile_against(
            spawn_membership_cloud(typed(&all), colls(&all), vec![], vec![]).await,
            &ns,
            &st,
        )
        .await;
        assert!(st.lock().await.suspect_collection_loss().is_none());

        reconcile_against(suspect().await, &ns, &st).await;
        backdate_suspect_loss(&st, SUSPECT_LOSS_SPAN_MINUTES).await;
        reconcile_against(suspect().await, &ns, &st).await;

        for n in [2, 3, 4, 5] {
            assert!(
                holds(&ns, n).await,
                "collection {n}: two reads since the normal one"
            );
        }
        assert_eq!(
            st.lock()
                .await
                .suspect_collection_loss()
                .map(|l| l.sightings),
            Some(2)
        );
    }

    /// A gained collection grows the known set, so the same omission can fall under the
    /// wholesale threshold on the next read. A recorded loss that the read still omits
    /// keeps counting instead of being applied at once.
    #[tokio::test]
    async fn a_gain_does_not_shorten_the_corroboration_of_a_held_loss() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = known_collections_with_notes(dir.path(), &[1, 2, 3, 4, 5]).await;
        let rows: Vec<serde_json::Value> = [6u8, 7, 8]
            .iter()
            .map(|n| {
                serde_json::json!({
                    "id": coll(*n), "node_type": "collection", "content": "Joined",
                    "properties": {}, "version": 1, "modified_at": "2026-01-01T00:00:00Z",
                    "sync_seq": 3, "is_deleted": false
                })
            })
            .collect();
        let read = || {
            spawn_membership_cloud(
                typed(&[1, 2, 6, 7, 8]),
                colls(&[1, 2, 6, 7, 8]),
                colls(&[6, 7, 8]),
                rows.clone(),
            )
        };

        reconcile_against(read().await, &ns, &st).await;
        assert_eq!(
            st.lock().await.known_collections(),
            colls(&[1, 2, 3, 4, 5, 6, 7, 8]),
            "the gains are known on the first read"
        );
        reconcile_against(read().await, &ns, &st).await;

        for n in [3, 4, 5] {
            assert!(
                holds(&ns, n).await,
                "collection {n}: one more read of the same loss is not corroboration"
            );
        }
        assert_eq!(
            st.lock()
                .await
                .suspect_collection_loss()
                .map(|l| l.sightings),
            Some(2)
        );
    }

    /// A suspended or removed identity also reads no collections. A read taken while
    /// the workspace is not proven active is never counted and never drops, even with
    /// a corroborated loss on record: that case belongs to the status path.
    #[tokio::test]
    async fn a_suspect_read_while_the_workspace_is_not_active_drops_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = known_collections_with_notes(dir.path(), &[1, 2]).await;
        let corroborated = SuspectLoss {
            dropped: colls(&[1, 2]),
            first_seen: chrono::Utc::now() - chrono::Duration::minutes(60),
            sightings: SUSPECT_LOSS_SIGHTINGS,
        };
        st.lock()
            .await
            .set_suspect_collection_loss(Some(corroborated.clone()));

        for status in ["suspended", "removed", "unknown"] {
            let cloud =
                spawn_membership_cloud_with_status(status, vec![], vec![], vec![], vec![]).await;
            reconcile_against(cloud, &ns, &st).await;
        }

        assert!(holds(&ns, 1).await && holds(&ns, 2).await);
        assert_eq!(st.lock().await.known_collections(), colls(&[1, 2]));
        assert_eq!(
            st.lock().await.suspect_collection_loss(),
            Some(&corroborated)
        );
    }

    // ── removal from a top-level restricted collection; other people's private rows ──

    const ME: &str = "00000000-0000-4000-8000-0000000004a1";
    const OTHER: &str = "00000000-0000-4000-8000-0000000004a2";
    const OTHERS_PRIVATE: &str = "00000000-0000-4000-8000-0000000004b1";
    const MY_PRIVATE: &str = "00000000-0000-4000-8000-0000000004b2";

    /// The probe still returns a top-level restricted collection after the person was
    /// removed from it (its row is readable by the whole workspace); only the person's
    /// own membership edges show the removal. The collection and the document filed
    /// into it are dropped, the collection the person still belongs to stays.
    #[tokio::test]
    async fn a_removal_from_a_top_level_collection_the_probe_still_returns_is_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = filed_fixture(dir.path(), &[1, 2], &[(1, &[1]), (2, &[2])]).await;
        // Both rows are readable; the person is a member of collection 2 only.
        let cloud = spawn_membership_cloud(typed(&[1, 2]), colls(&[2]), vec![], vec![]).await;

        reconcile_against(cloud, &ns, &st).await;

        assert!(ns.get_node(&coll(1)).await.unwrap().is_none());
        assert!(ns.get_node(&member_note(0, 1)).await.unwrap().is_none());
        assert!(ns.get_node(&coll(2)).await.unwrap().is_some());
        assert!(ns.get_node(&member_note(0, 2)).await.unwrap().is_some());
        assert_eq!(st.lock().await.known_collections(), colls(&[2]));
    }

    /// A collection the person is still a member of is never dropped.
    #[tokio::test]
    async fn a_top_level_collection_the_person_is_still_a_member_of_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = filed_fixture(dir.path(), &[1, 2], &[(1, &[1])]).await;
        let cloud = spawn_membership_cloud(typed(&[1, 2]), colls(&[1, 2]), vec![], vec![]).await;

        reconcile_against(cloud, &ns, &st).await;

        assert!(ns.get_node(&coll(1)).await.unwrap().is_some());
        assert!(ns.get_node(&member_note(0, 1)).await.unwrap().is_some());
        assert_eq!(st.lock().await.known_collections(), colls(&[1, 2]));
    }

    // ── #1025: the removal rule applies only to a collection the cloud says is restricted ──

    /// The person's own edge on a top-level collection is gone but the collection is
    /// open to everyone (opening it deletes every person edge): the person still has
    /// access, so it and its documents stay on the device and stay known.
    #[tokio::test]
    async fn an_open_top_level_collection_whose_member_edge_is_gone_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = filed_fixture(dir.path(), &[1, 2], &[(1, &[1]), (2, &[2])]).await;
        let cloud = spawn_membership_cloud_restriction(
            "active",
            200,
            Restriction::Rows(vec![(coll(1), false)]),
            typed(&[1, 2]),
            colls(&[2]),
            vec![],
            vec![],
        )
        .await;

        reconcile_against(cloud, &ns, &st).await;

        assert!(ns.get_node(&coll(1)).await.unwrap().is_some());
        assert!(ns.get_node(&member_note(0, 1)).await.unwrap().is_some());
        assert_eq!(st.lock().await.known_collections(), colls(&[1, 2]));
    }

    /// A restricted top-level collection the person was removed from is still dropped.
    #[tokio::test]
    async fn a_restricted_top_level_collection_the_person_was_removed_from_is_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = filed_fixture(dir.path(), &[1, 2], &[(1, &[1]), (2, &[2])]).await;
        let cloud = spawn_membership_cloud_restriction(
            "active",
            200,
            Restriction::Rows(vec![(coll(1), true)]),
            typed(&[1, 2]),
            colls(&[2]),
            vec![],
            vec![],
        )
        .await;

        reconcile_against(cloud, &ns, &st).await;

        assert!(ns.get_node(&coll(1)).await.unwrap().is_none());
        assert!(ns.get_node(&member_note(0, 1)).await.unwrap().is_none());
        assert_eq!(st.lock().await.known_collections(), colls(&[2]));
    }

    /// Opened (edge gone, kept), then restricted again with the person not a member
    /// (dropped at the next reconnect, because a kept collection stays known and is
    /// asked about again). A member added back in between keeps it without any answer.
    #[tokio::test]
    async fn a_kept_collection_is_asked_about_again_and_a_re_added_member_keeps_it() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = filed_fixture(dir.path(), &[1, 2], &[(1, &[1])]).await;
        let open = || {
            spawn_membership_cloud_restriction(
                "active",
                200,
                Restriction::Rows(vec![(coll(1), false)]),
                typed(&[1, 2]),
                colls(&[2]),
                vec![],
                vec![],
            )
        };
        reconcile_against(open().await, &ns, &st).await;
        assert!(ns.get_node(&coll(1)).await.unwrap().is_some(), "open: kept");

        // The person is added back: the edge reads again, nothing to ask.
        let calls: RestrictionCalls = Arc::default();
        let member = spawn_membership_cloud_recording(
            "active",
            200,
            Restriction::Rows(vec![(coll(1), true)]),
            calls.clone(),
            typed(&[1, 2]),
            colls(&[1, 2]),
            vec![],
            vec![],
        )
        .await;
        reconcile_against(member, &ns, &st).await;
        assert!(
            ns.get_node(&coll(1)).await.unwrap().is_some(),
            "re-added: kept"
        );
        assert!(
            calls.lock().unwrap().is_empty(),
            "a member is never asked about"
        );

        // Restricted again and the person is not a member: dropped.
        let cloud = spawn_membership_cloud_restriction(
            "active",
            200,
            Restriction::Rows(vec![(coll(1), true)]),
            typed(&[1, 2]),
            colls(&[2]),
            vec![],
            vec![],
        )
        .await;
        reconcile_against(cloud, &ns, &st).await;
        assert!(
            ns.get_node(&coll(1)).await.unwrap().is_none(),
            "restricted: dropped"
        );
        assert_eq!(st.lock().await.known_collections(), colls(&[2]));
    }

    /// No answer that says `restricted` keeps the collection: a tenant without
    /// migration 34 (404), a server error, an answer that is not an array, and an id
    /// the function returns no row for.
    #[tokio::test]
    async fn no_restricted_answer_keeps_the_collection() {
        let cases: Vec<(&str, Restriction)> = vec![
            ("404 no migration 34", Restriction::Http(404)),
            ("500", Restriction::Http(500)),
            ("401", Restriction::Http(401)),
            ("garbage body", Restriction::Garbage),
            ("no row", Restriction::Rows(vec![])),
            (
                "a row for another id only",
                Restriction::Rows(vec![(coll(9), true)]),
            ),
        ];
        for (name, restriction) in cases {
            let dir = tempfile::tempdir().unwrap();
            let (ns, st) = filed_fixture(dir.path(), &[1, 2], &[(1, &[1])]).await;
            let cloud = spawn_membership_cloud_restriction(
                "active",
                200,
                restriction,
                typed(&[1, 2]),
                colls(&[2]),
                vec![],
                vec![],
            )
            .await;

            reconcile_against(cloud, &ns, &st).await;

            assert!(
                ns.get_node(&coll(1)).await.unwrap().is_some(),
                "{name}: kept"
            );
            assert!(
                ns.get_node(&member_note(0, 1)).await.unwrap().is_some(),
                "{name}: its document is kept"
            );
            assert_eq!(
                st.lock().await.known_collections(),
                colls(&[1, 2]),
                "{name}: stays known, asked again next reconnect"
            );
        }
    }

    /// One reconcile, several candidates: only the one answered `true` goes. The
    /// one still joined and a sub-collection are never asked about.
    #[tokio::test]
    async fn a_mixed_batch_drops_only_the_restricted_collection() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = filed_fixture(
            dir.path(),
            &[1, 2, 3, 4, 5, 6],
            &[(1, &[1]), (2, &[2]), (3, &[3])],
        )
        .await;
        let calls: RestrictionCalls = Arc::default();
        let cloud = spawn_membership_cloud_recording(
            "active",
            200,
            // 1 restricted; 2 open; 3 has no row (unreadable); 4-6 are joined.
            Restriction::Rows(vec![(coll(1), true), (coll(2), false)]),
            calls.clone(),
            typed(&[1, 2, 3, 4, 5, 6]),
            colls(&[4, 5, 6]),
            vec![],
            vec![],
        )
        .await;

        reconcile_against(cloud, &ns, &st).await;

        assert!(
            ns.get_node(&coll(1)).await.unwrap().is_none(),
            "restricted: dropped"
        );
        assert!(ns.get_node(&member_note(0, 1)).await.unwrap().is_none());
        for n in [2, 3] {
            assert!(ns.get_node(&coll(n)).await.unwrap().is_some(), "{n} kept");
        }
        assert_eq!(st.lock().await.known_collections(), colls(&[2, 3, 4, 5, 6]));
        let asked: Vec<String> = calls.lock().unwrap().iter().flatten().cloned().collect();
        assert_eq!(
            asked,
            colls(&[1, 2, 3]),
            "only the three candidates are asked"
        );
    }

    /// The person's own private collection reads restricted before their own edge
    /// exists; it is never dropped for a missing edge, whatever the answer.
    #[tokio::test]
    async fn an_owned_private_collection_without_its_edge_yet_is_not_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = membership_fixture(dir.path(), &[&coll(1), &coll(2)]).await;
        st.lock().await.set_bound_person_id(ME, "uid-me");
        private_row(&ns, &coll(1), ME).await;
        ns.create_node(Node::new_with_id(
            coll(2),
            "collection".into(),
            "a collection".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        let cloud = spawn_membership_cloud(typed(&[1, 2]), colls(&[2]), vec![], vec![]).await;

        reconcile_against(cloud, &ns, &st).await;

        assert!(
            ns.get_node(&coll(1)).await.unwrap().is_some(),
            "own collection stays"
        );
        assert_eq!(st.lock().await.known_collections(), colls(&[1, 2]));
    }

    /// A sub-collection (filed under another collection) is judged by the probe alone:
    /// its own membership edge may be gone while the parent still grants it.
    #[tokio::test]
    async fn a_sub_collection_the_probe_returns_is_kept_without_its_own_membership() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = filed_fixture(dir.path(), &[1, 2], &[]).await;
        ns.create_relationship(&coll(2), "member_of", &coll(1), serde_json::json!({}))
            .await
            .unwrap();
        // Member of collection 1 only; both rows readable (2 through its parent).
        let cloud = spawn_membership_cloud(typed(&[1, 2]), colls(&[1]), vec![], vec![]).await;

        reconcile_against(cloud, &ns, &st).await;

        assert!(ns.get_node(&coll(2)).await.unwrap().is_some());
        assert_eq!(st.lock().await.known_collections(), colls(&[1, 2]));
    }

    /// An unsound probe answer (nothing returned) drops nothing while the membership
    /// read is unchanged: the probe is the only evidence of hidden rows.
    #[tokio::test]
    async fn an_empty_probe_drops_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = filed_fixture(dir.path(), &[1, 2], &[(1, &[1])]).await;
        let cloud = spawn_membership_cloud(vec![], colls(&[1, 2]), vec![], vec![]).await;

        reconcile_against(cloud, &ns, &st).await;

        assert!(ns.get_node(&coll(1)).await.unwrap().is_some());
        assert!(ns.get_node(&member_note(0, 1)).await.unwrap().is_some());
    }

    async fn private_row(ns: &Arc<NodeService>, id: &str, owner: &str) {
        ns.create_node(Node::new_with_id(
            id.into(),
            "collection".into(),
            "AI chats".into(),
            nodespace_sync::node_kinds::with_owner_person_id(&serde_json::json!({}), owner)
                .unwrap(),
        ))
        .await
        .unwrap();
    }

    async fn bound_fixture(
        dir: &std::path::Path,
    ) -> (Arc<NodeService>, Arc<Mutex<SyncStateManager>>) {
        let (ns, st) = filed_fixture(dir, &[1], &[]).await;
        st.lock().await.set_bound_person_id(ME, "uid-me");
        (ns, st)
    }

    /// Another person's private collection row, pulled before the cloud hid it, is
    /// dropped when the probe no longer returns it. The person's own private row stays.
    #[tokio::test]
    async fn another_persons_private_row_the_probe_does_not_return_is_pruned() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = bound_fixture(dir.path()).await;
        private_row(&ns, OTHERS_PRIVATE, OTHER).await;
        private_row(&ns, MY_PRIVATE, ME).await;
        // The probe returns neither private row; only the owner field tells them apart.
        let cloud = spawn_membership_cloud(typed(&[1]), colls(&[1]), vec![], vec![]).await;

        reconcile_against(cloud, &ns, &st).await;

        assert!(ns.get_node(OTHERS_PRIVATE).await.unwrap().is_none());
        assert!(ns.get_node(MY_PRIVATE).await.unwrap().is_some());
        assert!(ns.get_node(&coll(1)).await.unwrap().is_some());
        assert_eq!(st.lock().await.known_collections(), colls(&[1]));
    }

    /// An admin or the workspace owner still receives other people's private rows: a
    /// row the probe returns is kept.
    #[tokio::test]
    async fn a_private_row_the_probe_returns_to_an_admin_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = bound_fixture(dir.path()).await;
        private_row(&ns, OTHERS_PRIVATE, OTHER).await;
        let rows = vec![
            (coll(1), "collection".to_string()),
            (OTHERS_PRIVATE.to_string(), "collection".to_string()),
        ];
        let cloud = spawn_membership_cloud(rows, colls(&[1]), vec![], vec![]).await;

        reconcile_against(cloud, &ns, &st).await;

        assert!(ns.get_node(OTHERS_PRIVATE).await.unwrap().is_some());
    }

    /// An empty probe answer is no evidence the row is hidden: nothing is pruned.
    #[tokio::test]
    async fn an_empty_probe_prunes_no_private_row() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = bound_fixture(dir.path()).await;
        private_row(&ns, OTHERS_PRIVATE, OTHER).await;
        let cloud = spawn_membership_cloud(vec![], colls(&[1]), vec![], vec![]).await;

        reconcile_against(cloud, &ns, &st).await;

        assert!(ns.get_node(OTHERS_PRIVATE).await.unwrap().is_some());
    }

    /// A private row of another person that holds something the person wrote or filed
    /// is kept even when the probe hides it: the prune takes bare rows only.
    #[tokio::test]
    async fn another_persons_private_row_holding_local_content_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = bound_fixture(dir.path()).await;
        private_row(&ns, OTHERS_PRIVATE, OTHER).await;
        let note = member_note(0, 9);
        ns.create_node(Node::new_with_id(
            note.clone(),
            "text".into(),
            "mine".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_relationship(&note, "member_of", OTHERS_PRIVATE, serde_json::json!({}))
            .await
            .unwrap();
        let cloud = spawn_membership_cloud(typed(&[1]), colls(&[1]), vec![], vec![]).await;

        reconcile_against(cloud, &ns, &st).await;

        assert!(ns.get_node(OTHERS_PRIVATE).await.unwrap().is_some());
        assert!(ns.get_node(&note).await.unwrap().is_some());
    }

    // ── review follow-ups: edges not known, journal, guards, probe failure, echo ──

    /// Root status comes from local edges. When they are not known to be complete (a
    /// sub-collection's parent edge may not have arrived), the probe alone judges, so
    /// a collection the person lost their own edge on is kept.
    #[tokio::test]
    async fn a_collection_is_not_judged_a_root_while_the_local_edges_are_incomplete() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = filed_fixture(dir.path(), &[1, 2], &[(1, &[1])]).await;
        // No local parent edge on collection 1 (as if not pulled yet); the person's own
        // edge on it is gone but the probe still returns it (reachable via its parent).
        let cloud = spawn_membership_cloud(typed(&[1, 2]), colls(&[2]), vec![], vec![]).await;

        reconcile_against_edges(cloud, &ns, &st, false).await;

        assert!(ns.get_node(&coll(1)).await.unwrap().is_some());
        assert!(ns.get_node(&member_note(0, 1)).await.unwrap().is_some());
        assert_eq!(st.lock().await.known_collections(), colls(&[1, 2]));
    }

    /// A document with text no sync has seen, filed into a collection the person was
    /// removed from, is saved to the conflict journal before it goes.
    #[tokio::test]
    async fn a_dropped_top_level_collections_unsynced_document_is_journaled() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = filed_fixture(dir.path(), &[1, 2], &[]).await;
        let doc = member_note(0, 1);
        ns.create_node(Node::new_with_id(
            doc.clone(),
            "text".into(),
            "my unsent words".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_relationship(&doc, "member_of", &coll(1), serde_json::json!({}))
            .await
            .unwrap();
        let journal = Arc::new(nodespace_sync::conflict_journal::ConflictJournal::at(
            dir.path().join("journal.jsonl"),
            nodespace_sync::conflict_journal::ConflictJournal::DEFAULT_MAX_BYTES,
            nodespace_sync::conflict_journal::notice_channel(),
        ));
        let cloud = spawn_membership_cloud(typed(&[1, 2]), colls(&[2]), vec![], vec![]).await;

        super::super::apply::with_task_journal(journal.clone(), reconcile_against(cloud, &ns, &st))
            .await;

        assert!(ns.get_node(&doc).await.unwrap().is_none(), "dropped");
        let rows = journal.read_all();
        assert!(
            rows.iter().any(|r| r.node_id == doc
                && r.losing_content.as_deref() == Some("my unsent words")),
            "the text is in the journal: {rows:?}"
        );
    }

    /// A read that drops most of the known set trips the wholesale guard: the new
    /// removal rule is held with the rest of the losses.
    #[tokio::test]
    async fn a_mass_top_level_removal_is_held_by_the_wholesale_guard() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = known_collections_with_notes(dir.path(), &[1, 2, 3, 4, 5]).await;
        let cloud =
            spawn_membership_cloud(typed(&[1, 2, 3, 4, 5]), colls(&[5]), vec![], vec![]).await;

        reconcile_against(cloud, &ns, &st).await;

        for n in 1..=5 {
            assert!(holds(&ns, n).await, "collection {n} must stay");
        }
        assert_eq!(st.lock().await.known_collections(), colls(&[1, 2, 3, 4, 5]));
    }

    /// While the losses are held the prune waits too, even though a gain makes the
    /// reconcile run on past the early return.
    #[tokio::test]
    async fn the_prune_waits_while_the_losses_are_held() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = known_collections_with_notes(dir.path(), &[1, 2, 3, 4, 5]).await;
        st.lock().await.set_bound_person_id(ME, "uid-me");
        private_row(&ns, OTHERS_PRIVATE, OTHER).await;
        let cloud =
            spawn_membership_cloud(typed(&[1, 2, 3, 4, 5, 6]), colls(&[5, 6]), vec![], vec![])
                .await;

        reconcile_against(cloud, &ns, &st).await;

        assert!(ns.get_node(OTHERS_PRIVATE).await.unwrap().is_some());
        for n in 1..=5 {
            assert!(holds(&ns, n).await);
        }
    }

    /// A failed probe keeps every loss: membership no longer lists collection 1 (it
    /// may be a sub-collection whose own edge is gone but still reachable through its
    /// parent), the probe answers 500 and cannot tell, so nothing is dropped and the
    /// known set is unchanged. The foreign private row is not pruned either.
    #[tokio::test]
    async fn a_failed_probe_drops_and_prunes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = filed_fixture(dir.path(), &[1, 2], &[(1, &[1])]).await;
        st.lock().await.set_bound_person_id(ME, "uid-me");
        private_row(&ns, OTHERS_PRIVATE, OTHER).await;
        let cloud =
            spawn_membership_cloud_full("active", 500, typed(&[1, 2]), colls(&[2]), vec![], vec![])
                .await;

        reconcile_against(cloud, &ns, &st).await;

        assert!(ns.get_node(OTHERS_PRIVATE).await.unwrap().is_some());
        assert!(ns.get_node(&coll(2)).await.unwrap().is_some());
        assert!(
            ns.get_node(&coll(1)).await.unwrap().is_some(),
            "a loss waits for a clean probe, it is not dropped on no evidence"
        );
        assert_eq!(st.lock().await.known_collections(), colls(&[1, 2]));
        assert!(
            st.lock().await.collection_probe_failing(),
            "the failed probe opened a failure streak"
        );
    }

    /// The kept loss is still pending: the next clean probe (collection 1 hidden,
    /// not a member any more) drops it.
    #[tokio::test]
    async fn a_loss_kept_through_a_failed_probe_drops_on_the_next_clean_one() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = filed_fixture(dir.path(), &[1, 2], &[(1, &[1])]).await;
        let failing =
            spawn_membership_cloud_full("active", 500, typed(&[1, 2]), colls(&[2]), vec![], vec![])
                .await;
        reconcile_against(failing, &ns, &st).await;
        assert!(ns.get_node(&coll(1)).await.unwrap().is_some());
        assert!(st.lock().await.collection_probe_failing());

        let clean = spawn_membership_cloud(typed(&[2]), colls(&[2]), vec![], vec![]).await;
        reconcile_against(clean, &ns, &st).await;
        assert!(
            !st.lock().await.collection_probe_failing(),
            "a clean probe ends the failure streak"
        );

        assert!(ns.get_node(&coll(1)).await.unwrap().is_none());
        assert_eq!(st.lock().await.known_collections(), colls(&[2]));
    }

    /// A failed probe still applies gains: they are additive.
    #[tokio::test]
    async fn a_failed_probe_still_applies_a_gain() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = filed_fixture(dir.path(), &[1], &[]).await;
        let cloud =
            spawn_membership_cloud_full("active", 500, typed(&[1]), colls(&[1, 7]), vec![], vec![])
                .await;

        reconcile_against(cloud, &ns, &st).await;

        assert!(st.lock().await.known_collections().contains(&coll(7)));
        assert!(ns.get_node(&coll(1)).await.unwrap().is_some());
    }

    /// Everything the new rule and the prune delete is applied as the sync service:
    /// nothing reaches the push stream and no delete is owed to the cloud. A person's
    /// own delete through an ordinary handle is seen by the same subscription.
    #[tokio::test]
    async fn the_new_rule_and_the_prune_queue_nothing_to_push() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = filed_fixture(dir.path(), &[1, 2], &[(1, &[1])]).await;
        st.lock().await.set_bound_person_id(ME, "uid-me");
        private_row(&ns, OTHERS_PRIVATE, OTHER).await;
        let mut push_rx = ns.subscribe_to_events();
        let cloud = spawn_membership_cloud(typed(&[1, 2]), colls(&[2]), vec![], vec![]).await;

        reconcile_against(cloud, &ns, &st).await;

        assert!(ns.get_node(&coll(1)).await.unwrap().is_none(), "dropped");
        assert!(
            ns.get_node(OTHERS_PRIVATE).await.unwrap().is_none(),
            "pruned"
        );
        let mut pushed = Vec::new();
        // The push path skips an event labelled with the sync service's own origin.
        while let Ok(env) = push_rx.try_recv() {
            if !nodespace_sync::echo::EchoGuard::is_own_event(
                env.metadata.source_client_id.as_deref(),
            ) {
                pushed.push(format!("{:?}", env.event));
            }
        }
        assert!(pushed.is_empty(), "nothing is pushed: {pushed:?}");
        assert!(st.lock().await.pending_deletes().is_empty());

        // Control: an ordinary delete is visible to the same subscription.
        let ctl = member_note(0, 7);
        ns.create_node(Node::new_with_id(
            ctl.clone(),
            "text".into(),
            "x".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        let user = Arc::new(ns.with_client("user"));
        user.delete_node_unchecked(&ctl).await.unwrap();
        let mut seen = false;
        while let Ok(env) = push_rx.try_recv() {
            seen |= matches!(env.event, nodespace_core::DomainEvent::NodeDeleted { .. })
                && !nodespace_sync::echo::EchoGuard::is_own_event(
                    env.metadata.source_client_id.as_deref(),
                );
        }
        assert!(seen, "the subscription does see an ordinary delete");
    }

    // ── a collection the person never joined, restricted without them since ──

    /// The person is a member of collection 2 only (known). Collection 1 was open when
    /// this device pulled it, so the person never joined it and it is not known: a
    /// document filed into it (with a child), the owner's roster edge on it, and a link
    /// from a document of collection 2 to the document of collection 1.
    async fn unjoined_fixture(
        dir: &std::path::Path,
    ) -> (Arc<NodeService>, Arc<Mutex<SyncStateManager>>) {
        let (ns, st) = membership_fixture(dir, &[&coll(2)]).await;
        for n in [1, 2] {
            ns.create_node(Node::new_with_id(
                coll(n),
                "collection".into(),
                "a collection".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
            // The document of collection 2 links to the one of collection 1.
            let content = if n == 2 {
                format!("see [it](nodespace://{})", member_note(0, 1))
            } else {
                "filed note".to_string()
            };
            ns.create_node(Node::new_with_id(
                member_note(0, n),
                "text".into(),
                content,
                serde_json::json!({}),
            ))
            .await
            .unwrap();
            ns.create_relationship(
                &member_note(0, n),
                "member_of",
                &coll(n),
                serde_json::json!({}),
            )
            .await
            .unwrap();
        }
        ns.create_node(Node::new_with_id(
            member_note(0, 3),
            "text".into(),
            "under the filed note".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_parent_edge(&member_note(0, 3), &member_note(0, 1), InsertPosition::End)
            .await
            .unwrap();
        ns.create_node(Node::new_with_id(
            OTHER.into(),
            "person".into(),
            String::new(),
            serde_json::json!({ "first_name": "The", "last_name": "Owner" }),
        ))
        .await
        .unwrap();
        ns.create_relationship(OTHER, "member_of", &coll(1), serde_json::json!({}))
            .await
            .unwrap();
        assert_eq!(
            ns.store()
                .get_outgoing_mentions(&member_note(0, 2))
                .await
                .unwrap(),
            vec![member_note(0, 1)],
            "the link is held"
        );
        st.lock().await.set_bound_person_id(ME, "uid-me");
        (ns, st)
    }

    /// The cloud of [`unjoined_fixture`]: both collection rows readable, the person a
    /// member of collection 2 only, collection 1 answered `restricted` as given.
    async fn unjoined_cloud(
        restriction: Restriction,
        calls: RestrictionCalls,
        current: &[u8],
    ) -> String {
        spawn_membership_cloud_recording(
            "active",
            200,
            restriction,
            calls,
            typed(&[1, 2]),
            colls(current),
            vec![],
            vec![],
        )
        .await
    }

    /// Restricted without the person: after the reconnect the device holds neither the
    /// collection, nor what was filed into it or under that, nor any edge touching them
    /// (the owner's roster edge, the link from a document the person still reads). The
    /// person, the collection they belong to and its document stay; nothing is pushed.
    #[tokio::test]
    async fn a_collection_restricted_without_the_person_leaves_the_device() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = unjoined_fixture(dir.path()).await;
        let mut push_rx = ns.subscribe_to_events();
        let calls: RestrictionCalls = Arc::default();
        let cloud = unjoined_cloud(
            Restriction::Rows(vec![(coll(1), true)]),
            calls.clone(),
            &[2],
        )
        .await;

        reconcile_against(cloud, &ns, &st).await;

        for gone in [coll(1), member_note(0, 1), member_note(0, 3)] {
            assert!(
                ns.get_node(&gone).await.unwrap().is_none(),
                "{gone} removed"
            );
        }
        assert!(
            ns.get_node(OTHER).await.unwrap().is_some(),
            "the person stays"
        );
        assert!(
            ns.store()
                .get_node_memberships(OTHER)
                .await
                .unwrap()
                .is_empty(),
            "the roster edge on the restricted collection is gone"
        );
        let links = ns
            .store()
            .get_outgoing_mentions(&member_note(0, 2))
            .await
            .unwrap();
        assert!(links.is_empty(), "the link into it is gone: {links:?}");
        assert!(ns.get_node(&coll(2)).await.unwrap().is_some());
        assert!(ns.get_node(&member_note(0, 2)).await.unwrap().is_some());
        assert_eq!(st.lock().await.known_collections(), colls(&[2]));
        assert_eq!(
            calls.lock().unwrap().concat(),
            colls(&[1]),
            "only the collection never joined is asked about"
        );
        let mut pushed = Vec::new();
        while let Ok(env) = push_rx.try_recv() {
            if !nodespace_sync::echo::EchoGuard::is_own_event(
                env.metadata.source_client_id.as_deref(),
            ) {
                pushed.push(format!("{:?}", env.event));
            }
        }
        assert!(pushed.is_empty(), "nothing is pushed: {pushed:?}");
        assert!(st.lock().await.pending_deletes().is_empty());
    }

    /// Text written here into the restricted collection and never sent is saved to the
    /// conflict journal (a Saved copy) before the document goes.
    #[tokio::test]
    async fn unsent_text_in_a_collection_restricted_without_the_person_is_journaled() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = unjoined_fixture(dir.path()).await;
        let mine = member_note(0, 4);
        ns.create_node(Node::new_with_id(
            mine.clone(),
            "text".into(),
            "my unsent words".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        ns.create_relationship(&mine, "member_of", &coll(1), serde_json::json!({}))
            .await
            .unwrap();
        let journal = Arc::new(nodespace_sync::conflict_journal::ConflictJournal::at(
            dir.path().join("journal.jsonl"),
            nodespace_sync::conflict_journal::ConflictJournal::DEFAULT_MAX_BYTES,
            nodespace_sync::conflict_journal::notice_channel(),
        ));
        let cloud = unjoined_cloud(
            Restriction::Rows(vec![(coll(1), true)]),
            Arc::default(),
            &[2],
        )
        .await;

        super::super::apply::with_task_journal(journal.clone(), reconcile_against(cloud, &ns, &st))
            .await;

        assert!(ns.get_node(&mine).await.unwrap().is_none(), "dropped");
        let rows = journal.read_all();
        assert!(
            rows.iter().any(
                |r| r.node_id == mine && r.losing_content.as_deref() == Some("my unsent words")
            ),
            "the text is in the journal: {rows:?}"
        );
    }

    /// Everything short of "restricted, and the person not in it" keeps the collection
    /// and its content: open, no row, a failed call, the person a member (the owner who
    /// restricted it: never asked), the local edges not complete, a failed probe.
    #[tokio::test]
    async fn a_collection_never_joined_is_kept_unless_restricted_without_the_person() {
        let cases: Vec<(&str, Restriction, &[u8], bool, u16)> = vec![
            (
                "open",
                Restriction::Rows(vec![(coll(1), false)]),
                &[2],
                true,
                200,
            ),
            ("no row", Restriction::Rows(vec![]), &[2], true, 200),
            ("404", Restriction::Http(404), &[2], true, 200),
            ("garbage", Restriction::Garbage, &[2], true, 200),
            (
                "a member of it",
                Restriction::AllRestricted,
                &[1, 2],
                true,
                200,
            ),
            (
                "edges incomplete",
                Restriction::AllRestricted,
                &[2],
                false,
                200,
            ),
            ("probe failed", Restriction::AllRestricted, &[2], true, 500),
        ];
        for (name, restriction, current, edges_complete, probe_http) in cases {
            let dir = tempfile::tempdir().unwrap();
            let (ns, st) = unjoined_fixture(dir.path()).await;
            let cloud = spawn_membership_cloud_restriction(
                "active",
                probe_http,
                restriction,
                typed(&[1, 2]),
                colls(current),
                vec![],
                vec![],
            )
            .await;

            reconcile_against_edges(cloud, &ns, &st, edges_complete).await;

            for kept in [coll(1), member_note(0, 1), member_note(0, 3)] {
                assert!(
                    ns.get_node(&kept).await.unwrap().is_some(),
                    "{name}: {kept} kept"
                );
            }
        }
    }

    /// A private collection is never asked about by this rule: the person's own reads
    /// restricted before its edge exists.
    #[tokio::test]
    async fn a_private_collection_is_not_asked_about_as_never_joined() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = unjoined_fixture(dir.path()).await;
        private_row(&ns, MY_PRIVATE, ME).await;
        let calls: RestrictionCalls = Arc::default();
        let cloud = unjoined_cloud(Restriction::AllRestricted, calls.clone(), &[2]).await;

        reconcile_against(cloud, &ns, &st).await;

        assert!(ns.get_node(MY_PRIVATE).await.unwrap().is_some());
        assert!(!calls
            .lock()
            .unwrap()
            .concat()
            .contains(&MY_PRIVATE.to_string()));
    }

    fn cloud_node(id: String, ty: &str, seq: i64) -> serde_json::Value {
        serde_json::json!({
            "id": id, "node_type": ty, "content": "back", "properties": {},
            "version": 1, "modified_at": "2026-01-01T00:00:00Z",
            "sync_seq": seq, "is_deleted": false
        })
    }

    fn cloud_edge(n: u8, ty: &str, from: String, to: String, seq: i64) -> serde_json::Value {
        serde_json::json!({
            "id": format!("00000000-0000-4000-8000-0000000005{n:02x}"), "in_node": from,
            "out_node": to, "relationship_type": ty, "properties": {}, "sync_seq": seq
        })
    }

    /// The workspace's rows of collection 1 of [`unjoined_fixture`] once it is open again:
    /// the collection, the document filed into it, the child under that, the edges between
    /// them, and a link into it from the document of collection 2.
    fn reopened_rows() -> Vec<serde_json::Value> {
        vec![
            cloud_node(coll(1), "collection", 10),
            cloud_node(member_note(0, 1), "text", 11),
            cloud_node(member_note(0, 3), "text", 12),
            cloud_edge(1, "member_of", coll(1), member_note(0, 1), 20),
            cloud_edge(2, "has_child", member_note(0, 1), member_note(0, 3), 21),
            cloud_edge(3, "mentions", member_note(0, 2), member_note(0, 1), 22),
        ]
    }

    /// [`unjoined_fixture`] after a reconnect that found collection 1 restricted without
    /// the person: dropped and on record.
    async fn restricted_away(
        dir: &std::path::Path,
    ) -> (Arc<NodeService>, Arc<Mutex<SyncStateManager>>) {
        let (ns, st) = unjoined_fixture(dir).await;
        let restricted = unjoined_cloud(
            Restriction::Rows(vec![(coll(1), true)]),
            Arc::default(),
            &[2],
        )
        .await;
        reconcile_against(restricted, &ns, &st).await;
        assert!(ns.get_node(&member_note(0, 1)).await.unwrap().is_none());
        assert_eq!(st.lock().await.restricted_away_collections(), colls(&[1]));
        (ns, st)
    }

    /// Collection 1, its document and the child are here again, filed and placed.
    async fn assert_collection_one_back(ns: &Arc<NodeService>) {
        for back in [coll(1), member_note(0, 1), member_note(0, 3)] {
            assert!(ns.get_node(&back).await.unwrap().is_some(), "{back} back");
        }
        assert_eq!(
            ns.store()
                .get_node_memberships(&member_note(0, 1))
                .await
                .unwrap(),
            vec![coll(1)],
            "filed into the collection again"
        );
        assert_eq!(
            ns.get_parent(&member_note(0, 3))
                .await
                .unwrap()
                .map(|p| p.id),
            Some(member_note(0, 1)),
            "under its parent again"
        );
        assert_eq!(
            ns.store()
                .get_outgoing_mentions(&member_note(0, 2))
                .await
                .unwrap(),
            vec![member_note(0, 1)],
            "the link from a document outside it is back"
        );
    }

    /// No read of the whole workspace from the start: neither nodes nor edges are read
    /// by `sync_seq`.
    fn assert_no_full_pull(requests: &RequestLog) {
        let full: Vec<String> = requests
            .lock()
            .unwrap()
            .iter()
            .filter(|t| t.contains("sync_seq=") || t.contains("order=sync_seq"))
            .cloned()
            .collect();
        assert!(full.is_empty(), "no full pull: {full:?}");
    }

    /// Restricted without the person (dropped), then opened to everyone again: opening it
    /// changes only its own row, so the next reconnect walks it and pulls its content and
    /// edges again, without a full pull (the cloud's reachability answer is empty: the
    /// person is not a member), and takes it off the record. It does not become known.
    #[tokio::test]
    async fn a_collection_restricted_away_then_opened_again_comes_back_with_its_edges() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = restricted_away(dir.path()).await;
        let requests: RequestLog = Arc::default();
        let reopened = spawn_membership_cloud_logged(
            "active",
            200,
            Restriction::Rows(vec![(coll(1), false)]),
            Arc::default(),
            requests.clone(),
            typed(&[1, 2]),
            colls(&[2]),
            vec![],
            reopened_rows(),
        )
        .await;

        reconcile_against(reopened, &ns, &st).await;

        assert_collection_one_back(&ns).await;
        assert!(st.lock().await.restricted_away_collections().is_empty());
        assert_eq!(st.lock().await.known_collections(), colls(&[2]));
        assert_no_full_pull(&requests);
    }

    /// A real gain in the same reconnect as a re-open: the gained collection is caught up
    /// (the reachability answer names its content only), and the re-opened one still comes
    /// back by its own walk.
    #[tokio::test]
    async fn a_reopen_and_a_gain_in_one_reconnect_both_arrive() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = restricted_away(dir.path()).await;
        let mut rows = reopened_rows();
        rows.push(cloud_node(coll(8), "collection", 30));
        rows.push(cloud_node(member_note(0, 8), "text", 31));
        let cloud = spawn_membership_cloud_restriction(
            "active",
            200,
            Restriction::Rows(vec![(coll(1), false)]),
            typed(&[1, 2, 8]),
            colls(&[2, 8]),
            vec![coll(8), member_note(0, 8)],
            rows,
        )
        .await;

        reconcile_against(cloud, &ns, &st).await;

        assert!(
            ns.get_node(&member_note(0, 8)).await.unwrap().is_some(),
            "gained"
        );
        assert_collection_one_back(&ns).await;
        assert!(st.lock().await.restricted_away_collections().is_empty());
        assert_eq!(st.lock().await.known_collections(), colls(&[2, 8]));
    }

    /// The person is added to a collection on record: it is caught up as a gained
    /// collection (the cloud's reachability answer covers it now), becomes known, and
    /// leaves the record.
    #[tokio::test]
    async fn a_collection_restricted_away_that_the_person_joins_is_gained_and_leaves_the_record() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = restricted_away(dir.path()).await;
        let cloud = spawn_membership_cloud_restriction(
            "active",
            200,
            Restriction::Rows(vec![(coll(1), true)]),
            typed(&[1, 2]),
            colls(&[1, 2]),
            vec![coll(1), member_note(0, 1), member_note(0, 3)],
            reopened_rows(),
        )
        .await;

        reconcile_against(cloud, &ns, &st).await;

        assert_collection_one_back(&ns).await;
        assert_eq!(st.lock().await.known_collections(), colls(&[1, 2]));
        assert!(st.lock().await.restricted_away_collections().is_empty());
    }

    /// A re-open pull that fails part-way (an edge read refused) keeps the collection on
    /// record, and the next reconnect brings it back.
    #[tokio::test]
    async fn a_reopen_pull_that_fails_keeps_the_record_until_it_succeeds() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = restricted_away(dir.path()).await;
        let reopen = |rows| {
            spawn_membership_cloud_restriction(
                "active",
                200,
                Restriction::Rows(vec![(coll(1), false)]),
                typed(&[1, 2]),
                colls(&[2]),
                vec![],
                rows,
            )
        };
        let mut failing = reopened_rows();
        failing.push(failing_edge_reads());
        reconcile_against(reopen(failing).await, &ns, &st).await;
        assert_eq!(
            st.lock().await.restricted_away_collections(),
            colls(&[1]),
            "kept on record"
        );

        reconcile_against(reopen(reopened_rows()).await, &ns, &st).await;
        assert_collection_one_back(&ns).await;
        assert!(st.lock().await.restricted_away_collections().is_empty());
    }

    /// A cloud that opened collection 1 again, answering edge reads as `rows` (plus the
    /// mock's knobs), logging requests in `requests`.
    async fn reopen_cloud_with(
        rows: Vec<serde_json::Value>,
        restriction: Restriction,
        requests: RequestLog,
    ) -> String {
        spawn_membership_cloud_logged(
            "active",
            200,
            restriction,
            Arc::default(),
            requests,
            typed(&[1, 2]),
            colls(&[2]),
            vec![],
            rows,
        )
        .await
    }

    fn open_one() -> Restriction {
        Restriction::Rows(vec![(coll(1), false)])
    }

    /// A collection with more documents than one page holds, read from a server answering
    /// the floor at most: the first page comes back full, so the re-open pull reads on past
    /// it, and the document on the second page arrives too.
    #[tokio::test]
    async fn a_reopen_pull_reads_on_past_a_full_page() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = restricted_away(dir.path()).await;
        let mut rows = reopened_rows();
        rows.extend(filed_fillers(FLOOR));
        rows.push(max_rows(FLOOR));
        let requests = RequestLog::default();

        reconcile_against(
            reopen_cloud_with(rows, open_one(), requests.clone()).await,
            &ns,
            &st,
        )
        .await;

        assert_collection_one_back(&ns).await;
        assert!(st.lock().await.restricted_away_collections().is_empty());
        let paged: Vec<String> = requests
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.starts_with("/rest/v1/relationships") && r.contains("id=gt."))
            .cloned()
            .collect();
        // Each read of the collection's edges (its own, then the whole tree's) reads one more
        // page, after the last row of its full first one, and no other.
        assert!(!paged.is_empty(), "the read went on past the full page");
        let after_full = format!("id=gt.00000000-0000-4000-8000-0000000{:05x}", FLOOR - 1);
        assert!(paged.iter().all(|r| r.contains(&after_full)), "{paged:#?}");
    }

    /// Edge reads that come back with fewer rows than the floor are complete: each takes one
    /// statement, with no further page.
    #[tokio::test]
    async fn a_reopen_pull_takes_a_short_page_as_the_whole_answer() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = restricted_away(dir.path()).await;
        let requests = RequestLog::default();

        reconcile_against(
            reopen_cloud_with(reopened_rows(), open_one(), requests.clone()).await,
            &ns,
            &st,
        )
        .await;

        assert_collection_one_back(&ns).await;
        let sent = requests.lock().unwrap();
        let by_end: Vec<&String> = sent
            .iter()
            .filter(|r| {
                r.starts_with("/rest/v1/relationships")
                    && (r.contains("in_node=") || r.contains("out_node="))
            })
            .collect();
        assert!(!by_end.is_empty());
        assert!(
            by_end.iter().all(|r| !r.contains("id=gt.")),
            "no page after a short one: {by_end:?}"
        );
        assert!(by_end.iter().all(|r| r.contains(&format!("limit={FLOOR}"))));
    }

    /// An edge read the server does not page (it answers the first full page again after
    /// the `id=gt.` bound) cannot be told complete, and does not loop: the collection stays
    /// on record.
    #[tokio::test]
    async fn a_reopen_pull_whose_server_does_not_page_keeps_the_record() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = restricted_away(dir.path()).await;
        let mut rows = reopened_rows();
        rows.extend(filed_fillers(FLOOR));
        rows.push(max_rows(FLOOR));
        rows.push(repeats_pages());

        // Bounded in time: a read that does not notice the repeat would loop for ever.
        tokio::time::timeout(
            std::time::Duration::from_secs(60),
            reconcile_against(
                reopen_cloud_with(rows, open_one(), Arc::default()).await,
                &ns,
                &st,
            ),
        )
        .await
        .expect("the read ends");

        assert_eq!(st.lock().await.restricted_away_collections(), colls(&[1]));
    }

    /// A row of the re-opened collection that does not apply keeps it on record.
    #[tokio::test]
    async fn a_reopen_pull_with_a_row_that_does_not_apply_keeps_the_record() {
        use super::super::apply::FAIL_NODE_CREATES;
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = restricted_away(dir.path()).await;
        FAIL_NODE_CREATES.with(|f| {
            *f.borrow_mut() = Some((member_note(0, 1), || {
                NodeServiceError::QueryFailed("the store is busy".into())
            }))
        });

        reconcile_against(
            reopen_cloud_with(reopened_rows(), open_one(), Arc::default()).await,
            &ns,
            &st,
        )
        .await;
        FAIL_NODE_CREATES.with(|f| *f.borrow_mut() = None);

        assert_eq!(st.lock().await.restricted_away_collections(), colls(&[1]));
    }

    fn deep_note(i: usize) -> String {
        format!("00000000-0000-4000-8000-00000006{i:04x}")
    }

    /// A subtree deeper than the walk goes: what was found is applied, the collection
    /// stays on record, and the next reconnect does not walk it again.
    #[tokio::test]
    async fn a_reopened_collection_deeper_than_the_walk_is_kept_on_record_and_waits() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = restricted_away(dir.path()).await;
        let depth = REOPEN_WALK_DEPTH + 2;
        let mut rows = vec![cloud_node(coll(1), "collection", 10)];
        for i in 0..depth {
            rows.push(cloud_node(deep_note(i), "text", 100 + i as i64));
            let (from, ty) = if i == 0 {
                (coll(1), "member_of")
            } else {
                (deep_note(i - 1), "has_child")
            };
            rows.push(serde_json::json!({
                "id": format!("00000000-0000-4000-8000-00000007{i:04x}"), "in_node": from,
                "out_node": deep_note(i), "relationship_type": ty, "properties": {},
                "sync_seq": 1000 + i as i64
            }));
        }
        let requests: RequestLog = Arc::default();

        reconcile_against(
            reopen_cloud_with(rows.clone(), open_one(), requests.clone()).await,
            &ns,
            &st,
        )
        .await;

        assert!(
            ns.get_node(&deep_note(0)).await.unwrap().is_some(),
            "found: applied"
        );
        assert_eq!(st.lock().await.restricted_away_collections(), colls(&[1]));
        let walks = |r: &RequestLog| {
            r.lock()
                .unwrap()
                .iter()
                .filter(|t| t.contains("in_node="))
                .count()
        };
        assert!(walks(&requests) >= REOPEN_WALK_DEPTH);

        let again: RequestLog = Arc::default();
        reconcile_against(
            reopen_cloud_with(rows, open_one(), again.clone()).await,
            &ns,
            &st,
        )
        .await;
        assert_eq!(walks(&again), 0, "not walked again before the wait is over");
        assert_eq!(st.lock().await.restricted_away_collections(), colls(&[1]));
    }

    /// The re-opened collection holds a document also filed into a collection the person
    /// is not in (its row is hidden; the edge into the open collection reads), and a
    /// sub-collection still restricted without the person. Neither stops the pull: the
    /// edge to the hidden document waits for it, the sub-collection's row is left out, and
    /// the collection leaves the record.
    #[tokio::test]
    async fn a_reopen_with_a_hidden_document_and_a_restricted_sub_collection_completes() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = restricted_away(dir.path()).await;
        let hidden_doc = member_note(0, 0x20);
        let mut rows = reopened_rows();
        rows.push(cloud_edge(4, "member_of", coll(1), hidden_doc.clone(), 23));
        rows.push(cloud_node(coll(4), "collection", 13));
        rows.push(cloud_edge(5, "member_of", coll(1), coll(4), 24));

        reconcile_against(
            reopen_cloud_with(
                rows,
                Restriction::Rows(vec![(coll(1), false), (coll(4), true)]),
                Arc::default(),
            )
            .await,
            &ns,
            &st,
        )
        .await;

        assert_collection_one_back(&ns).await;
        assert!(ns.get_node(&hidden_doc).await.unwrap().is_none());
        assert!(
            ns.get_node(&coll(4)).await.unwrap().is_none(),
            "the still-restricted sub-collection is left out"
        );
        assert_eq!(
            st.lock().await.restricted_away_collections(),
            colls(&[4]),
            "collection 1 leaves the record, the still-restricted sub-collection joins it"
        );
    }

    /// An edge read the workspace changes between two pages (an edge already read is
    /// deleted): reading by key, nothing after it is skipped.
    #[tokio::test]
    async fn a_reopen_pull_skips_nothing_when_an_edge_is_deleted_between_pages() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = restricted_away(dir.path()).await;
        let mut rows = reopened_rows();
        rows.extend(filed_fillers(FLOOR));
        rows.push(max_rows(FLOOR));
        // The first edge in id order: read on the first page, gone before the second (an
        // offset would then step over the collection's own document).
        rows.push(serde_json::json!({
            "deleted_after_first_page": "00000000-0000-4000-8000-000000000000"
        }));

        reconcile_against(
            reopen_cloud_with(rows, open_one(), Arc::default()).await,
            &ns,
            &st,
        )
        .await;

        assert_collection_one_back(&ns).await;
        assert!(st.lock().await.restricted_away_collections().is_empty());
    }

    /// A sub-collection made under collection 1 while it was hidden here (never on this
    /// device), still restricted without the person when collection 1 opens: it is put on
    /// record, so when it opens later its content arrives.
    #[tokio::test]
    async fn a_sub_collection_still_restricted_at_a_reopen_comes_back_when_it_opens() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = restricted_away(dir.path()).await;
        let k_doc = member_note(0, 0x21);
        let mut rows = reopened_rows();
        rows.push(cloud_node(coll(4), "collection", 13));
        rows.push(cloud_edge(5, "member_of", coll(1), coll(4), 24));
        reconcile_against(
            reopen_cloud_with(
                rows,
                Restriction::Rows(vec![(coll(1), false), (coll(4), true)]),
                Arc::default(),
            )
            .await,
            &ns,
            &st,
        )
        .await;
        assert_collection_one_back(&ns).await;
        assert!(ns.get_node(&coll(4)).await.unwrap().is_none());
        assert_eq!(st.lock().await.restricted_away_collections(), colls(&[4]));

        // The sub-collection opens: its row and the document filed into it arrive.
        let mut rows = reopened_rows();
        rows.push(cloud_node(coll(4), "collection", 13));
        rows.push(cloud_edge(5, "member_of", coll(1), coll(4), 24));
        rows.push(cloud_node(k_doc.clone(), "text", 14));
        rows.push(cloud_edge(6, "member_of", coll(4), k_doc.clone(), 25));
        reconcile_against(
            reopen_cloud_with(
                rows,
                Restriction::Rows(vec![(coll(1), false), (coll(4), false)]),
                Arc::default(),
            )
            .await,
            &ns,
            &st,
        )
        .await;

        assert!(ns.get_node(&coll(4)).await.unwrap().is_some());
        assert!(
            ns.get_node(&k_doc).await.unwrap().is_some(),
            "its content arrives"
        );
        assert_eq!(
            ns.store().get_node_memberships(&k_doc).await.unwrap(),
            vec![coll(4)]
        );
        assert!(st.lock().await.restricted_away_collections().is_empty());
    }

    /// The record cannot be saved: nothing is dropped (the way back would be lost).
    #[tokio::test]
    async fn nothing_is_dropped_when_the_record_cannot_be_saved() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, _) = unjoined_fixture(dir.path()).await;
        let sub = dir.path().join("state");
        std::fs::create_dir(&sub).unwrap();
        let st = Arc::new(Mutex::new(
            SyncStateManager::load(sub.join("state.json")).unwrap(),
        ));
        st.lock().await.set_known_collections(colls(&[2]));
        std::fs::remove_dir_all(&sub).unwrap();
        let cloud = unjoined_cloud(
            Restriction::Rows(vec![(coll(1), true)]),
            Arc::default(),
            &[2],
        )
        .await;

        reconcile_against(cloud, &ns, &st).await;

        for kept in [coll(1), member_note(0, 1), member_note(0, 3)] {
            assert!(ns.get_node(&kept).await.unwrap().is_some(), "{kept} kept");
        }
    }

    /// While the collection stays restricted (or the cloud has no answer), the record is
    /// kept and nothing is pulled.
    #[tokio::test]
    async fn a_collection_restricted_away_stays_recorded_until_it_is_open() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = unjoined_fixture(dir.path()).await;
        let restricted = || {
            unjoined_cloud(
                Restriction::Rows(vec![(coll(1), true)]),
                Arc::default(),
                &[2],
            )
        };
        reconcile_against(restricted().await, &ns, &st).await;
        for restriction in [
            Restriction::Rows(vec![(coll(1), true)]),
            Restriction::Rows(vec![]),
        ] {
            let calls: RestrictionCalls = Arc::default();
            let cloud = unjoined_cloud(restriction, calls.clone(), &[2]).await;
            reconcile_against(cloud, &ns, &st).await;
            assert_eq!(st.lock().await.restricted_away_collections(), colls(&[1]));
            assert!(
                calls.lock().unwrap().concat().contains(&coll(1)),
                "a recorded collection is asked about again"
            );
        }
    }

    /// Sub-collections are filed into their parent through `member_of`. One under the
    /// restricted collection that the person never joined goes with it, with what is filed
    /// into it (the cloud has no answer about it: its row is hidden by the parent). One
    /// the person is a member of stays, with its document.
    #[tokio::test]
    async fn a_sub_collection_of_a_collection_restricted_away_goes_with_it() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = unjoined_fixture(dir.path()).await;
        for (sub, doc) in [(4u8, 5u8), (6, 7)] {
            ns.create_node(Node::new_with_id(
                coll(sub),
                "collection".into(),
                "a sub-collection".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
            ns.create_relationship(&coll(sub), "member_of", &coll(1), serde_json::json!({}))
                .await
                .unwrap();
            ns.create_node(Node::new_with_id(
                member_note(0, doc),
                "text".into(),
                "filed into the sub-collection".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
            ns.create_relationship(
                &member_note(0, doc),
                "member_of",
                &coll(sub),
                serde_json::json!({}),
            )
            .await
            .unwrap();
        }
        // Sub-collection 10 is filed into collection 1 and into collection 2, which the
        // person belongs to: collection 2 may grant it, so it stays.
        ns.create_node(Node::new_with_id(
            coll(10),
            "collection".into(),
            "filed twice".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        for parent in [1, 2] {
            ns.create_relationship(&coll(10), "member_of", &coll(parent), serde_json::json!({}))
                .await
                .unwrap();
        }
        st.lock().await.set_known_collections(colls(&[2, 6]));
        let cloud = spawn_membership_cloud_restriction(
            "active",
            200,
            Restriction::Rows(vec![(coll(1), true)]),
            typed(&[1, 2, 6]),
            colls(&[2, 6]),
            vec![],
            vec![],
        )
        .await;

        reconcile_against(cloud, &ns, &st).await;

        for gone in [coll(1), coll(4), member_note(0, 1), member_note(0, 5)] {
            assert!(
                ns.get_node(&gone).await.unwrap().is_none(),
                "{gone} removed"
            );
        }
        for kept in [coll(6), member_note(0, 7), coll(10)] {
            assert!(ns.get_node(&kept).await.unwrap().is_some(), "{kept} kept");
        }
        assert_eq!(
            st.lock().await.restricted_away_collections(),
            colls(&[1, 4]),
            "both on record, so both come back when the parent opens"
        );
    }

    /// While a suspect wholesale loss is held, collections never joined are not judged
    /// either (a gain still runs the reconcile past the early return).
    #[tokio::test]
    async fn a_held_suspect_loss_holds_the_never_joined_drop_too() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = unjoined_fixture(dir.path()).await;
        st.lock().await.set_known_collections(colls(&[2, 3, 4, 5]));
        let cloud = spawn_membership_cloud_restriction(
            "active",
            200,
            Restriction::Rows(vec![(coll(1), true)]),
            typed(&[1, 2, 3, 4, 5, 7]),
            colls(&[2, 7]),
            vec![],
            vec![],
        )
        .await;

        reconcile_against(cloud, &ns, &st).await;

        assert!(st.lock().await.suspect_collection_loss().is_some(), "held");
        for kept in [coll(1), member_note(0, 1)] {
            assert!(ns.get_node(&kept).await.unwrap().is_some(), "{kept} kept");
        }
    }

    /// The default collection is open to everyone whatever the cloud answers: it is never
    /// asked about as never joined.
    #[tokio::test]
    async fn the_default_collection_is_not_asked_about_as_never_joined() {
        let dir = tempfile::tempdir().unwrap();
        let (ns, st) = unjoined_fixture(dir.path()).await;
        let default = nodespace_sync::push::LEGACY_DEFAULT_COLLECTION_ID;
        ns.create_node(Node::new_with_id(
            default.into(),
            "collection".into(),
            "everyone".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        let calls: RestrictionCalls = Arc::default();
        let cloud = unjoined_cloud(Restriction::AllRestricted, calls.clone(), &[2]).await;

        reconcile_against(cloud, &ns, &st).await;

        assert!(ns.get_node(default).await.unwrap().is_some());
        assert!(!calls
            .lock()
            .unwrap()
            .concat()
            .contains(&default.to_string()));
    }
}
