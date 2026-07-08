//! Reconnect catch-up: node/relationship replay from the sync cursor, pending
//! invite redemption, and membership reconciliation. Together these implement
//! phases 2-4 of the architecture doc's reconnect flow (re-authenticate →
//! membership reconciliation → pull catch-up → push reconciliation sweep →
//! resume real-time) — everything the orchestrator runs in the background
//! right after a connection is (re-)established.

use std::sync::Arc;
use std::time::Duration;

use nodespace_core::NodeService;
use nodespace_sync::pull::membership::{
    diff_membership, diff_membership_with_access, fetch_accessible_collections,
    fetch_my_collections, fetch_reachable_node_ids, is_suspicious_wholesale_loss,
    redeem_my_invites,
};
use nodespace_sync::pull::replay::{
    replay_nodes_by_ids, replay_nodes_since, replay_relationships_since,
};
use nodespace_sync::state::SyncStateManager;
use tokio::sync::Mutex;
use tracing::{debug, info, warn};

use super::apply::{apply_change, is_node_delete, EdgeCache, OrderCache};
use super::ProConfig;

/// Reconnect replay (T9, uses T10's primitive): pull every `nodes` row with
/// `sync_seq > cursor`, apply it locally, then advance + persist the cursor. Runs
/// at the top of each orchestrator iteration so a freshly-(re)connected session
/// closes the gap the down socket left. Idempotent — re-applying our own writes
/// is a no-op via `apply_node_upsert`'s stale-version gate.
///
/// **Catch-up is upsert-only** (see [`replay_nodes_since`]): a node deleted or
/// access-revoked while offline never appears in a `sync_seq > cursor` SELECT, so
/// the stale local copy is NOT removed here. Owning removals is the reconciliation
/// sweep's job (T9 remainder, #95) — this is not complete catch-up.
pub async fn run_reconnect_replay(
    config: &ProConfig,
    jwt: &str,
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
) {
    let cursor = sync_state.lock().await.last_sync_cursor();
    // Bound the replay client with the same 30s timeout as the other startup-sweep
    // steps. Replay pages the full history and gates `sweep_done`, so an untimed
    // `.send().await` that stalled would leave the pill frozen on "Syncing…".
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    match replay_nodes_since(
        &http,
        &config.base_url,
        &config.anon_key,
        &config.schema,
        jwt,
        cursor,
    )
    .await
    {
        Ok((applies, _batch_max)) => {
            // Advance the cursor only to the highest *successfully-applied* seq.
            // On the first failure, stop — that row (and everything after it) is
            // replayed again on the next reconnect, never silently skipped.
            let mut applied_up_to = cursor;
            let mut halted = false;
            // Buffer has_child edges that race ahead of their nodes within this
            // replay batch; each NodeUpsert drains the now-applicable ones so a
            // freshly-started daemon's children aren't left orphaned (see
            // apply_change / drain_pending_edges).
            let pending_edges = Arc::new(Mutex::new(Vec::new()));
            let order_cache: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
            let n = applies.len();
            // #188: coalesce the per-node domain events from this replay batch into a
            // single flush. `begin_batch_emit` buffers events per node (last-write-wins)
            // and broadcasts them all when the guard drops, so the desktop app renders
            // the caught-up set in one burst instead of re-rendering once per node as
            // they trickle in across the per-node `apply_change` awaits.
            let node_batch = ns.begin_batch_emit();
            for change in applies {
                let seq = change.sync_seq();
                if apply_change(ns, &pending_edges, &order_cache, change)
                    .await
                    .is_ok()
                {
                    if let Some(s) = seq {
                        applied_up_to = Some(applied_up_to.map_or(s, |p| p.max(s)));
                    }
                } else {
                    halted = true;
                    break;
                }
            }
            // Flush the node-replay burst before the (networked) relationship sweep so
            // the caught-up nodes render promptly as one batch rather than waiting on
            // the edge fetch (#188).
            drop(node_batch);
            // Relationship reconciliation sweep (T10, #96). The node replay above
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
            // replaces the interim "sweep all edges from 0 every reconnect" (#123).
            let rel_cursor = sync_state.lock().await.last_rel_cursor();
            match replay_relationships_since(
                &http,
                &config.base_url,
                &config.anon_key,
                &config.schema,
                jwt,
                rel_cursor,
            )
            .await
            {
                Ok((rel_applies, rel_max)) => {
                    let rn = rel_applies.len();
                    // Advance the cursor only to the max sync_seq of the contiguous
                    // edges that DURABLY applied. Edges arrive in sync_seq order; the
                    // first that buffers (endpoint not landed) or fails opens a gap —
                    // past it the cursor must not move, or those edges are never
                    // re-pulled (a buffered edge that doesn't survive restart would be
                    // lost). A re-pull of an already-applied edge is idempotent.
                    let mut applied_through: Option<u64> = None;
                    let mut gap = false;
                    // #188: same render-coalescing for the edge sweep — one burst, not
                    // one re-render per edge.
                    let rel_batch = ns.begin_batch_emit();
                    for change in rel_applies {
                        let seq = match &change {
                            nodespace_sync::pull::supabase::RemoteApply::RelUpsert { rel }
                                if rel.sync_seq >= 0 =>
                            {
                                Some(rel.sync_seq as u64)
                            }
                            _ => None,
                        };
                        match apply_change(ns, &pending_edges, &order_cache, change).await {
                            Ok(true) if !gap => {
                                if let Some(s) = seq {
                                    applied_through = Some(applied_through.map_or(s, |m| m.max(s)));
                                }
                            }
                            Ok(true) => {} // applied, but after a gap — hold the cursor
                            _ => gap = true, // buffered (Ok(false)) or failed (Err)
                        }
                    }
                    drop(rel_batch); // flush the coalesced edge-apply burst (#188)
                                     // No gap → safe to jump to the batch max (covers no-op RelUpserts
                                     // that carry a seq but apply trivially); otherwise the low-water mark.
                    let advance = if gap { applied_through } else { rel_max };
                    if let Some(rc) = advance {
                        sync_state.lock().await.set_rel_cursor(rc);
                    }
                    if rn > 0 {
                        info!(
                            edges = rn,
                            rel_cursor = ?advance,
                            had_gap = gap,
                            "reconnect replay: relationship reconciliation sweep"
                        );
                    }
                }
                Err(e) => {
                    warn!(error = %e, "reconnect relationship sweep failed — continuing with live sync")
                }
            }
            // Persist unconditionally: `set_sync_cursor` is monotonic, so this also
            // flushes any higher value the live apply advanced in-memory while the
            // replay batch was empty (the case a "save only on non-empty batch"
            // guard would have dropped).
            {
                let mut st = sync_state.lock().await;
                if let Some(s) = applied_up_to {
                    st.set_sync_cursor(s);
                }
                if let Err(e) = st.save() {
                    warn!(error = %e, "reconnect replay: cursor save failed");
                }
            }
            if n > 0 {
                info!(replayed = n, halted_on_failure = halted, cursor = ?applied_up_to, "reconnect replay: applied missed changes");
            }
        }
        Err(e) => warn!(error = %e, "reconnect replay failed — continuing with live sync"),
    }
}

/// Auto-redeem the user's pending email-bound invites at sign-in (M4, #146).
///
/// Best-effort: a failure just means an emailed invite isn't live yet — the next
/// reconnect retries. Runs after `ensure_identity_bound` (so `auth.email()` and the
/// person resolve) and before `reconcile_membership` (which then replays the
/// just-gained collections). Logs the gained collections so the subsequent replay
/// is explainable.
pub async fn redeem_pending_invites(config: &ProConfig, jwt: &str) {
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    match redeem_my_invites(
        &http,
        &config.base_url,
        &config.anon_key,
        &config.schema,
        jwt,
    )
    .await
    {
        Ok(gained) if !gained.is_empty() => {
            info!(collections = ?gained, "redeemed pending email invites")
        }
        Ok(_) => {}
        Err(e) => debug!(error = %e, "redeem invites: skipped (transient / none)"),
    }
}

/// Reconcile collection membership on reconnect (T9, #95).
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
///   ([`drop_collection_subtree`]). NOTE: `member_of` edges are now replicated
///   locally (#233, so collections are browsable), but the lost-path drop still
///   walks only `has_child` — dropping `member_of`-grouped members on collection
///   loss is many-to-many (a node may belong to a still-accessible collection too)
///   and is deferred to the membership-epic lost path (#143).
///
/// Best-effort: a failed fetch leaves the known set untouched and is retried next
/// reconnect. A collection is folded into / removed from the persisted set ONLY
/// once its catch-up replay / subtree drop actually succeeded — a failure is
/// retried next reconnect, never swallowed (the same silent-gap guard the cursor
/// replay uses).
pub async fn reconcile_membership(
    config: &ProConfig,
    jwt: &str,
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
) {
    // Timeout-bounded so a hung RPC can't stall the reconnect indefinitely.
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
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
            warn!(error = %e, "membership reconcile: fetch failed — keeping known set");
            return;
        }
    };

    let known = sync_state.lock().await.known_collections().to_vec();

    // Wholesale-loss guard: an empty `current` when we previously knew memberships
    // is far more likely a transient bad-but-200 RPC than the user genuinely
    // leaving every collection. Treat it as suspect — skip (no drops, no persist)
    // and re-fetch next reconnect, rather than hard-deleting ALL local data on one
    // successful-looking GET.
    if is_suspicious_wholesale_loss(&known, &current) {
        warn!(
            known = known.len(),
            "membership reconcile: my_collection_ids returned empty but memberships were known — treating as suspect, skipping"
        );
        return;
    }

    // #47: key the delta on ACCESSIBILITY (RLS truth), not raw membership. A
    // sub-collection re-parented under a now-restricted ancestor the user isn't a
    // member of loses access to its whole subtree, yet stays in `my_collection_ids`
    // — so the membership-only diff never drops it and the cursor catch-up
    // (upsert-only) never re-pulls the now-hidden rows. Probe which of the candidate
    // collections (known ∪ current) are still RLS-visible and treat inaccessible-
    // but-still-member collections as lost. The probe is fail-safe: on transport
    // failure OR a suspicious wholesale invisibility (a transient RLS/JWT hiccup
    // hiding everything), fall back to the membership-only diff so it can never
    // mass-drop on a blip.
    let candidate: Vec<String> = known
        .iter()
        .chain(current.iter())
        .cloned()
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    let delta = match fetch_accessible_collections(
        &http,
        &config.base_url,
        &config.anon_key,
        &config.schema,
        jwt,
        &candidate,
    )
    .await
    {
        Ok(accessible) if !is_suspicious_wholesale_loss(&candidate, &accessible) => {
            diff_membership_with_access(&known, &current, &accessible)
        }
        Ok(accessible) => {
            warn!(
                candidate = candidate.len(),
                accessible = accessible.len(),
                "membership reconcile: accessibility probe looks like a wholesale loss — suspect, using membership-only diff"
            );
            diff_membership(&known, &current)
        }
        Err(e) => {
            warn!(error = %e, "membership reconcile: accessibility probe failed — using membership-only diff");
            diff_membership(&known, &current)
        }
    };
    if delta.is_empty() {
        // Steady state: `known` already equals the accessible set.
        return;
    }
    info!(gained = ?delta.gained, lost = ?delta.lost, "membership reconcile: applying delta");

    // Build the next known set incrementally so only *successfully* reconciled
    // collections are folded in / out; a failure leaves the set unchanged for that
    // collection and is retried next reconnect.
    let mut new_known: std::collections::BTreeSet<String> = known.iter().cloned().collect();

    // Gained: catch up the newly-visible content for all gained collections. SCOPED
    // (cloud#67) — the `nodes` table has no collection column and access is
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
                    warn!(error = %e, "membership reconcile: scoped gained node pull failed — full from-0 re-pull");
                    replay_nodes_since(
                        &http,
                        &config.base_url,
                        &config.anon_key,
                        &config.schema,
                        jwt,
                        Some(0),
                    )
                    .await
                    .map(|(a, _)| a)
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
                )
                .await
                .map(|(a, _)| a)
            }
            Err(e) => {
                warn!(error = %e, "membership reconcile: reachability RPC unavailable — full from-0 re-pull");
                replay_nodes_since(
                    &http,
                    &config.base_url,
                    &config.anon_key,
                    &config.schema,
                    jwt,
                    Some(0),
                )
                .await
                .map(|(a, _)| a)
            }
        };
        match node_pull {
            Ok(applies) => {
                let n = applies.len();
                let mut all_applied = true;
                let mut skipped_deletes = 0usize;
                let pending_edges = Arc::new(Mutex::new(Vec::new()));
                let order_cache: OrderCache = Arc::new(Mutex::new(EdgeCache::default()));
                // #188: coalesce the gained-collection catch-up into one render burst.
                let gained_batch = ns.begin_batch_emit();
                for change in applies {
                    // #202: the from-0 gained replay must NOT apply deletes. The
                    // tombstone branch of `apply_change` deletes the local node with
                    // no version / membership gate (a delete always wins), so a
                    // tombstone row surfaced by this RLS-wide re-pull can wipe a live
                    // local node that is independently reachable via ANOTHER
                    // collection. Deletes belong on the cursor/live path, which
                    // carries the proper gating and per-collection scoping; the
                    // gained replay is purely additive (we just gained access — pull
                    // what's present), so drop tombstone upserts and hard deletes.
                    if is_node_delete(&change) {
                        skipped_deletes += 1;
                        continue;
                    }
                    if apply_change(ns, &pending_edges, &order_cache, change)
                        .await
                        .is_err()
                    {
                        all_applied = false;
                    }
                }
                drop(gained_batch); // flush the coalesced burst (#188)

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
                // (cloud#67): edge rows carry no content (id + endpoints + type), so they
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
                )
                .await
                {
                    Ok((rel_applies, _)) => {
                        rel_n = rel_applies.len();
                        let rel_batch = ns.begin_batch_emit();
                        for change in rel_applies {
                            if apply_change(ns, &pending_edges, &order_cache, change)
                                .await
                                .is_err()
                            {
                                all_applied = false;
                            }
                        }
                        drop(rel_batch);
                    }
                    Err(e) => {
                        all_applied = false;
                        warn!(error = %e, "membership reconcile: gained-collection edge replay failed — retrying next reconnect");
                    }
                }

                if all_applied {
                    for g in &delta.gained {
                        new_known.insert(g.clone());
                    }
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
                warn!(error = %e, "membership reconcile: gained-collection replay failed — retrying next reconnect")
            }
        }
    }

    // Lost: drop each lost collection's local subtree; only forget it once the drop
    // fully succeeded (a partial drop is retried next reconnect).
    for collection in &delta.lost {
        if drop_collection_subtree(ns, collection).await {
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
}

/// Delete a collection's local content: its `has_child` descendants (leaves first)
/// then the collection node itself. A no-op for any id not present locally, so a
/// collection that was never synced is harmless to "drop".
///
/// Uses the local `has_child` tree as the collection's footprint. `member_of`
/// members (now replicated locally for browsing, #233) are intentionally NOT
/// dropped here: membership is many-to-many, so a member may also belong to a
/// still-accessible collection — that drop is deferred to the membership-epic lost
/// path (#143). Caveat (has_child): a node reachable from two collections' trees
/// would be removed with the first lost one; `has_child` is effectively a
/// single-parent hierarchy, so that overlap is not expected in practice.
///
/// Returns `true` when the drop fully succeeded (including the vacuous "nothing
/// local to drop" case), `false` if any delete errored — the caller keeps a
/// partially-dropped collection in the known set so it is retried next reconnect.
async fn drop_collection_subtree(ns: &Arc<NodeService>, collection_id: &str) -> bool {
    // Gather the subtree (parents before children) via iterative DFS, guarding
    // against cycles, then delete in reverse so children go before their parents.
    let mut stack = vec![collection_id.to_string()];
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

    let mut dropped = 0usize;
    let mut all_ok = true;
    for id in order.iter().rev() {
        if let Some(existing) = ns.get_node(id).await.ok().flatten() {
            match ns.delete_node(id, existing.version).await {
                Ok(_) => dropped += 1,
                Err(e) => {
                    all_ok = false;
                    warn!(node_id = %id, error = %e, "membership reconcile: drop failed");
                }
            }
        }
    }
    if dropped > 0 {
        info!(collection = %collection_id, dropped, "membership reconcile: dropped lost-collection subtree");
    }
    all_ok
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodespace_core::{InsertPosition, Node, SqliteStore};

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
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap()
                .with_client("sync-service"),
        );

        // collection → child → grandchild, linked by has_child edges.
        let mk = |id: &str, content: &str| {
            Node::new_with_id(
                id.to_string(),
                "text".to_string(),
                content.to_string(),
                serde_json::json!({}),
            )
        };
        ns.create_node(mk("col", "collection")).await.unwrap();
        ns.create_node(mk("child", "child")).await.unwrap();
        ns.create_parent_edge("child", "col", InsertPosition::End)
            .await
            .unwrap();
        ns.create_node(mk("grandchild", "grandchild"))
            .await
            .unwrap();
        ns.create_parent_edge("grandchild", "child", InsertPosition::End)
            .await
            .unwrap();

        assert!(
            drop_collection_subtree(&ns, "col").await,
            "drop of a fully-present subtree reports success"
        );
        for id in ["col", "child", "grandchild"] {
            assert!(
                ns.get_node(id).await.ok().flatten().is_none(),
                "{id} should be removed"
            );
        }

        // Dropping a collection with nothing local is a vacuous success.
        assert!(drop_collection_subtree(&ns, "not-present").await);
    }
}
