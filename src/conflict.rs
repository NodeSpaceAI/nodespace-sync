//! OCC conflict detection and LWW resolution for bidirectional sync.
//!
//! NodeSpace uses **Optimistic Concurrency Control (OCC)** to detect conflicts:
//! a conflict exists when both local and cloud have diverged from the same base
//! version. Resolution uses **last-write-wins (LWW) by timestamp** (ADR-026 as
//! amended) — the side with the later time wins. When local is at least as recent
//! it is rebased onto the cloud version and re-pushed; when the cloud edit is
//! strictly newer it stands and the losing local edit is recorded in the local
//! conflict journal ([`crate::conflict_journal`]) by the caller.
//!
//! The cloud side's time is the Postgres commit time when a [`CloudTimeCache`] entry
//! exists and the replicated client `modified_at` otherwise (the cache-miss fallback
//! of the server-timestamp amendment). The local side is always the pushing
//! device's own `modified_at`. A tie keeps the local edit so an in-flight edit is
//! never dropped on equal timestamps. Moves and edits resolve the same way: the
//! later write wins, structural or not.
//!
//! This module is pure logic — it operates on `NodeVersionInfo` structs and
//! produces `ResolutionOutcome` values without performing any I/O.
//!
//! See `cloud-sync.md § Conflict Resolution` and ADR-026 for full rationale.

use chrono::{DateTime, Utc};
use moka::sync::Cache;
use std::time::Duration;

/// TTL for [`CloudTimeCache`] entries. Bounded to the same order as the echo
/// cache ([`crate::echo`]) — a commit timestamp is only needed to disambiguate
/// a conflict that surfaces shortly after the write it describes, not as a
/// durable history.
const CLOUD_TIME_TTL: Duration = Duration::from_secs(300);

/// Bound on tracked node ids, mirroring the echo cache's sizing rationale.
const CLOUD_TIME_MAX_CAPACITY: u64 = 10_000;

/// Caches the Postgres-assigned commit timestamp for the most recent Realtime
/// change observed per node, so the push-side conflict resolver can use it as
/// the authoritative cloud time instead of the replicated client `modified_at`
/// (ADR-026 amendment; NodeSpaceAI).
///
/// The pull apply loop ([`crate::pull::supabase::SupabaseApplyLoop`]) records
/// an entry from `commit_timestamp` on every applied node change (INSERT,
/// UPDATE, DELETE). The push-side conflict path
/// ([`crate::push::supabase::SupabasePushConsumer`]) looks the id up when an
/// OCC `UPDATE` misses, and uses the cached time in place of `cloud.modified_at`
/// when the cached entry is for the probed row's version.
///
/// A miss (no Realtime event observed yet for the probed version of this node, or
/// an expired entry)
/// falls back to the replicated `modified_at` — see `resolve_update_conflict`.
/// This residual reliance on the client clock is bounded to nodes that have
/// never round-tripped through Realtime since this cache was warmed; the
/// window narrows to zero once every synced node has received at least one
/// commit-timestamped event.
#[derive(Clone)]
pub struct CloudTimeCache {
    inner: Cache<String, (Option<i64>, DateTime<Utc>)>,
}

impl CloudTimeCache {
    pub fn new() -> Self {
        Self {
            inner: Cache::builder()
                .time_to_live(CLOUD_TIME_TTL)
                .max_capacity(CLOUD_TIME_MAX_CAPACITY)
                .build(),
        }
    }

    /// Record the server commit timestamp observed for `node_id` at row `version`
    /// (`None` when the event carried no usable version, such as a hard delete).
    /// A no-op if a newer timestamp is already cached: Realtime delivers
    /// `postgres_changes` for a given row in commit order (Postgres's WAL is a
    /// single ordered stream per logical-replication slot), so an out-of-order
    /// call here would mean a redelivery or reordering upstream — guard against
    /// regressing the cache rather than trusting that invariant silently.
    pub fn record(&self, node_id: &str, version: Option<i64>, commit_timestamp: DateTime<Utc>) {
        if self
            .inner
            .get(node_id)
            .is_none_or(|(_, existing)| commit_timestamp > existing)
        {
            self.inner
                .insert(node_id.to_string(), (version, commit_timestamp));
        }
    }

    /// The commit timestamp observed for `node_id` AT `version`. An entry for any
    /// other version is the commit time of a different write (usually an older
    /// one, such as this device's own earlier push echoing back) and is not the
    /// commit time of the row the caller is comparing against, so it is a miss.
    pub fn get_for_version(&self, node_id: &str, version: i64) -> Option<DateTime<Utc>> {
        self.inner
            .get(node_id)
            .and_then(|(v, ts)| (v == Some(version)).then_some(ts))
    }
}

impl Default for CloudTimeCache {
    fn default() -> Self {
        Self::new()
    }
}

/// Minimal node state needed for conflict comparison.
///
/// Decouples the conflict module from the full `Node` model — callers
/// populate this from whatever node representation they have.
#[derive(Debug, Clone)]
pub struct NodeVersionInfo {
    pub node_id: String,
    /// Monotonic version counter, incremented on every write.
    pub version: u64,
    pub modified_at: DateTime<Utc>,
    /// `true` when the node has been soft-deleted (`lifecycle_status != "active"`).
    pub is_deleted: bool,
    /// Parent node ID for structural conflict detection.
    pub parent_id: Option<String>,
}

/// Classification of a detected conflict.
///
/// See `cloud-sync.md § Conflict Scenarios`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConflictType {
    /// Both sides edited content (most common).
    ///
    /// Resolution: LWW — accept cloud as base, re-apply local diff on top.
    ContentOnly,

    /// One side moved the node while the other edited content.
    ///
    /// Resolution: the same last-write-wins rule as [`ConflictType::ContentOnly`];
    /// a move gets no precedence over an edit.
    StructuralAndContent,

    /// The node was deleted on the remote while edited locally.
    ///
    /// Resolution: the delete wins (ADR-042); the edit is journaled as `delete_wins`.
    DeleteConflict,
}

/// The result of conflict resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolutionOutcome {
    /// Local changes can be pushed, re-applied on top of the cloud state.
    ///
    /// `target_version` is the cloud version the push must be based on
    /// (`WHERE version = target_version` in the cloud write).
    PushMerged { target_version: u64 },

    /// The cloud side wins (a later edit, or a delete). The local change is the
    /// loser: the caller records it in the conflict journal.
    CloudWins { reason: String },

    /// No conflict — the local change can be pushed as-is.
    NoConflict,
}

/// Detects and resolves OCC conflicts between local and cloud node states.
///
/// All methods are stateless associated functions — no instance is needed.
pub struct ConflictResolver;

impl ConflictResolver {
    /// Detect whether a conflict exists between local and cloud states.
    ///
    /// A conflict occurs when **both** sides have advanced past `base_version`:
    ///
    /// ```text
    /// local.version  > base_version   (local was edited since last sync)
    /// cloud.version  > base_version   (cloud was also edited since last sync)
    /// ```
    ///
    /// Returns `None` when no conflict is present (safe to push or accept
    /// remote as-is). Returns the conflict classification when both sides
    /// have diverged.
    ///
    /// Classification priority (checked in order):
    /// 1. `cloud.is_deleted` → `DeleteConflict`
    /// 2. `cloud.parent_id != local.parent_id` → `StructuralAndContent`
    /// 3. Otherwise → `ContentOnly`
    pub fn detect(
        local: &NodeVersionInfo,
        cloud: &NodeVersionInfo,
        base_version: u64,
    ) -> Option<ConflictType> {
        let local_changed = local.version > base_version;
        let cloud_changed = cloud.version > base_version;

        if !local_changed || !cloud_changed {
            return None;
        }

        // Both sides diverged — classify the conflict
        if cloud.is_deleted {
            Some(ConflictType::DeleteConflict)
        } else if cloud.parent_id != local.parent_id {
            Some(ConflictType::StructuralAndContent)
        } else {
            Some(ConflictType::ContentOnly)
        }
    }

    /// Resolve a detected conflict using **true** Last-Writer-Wins: the side with
    /// the newer `modified_at` wins, not the local side unconditionally.
    ///
    /// - `ContentOnly` / `StructuralAndContent`:
    ///   - local `modified_at` ≥ cloud's → `PushMerged` (the local edit is at
    ///     least as recent; rebase it onto `cloud.version` and re-push). Ties
    ///     favour local so an in-flight local edit isn't dropped.
    ///   - cloud time strictly newer → `CloudWins`: the remote edit is fresher
    ///     and stands; the caller journals the losing local edit.
    /// - `DeleteConflict` → `CloudWins` (cloud deletion wins).
    pub fn resolve(
        conflict_type: &ConflictType,
        local: &NodeVersionInfo,
        cloud: &NodeVersionInfo,
    ) -> ResolutionOutcome {
        match conflict_type {
            ConflictType::ContentOnly | ConflictType::StructuralAndContent => {
                if local.modified_at >= cloud.modified_at {
                    ResolutionOutcome::PushMerged {
                        target_version: cloud.version,
                    }
                } else {
                    ResolutionOutcome::CloudWins {
                        reason: format!(
                            "Node '{}' had a newer remote edit (cloud modified {} \
                             > local {}); the local edit is the loser.",
                            local.node_id, cloud.modified_at, local.modified_at
                        ),
                    }
                }
            }
            ConflictType::DeleteConflict => ResolutionOutcome::CloudWins {
                reason: format!(
                    "Node '{}' was deleted on the remote (cloud version {}) \
                     while local edits were pending (local version {}). \
                     The local edit is the loser.",
                    local.node_id, cloud.version, local.version
                ),
            },
        }
    }

    /// Combined detect + resolve in one call.
    ///
    /// Returns `NoConflict` when `detect` finds no divergence. Otherwise
    /// classifies and resolves, returning the appropriate `ResolutionOutcome`.
    pub fn detect_and_resolve(
        local: &NodeVersionInfo,
        cloud: &NodeVersionInfo,
        base_version: u64,
    ) -> ResolutionOutcome {
        match Self::detect(local, cloud, base_version) {
            None => ResolutionOutcome::NoConflict,
            Some(conflict_type) => Self::resolve(&conflict_type, local, cloud),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cloud_time_cache_ignores_out_of_order_record() {
        let cache = CloudTimeCache::new();
        let earlier = DateTime::from_timestamp(1000, 0).unwrap();
        let later = DateTime::from_timestamp(2000, 0).unwrap();

        cache.record("n1", Some(1), later);
        // An out-of-order/redelivered older commit_timestamp must not regress
        // the cache — the resolver always sees the most recent one observed.
        cache.record("n1", Some(1), earlier);
        assert_eq!(cache.get_for_version("n1", 1), Some(later));

        // A genuinely newer timestamp still overwrites.
        let newest = DateTime::from_timestamp(3000, 0).unwrap();
        cache.record("n1", Some(1), newest);
        assert_eq!(cache.get_for_version("n1", 1), Some(newest));
    }

    fn node(id: &str, version: u64, parent: Option<&str>, deleted: bool) -> NodeVersionInfo {
        NodeVersionInfo {
            node_id: id.to_owned(),
            version,
            modified_at: Utc::now(),
            is_deleted: deleted,
            parent_id: parent.map(str::to_owned),
        }
    }

    /// Like [`node`] but with an explicit `modified_at` (epoch seconds) — needed
    /// by the LWW tie-break tests where the winner depends on the timestamp.
    fn node_at(
        id: &str,
        version: u64,
        parent: Option<&str>,
        deleted: bool,
        ts_secs: i64,
    ) -> NodeVersionInfo {
        NodeVersionInfo {
            modified_at: DateTime::from_timestamp(ts_secs, 0).expect("valid ts"),
            ..node(id, version, parent, deleted)
        }
    }

    // ── No-conflict cases ─────────────────────────────────────────────────────

    #[test]
    fn no_conflict_sequential_edits_cloud_not_changed() {
        // Local edited, cloud still at base_version → safe to push
        let local = node("n1", 6, Some("root"), false);
        let cloud = node("n1", 5, Some("root"), false);
        assert_eq!(ConflictResolver::detect(&local, &cloud, 5), None);
    }

    #[test]
    fn no_conflict_no_local_changes() {
        // Local still at base_version, cloud moved ahead → accept remote
        let local = node("n1", 5, Some("root"), false);
        let cloud = node("n1", 7, Some("root"), false);
        assert_eq!(ConflictResolver::detect(&local, &cloud, 5), None);
    }

    #[test]
    fn no_conflict_both_at_same_version() {
        let local = node("n1", 5, Some("root"), false);
        let cloud = node("n1", 5, Some("root"), false);
        assert_eq!(ConflictResolver::detect(&local, &cloud, 5), None);
    }

    // ── ContentOnly ───────────────────────────────────────────────────────────

    #[test]
    fn detects_content_only_conflict() {
        let local = node("n1", 6, Some("root"), false);
        let cloud = node("n1", 7, Some("root"), false);
        assert_eq!(
            ConflictResolver::detect(&local, &cloud, 5),
            Some(ConflictType::ContentOnly)
        );
    }

    #[test]
    fn resolves_content_only_local_newer_as_push_merged() {
        // Local edit is newer than cloud's → local wins, rebase onto cloud.version.
        let local = node_at("n1", 6, Some("root"), false, 2000);
        let cloud = node_at("n1", 7, Some("root"), false, 1000);
        assert_eq!(
            ConflictResolver::resolve(&ConflictType::ContentOnly, &local, &cloud),
            ResolutionOutcome::PushMerged { target_version: 7 }
        );
    }

    #[test]
    fn resolves_content_only_cloud_newer_cloud_wins() {
        // Cloud edit is strictly newer → cloud wins, local preserved (true LWW).
        let local = node_at("n1", 6, Some("root"), false, 1000);
        let cloud = node_at("n1", 7, Some("root"), false, 2000);
        match ConflictResolver::resolve(&ConflictType::ContentOnly, &local, &cloud) {
            ResolutionOutcome::CloudWins { reason } => {
                assert!(reason.contains("newer remote edit"));
            }
            other => panic!("expected CloudWins, got {other:?}"),
        }
    }

    #[test]
    fn resolves_content_only_tie_favours_local() {
        // Equal timestamps favour local so an in-flight edit isn't dropped.
        let local = node_at("n1", 6, Some("root"), false, 1500);
        let cloud = node_at("n1", 7, Some("root"), false, 1500);
        assert_eq!(
            ConflictResolver::resolve(&ConflictType::ContentOnly, &local, &cloud),
            ResolutionOutcome::PushMerged { target_version: 7 }
        );
    }

    // ── StructuralAndContent ──────────────────────────────────────────────────

    #[test]
    fn detects_structural_and_content_conflict() {
        let local = node("n1", 6, Some("parent-a"), false);
        let cloud = node("n1", 7, Some("parent-b"), false);
        assert_eq!(
            ConflictResolver::detect(&local, &cloud, 5),
            Some(ConflictType::StructuralAndContent)
        );
    }

    #[test]
    fn resolves_structural_local_newer_as_push_merged() {
        let local = node_at("n1", 6, Some("parent-a"), false, 2000);
        let cloud = node_at("n1", 7, Some("parent-b"), false, 1000);
        assert_eq!(
            ConflictResolver::resolve(&ConflictType::StructuralAndContent, &local, &cloud),
            ResolutionOutcome::PushMerged { target_version: 7 }
        );
    }

    #[test]
    fn resolves_structural_cloud_newer_cloud_wins() {
        let local = node_at("n1", 6, Some("parent-a"), false, 1000);
        let cloud = node_at("n1", 7, Some("parent-b"), false, 2000);
        match ConflictResolver::resolve(&ConflictType::StructuralAndContent, &local, &cloud) {
            ResolutionOutcome::CloudWins { .. } => {}
            other => panic!("expected CloudWins, got {other:?}"),
        }
    }

    // ── DeleteConflict ────────────────────────────────────────────────────────

    #[test]
    fn detects_delete_conflict() {
        let local = node("n1", 6, Some("root"), false);
        let cloud = node("n1", 7, Some("root"), true);
        assert_eq!(
            ConflictResolver::detect(&local, &cloud, 5),
            Some(ConflictType::DeleteConflict)
        );
    }

    #[test]
    fn resolves_delete_conflict_as_cloud_wins() {
        let local = node("n1", 6, Some("root"), false);
        let cloud = node("n1", 7, Some("root"), true);
        let outcome = ConflictResolver::resolve(&ConflictType::DeleteConflict, &local, &cloud);
        match outcome {
            ResolutionOutcome::CloudWins { reason } => {
                assert!(reason.contains("n1"));
                assert!(reason.contains("loser"));
            }
            other => panic!("expected CloudWins, got {other:?}"),
        }
    }

    // ── Delete takes precedence over structural ───────────────────────────────

    #[test]
    fn delete_conflict_takes_precedence_over_structural_change() {
        // Cloud deleted the node AND moved it — delete wins
        let local = node("n1", 6, Some("parent-a"), false);
        let cloud = node("n1", 7, Some("parent-b"), true);
        assert_eq!(
            ConflictResolver::detect(&local, &cloud, 5),
            Some(ConflictType::DeleteConflict)
        );
    }

    // ── detect_and_resolve convenience ───────────────────────────────────────

    #[test]
    fn detect_and_resolve_returns_no_conflict_when_no_divergence() {
        let local = node("n1", 6, Some("root"), false);
        let cloud = node("n1", 5, Some("root"), false);
        assert_eq!(
            ConflictResolver::detect_and_resolve(&local, &cloud, 5),
            ResolutionOutcome::NoConflict
        );
    }

    #[test]
    fn detect_and_resolve_returns_resolution_when_conflict_exists() {
        // Local newer ⇒ true-LWW rebases local onto the cloud version.
        let local = node_at("n1", 6, Some("root"), false, 2000);
        let cloud = node_at("n1", 8, Some("root"), false, 1000);
        assert_eq!(
            ConflictResolver::detect_and_resolve(&local, &cloud, 5),
            ResolutionOutcome::PushMerged { target_version: 8 }
        );
    }

    // ── Edge cases ────────────────────────────────────────────────────────────

    #[test]
    fn cloud_version_jumped_many_ahead_still_detected() {
        let local = node("n1", 6, Some("root"), false);
        let cloud = node("n1", 999, Some("root"), false);
        assert_eq!(
            ConflictResolver::detect(&local, &cloud, 5),
            Some(ConflictType::ContentOnly)
        );
    }

    #[test]
    fn cloud_time_cache_is_a_miss_for_another_version() {
        let cache = CloudTimeCache::new();
        let t5 = DateTime::from_timestamp(1000, 0).unwrap();
        cache.record("n1", Some(5), t5);
        assert_eq!(cache.get_for_version("n1", 5), Some(t5));
        assert_eq!(cache.get_for_version("n1", 6), None);
        // An entry with no version never answers for a version.
        cache.record("n2", None, t5);
        assert_eq!(cache.get_for_version("n2", 5), None);
    }
}
