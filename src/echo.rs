//! Echo prevention for bidirectional sync.
//!
//! Prevents infinite loops when the sync service writes to both local and cloud databases.
//! Two independent layers are used:
//!
//! - **Layer 1 (origin tagging):** The sync service stamps all local writes with
//!   `source_client_id = "sync-service"`. Domain events carrying that ID are skipped
//!   immediately — no cache lookup needed.
//!
//! - **Layer 2 (version comparison):** After each write the exact `(node_id, version)`
//!   is recorded in a TTL cache. If the same pair arrives via LIVE SELECT (push echo)
//!   or a domain event (pull echo) it is skipped.
//!
//! Layer 2 keeps **deletes in their own namespace**, keyed by id alone. A soft delete
//! (ADR-042) sets the tombstone flag without bumping the row's `version`, so a
//! tombstone replicates back carrying exactly the `(node_id, version)` of the content
//! write before it — which is frequently a write *this* device pushed. Matching a
//! tombstone against the content-write versions would therefore read a peer's delete
//! as our own echo and drop it. See [`EchoGuard::record_cloud_delete`].
//!
//! The two layers are independent safety nets. Even if an entry ages out of the TTL
//! cache (5-minute default), the OCC version check in the write path detects the
//! duplicate and the write becomes a no-op — no data corruption is possible.
//!
//! See `cloud-sync.md § Echo Prevention` and ADR-027 for full rationale.

use moka::sync::Cache;
use std::time::Duration;
use tracing::warn;

/// Convert a cloud `version` (`i64` from the schema) into the `u64`
/// shape the echo cache uses. The cloud `node` schema guarantees
/// `version: int DEFAULT 1` — a negative value coming back is a
/// corruption signal worth surfacing, not silently flooring. We log a
/// warning and fall back to 0 so the cache write doesn't wrap into
/// `u64::MAX`.
///
/// Shared between the push and pull paths so the boundary translation is
/// single-sourced.
pub fn cloud_version_for_echo(version: i64, node_id: &str) -> u64 {
    match u64::try_from(version) {
        Ok(v) => v,
        Err(_) => {
            warn!(
                node_id,
                version,
                "cloud returned negative version — schema invariant violated, recording 0 in echo guard"
            );
            0
        }
    }
}

/// Source client ID the sync service uses for all local writes.
///
/// NodeService tags every domain event with the `source_client_id` of its caller.
/// Events carrying this ID originated from the sync service itself and must be
/// skipped to prevent the push-path echo loop.
pub const SYNC_SERVICE_CLIENT_ID: &str = "sync-service";

/// The write context of a replicated apply: data pulled from the cloud was
/// already validated and committed there, so the local database neither fires
/// playbook triggers on it nor runs invariant rules in the write transaction
/// (core repairs and logs after commit instead). Core also records no author for
/// the write: a node pulled from the cloud keeps the creator and last modifier it
/// arrived with, and the person receiving it is recorded as neither; nor does it stamp a
/// task's start or finish date, so a task keeps the dates its sender stamped. A node it
/// creates keeps the cloud row's `created_at` and `modified_at`, so a note shows when it
/// was written, the same on every device, not when it arrived here.
pub const REPLICATED_APPLY_WRITE_CONTEXT: nodespace_core::db::WriteContext =
    nodespace_core::db::WriteContext {
        skip_playbook_triggers: true,
        skip_invariant_rules: true,
        skip_author_links: true,
        skip_date_stamps: true,
        keep_given_times: true,
    };

/// The ONE constructor of the Sync service's own `NodeService`: every write the
/// Sync daemon makes on behalf of the cloud (pulled applies, the removal wipe)
/// goes through the handle this returns.
///
/// It sets the two independent things a replicated write needs:
/// - the client id [`SYNC_SERVICE_CLIENT_ID`], which tags the write's events so
///   the push side skips them (echo prevention, L1); and
/// - [`REPLICATED_APPLY_WRITE_CONTEXT`], a typed in-process value core honours.
///
/// No call site outside this module may spell the client id: a source-level test
/// (`no_source_spells_the_sync_client_id_where_it_could_label_a_write`) enforces it. The id alone
/// is only a label; it no longer skips anything in core.
pub fn replicated_apply_service(
    node_service: &nodespace_core::NodeService,
) -> nodespace_core::NodeService {
    node_service
        .with_client(SYNC_SERVICE_CLIENT_ID)
        .with_write_context(REPLICATED_APPLY_WRITE_CONTEXT)
}

/// `node_service` for a write the Sync daemon makes on its own account (its settings record,
/// converting an older database's Sync state, restoring the local seeded person): core records
/// no author for it, so a node keeps the creator and last modifier the people who wrote it gave
/// it. The write keeps the rest of `node_service`'s write context and its client id, so it is
/// pushed like any local write.
pub fn unauthored_service(
    node_service: &nodespace_core::NodeService,
) -> nodespace_core::NodeService {
    node_service.with_write_context(nodespace_core::db::WriteContext {
        skip_author_links: true,
        ..node_service.write_context()
    })
}

/// Default TTL for echo prevention cache entries.
///
/// Echoes arrive within milliseconds to seconds. Five minutes is generous and
/// covers any realistic network delay or processing backlog.
///
/// TTL edge case: if a network partition heals after more than 5 minutes the
/// cache entry will have expired. The LIVE SELECT event from our own earlier
/// push will be treated as a genuine remote change and written locally. This
/// is harmless: the OCC version check detects that the local version already
/// matches the incoming version and the write is a no-op. Layer 2 is a safety
/// net for when Layer 1 misses — an expired entry cannot cause corruption.
const ECHO_TTL: Duration = Duration::from_secs(300);

/// Default maximum number of entries in each TTL cache.
///
/// At 10 000 entries per cache and three caches, memory footprint is bounded.
/// In practice a single user edits far fewer nodes concurrently.
const ECHO_CACHE_MAX_CAPACITY: u64 = 10_000;

/// Prevents infinite echo loops in bidirectional sync.
///
/// # Usage
///
/// **Push path** (local → cloud):
/// ```text
/// 1. Domain event arrives — skip it if is_own_event(source_client_id) (Layer 1
///    origin tag), else if is_local_echo(node_id, version) (Layer 2)
/// 2. Push to cloud succeeds — call record_cloud_write(node_id, version)
/// 3. The realtime stream echoes back — call should_skip_live_select(); skip if true
/// ```
///
/// **Push path — soft delete** (local → cloud), which carries no version of its
/// own and so uses the delete namespace at both ends:
/// ```text
/// 1. Domain event arrives — Layer 1 origin tag; skip if it is ours
/// 2. Soft delete lands in cloud — call record_cloud_delete(node_id, version)
/// 3. The realtime stream echoes the tombstone back — call is_cloud_delete_echo(); skip if true
/// ```
///
/// **Pull path** (cloud → local):
/// ```text
/// 1. The realtime stream delivers an event — call should_skip_live_select() for a content
///    change, is_cloud_delete_echo() for a tombstone; skip if true. A content change is
///    also skipped if is_late_edit_of_own_delete() (an edit in flight when we deleted)
/// 2. Write to local DB with source_client_id = SYNC_SERVICE_CLIENT_ID
/// 3. call record_local_write(node_id, version)
/// 4. Domain event fires — Layer 1 (origin tag) catches it automatically
/// ```
#[derive(Debug)]
pub struct EchoGuard {
    /// Versions we pushed to cloud: `node_id → version`.
    /// When LIVE SELECT echoes this version back, skip it.
    cloud_written: Cache<String, u64>,

    /// Nodes whose soft-delete tombstone we pushed to cloud (ADR-042).
    /// When LIVE SELECT echoes that tombstone back, skip it.
    ///
    /// Separate from [`Self::cloud_written`]: the tombstone does not bump the row's
    /// version, so it cannot be keyed by version — see
    /// [`EchoGuard::record_cloud_delete`]. The value is the cloud version the delete
    /// took (`None` when unknown), used only by
    /// [`EchoGuard::is_late_edit_of_own_delete`]. Entries expire after the echo TTL
    /// (5 minutes).
    cloud_deleted: Cache<String, Option<u64>>,

    /// Versions we pulled to local: `node_id → version`.
    /// When a domain event fires with this version, skip it.
    local_written: Cache<String, u64>,
}

impl EchoGuard {
    /// Create a new `EchoGuard` with the default TTL (5 min) and capacity (10 000).
    pub fn new() -> Self {
        Self::with_config(ECHO_TTL, ECHO_CACHE_MAX_CAPACITY)
    }

    /// Create an `EchoGuard` with custom TTL and capacity.
    ///
    /// Primarily for testing — use a short TTL (e.g. 50 ms) to verify expiry behaviour
    /// without sleeping for 5 minutes.
    pub fn with_config(ttl: Duration, max_capacity: u64) -> Self {
        Self {
            cloud_written: Cache::builder()
                .max_capacity(max_capacity)
                .time_to_live(ttl)
                .build(),
            cloud_deleted: Cache::builder()
                .max_capacity(max_capacity)
                .time_to_live(ttl)
                .build(),
            local_written: Cache::builder()
                .max_capacity(max_capacity)
                .time_to_live(ttl)
                .build(),
        }
    }

    // ── Layer 1: Origin tagging ───────────────────────────────────────────────

    /// Return `true` if the event was originated by the sync service itself.
    ///
    /// This is a static check — no cache lookup required.
    pub fn is_own_event(source_client_id: Option<&str>) -> bool {
        source_client_id == Some(SYNC_SERVICE_CLIENT_ID)
    }

    // ── Layer 2: Version tracking (push path) ────────────────────────────────

    /// Record that we pushed `version` of `node_id` to cloud.
    ///
    /// Call this after every successful cloud write so the LIVE SELECT echo
    /// can be identified and skipped.
    ///
    /// Writes **both** push namespaces: it also clears any delete entry for
    /// `node_id`, because pushing content for an id means this device now holds a
    /// live node under it, so the next tombstone to arrive is a decision to apply
    /// rather than an echo to drop.
    ///
    /// The clear hangs off a push we consider successful, so it does not reach a
    /// device whose re-created node never gets a successful push at all — the
    /// create-race where the local version has already moved past 1 by push time,
    /// which routes to `update_node` and OCC-misses on the tombstone. That device
    /// is already in the divergent state resurrection protection produces; this
    /// does not rescue it, and does not make it worse.
    pub fn record_cloud_write(&self, node_id: &str, version: u64) {
        self.cloud_written.insert(node_id.to_owned(), version);
        // Node ids are not all opaque UUIDs — date pages and schema slugs are fixed
        // strings that can be re-created after a delete — so without this clear the
        // delete namespace goes stale on exactly the ids that can come back, and
        // suppresses the next genuine delete of the re-created node.
        //
        // Deliberately NOT phrased as "a content write landed, so the row is live
        // again": on the re-create path the cloud row is still the tombstoned one
        // (the insert 23505s against it and is reported applied without writing
        // `nodes`). What is true on every path is the weaker statement above —
        // we hold a live local node under this id.
        self.cloud_deleted.invalidate(node_id);
    }

    /// Return `true` if the LIVE SELECT event is an echo of our own push.
    ///
    /// Only the most recently recorded version is considered — if the node was
    /// edited again the old entry is overwritten. The old echo is no longer
    /// suppressed by Layer 2, but the OCC version check in the write path will
    /// recognise that the local version has already advanced past it and treat
    /// the write as a no-op.
    pub fn is_cloud_echo(&self, node_id: &str, version: u64) -> bool {
        let hit = self.cloud_written.get(node_id) == Some(version);
        if hit {
            tracing::trace!(node_id, version, "cloud echo suppressed (Layer 2)");
        }
        hit
    }

    /// Return `true` if a cloud row at `version` is this device's own write —
    /// i.e. `version` is at or below the latest cloud version we recorded
    /// pushing for `node_id`. Cloud `version` is monotonic per node, so a value
    /// no greater than our latest push cannot contain a foreign edit (a foreign
    /// write would bump the version past ours).
    ///
    /// The push conflict path uses this to tell a **single-writer self-echo**
    /// (a stale push snapshot that raced our own later keystroke to the cloud)
    /// apart from a genuine remote conflict. Unlike [`is_cloud_echo`], which
    /// matches only the exact latest version, this tolerates probing an older
    /// cloud version than the one we most recently recorded.
    ///
    /// Conservative on absence: an unknown or expired entry returns `false`, so
    /// a genuine conflict is never mistaken for an echo.
    pub fn is_own_cloud_write(&self, node_id: &str, version: u64) -> bool {
        self.cloud_written
            .get(node_id)
            .is_some_and(|latest| version <= latest)
    }

    // ── Layer 2: Delete tracking (push path) ─────────────────────────────────

    /// Record that we pushed the soft-delete tombstone for `node_id` to cloud.
    ///
    /// A delete is recorded here rather than as a version in
    /// [`Self::record_cloud_write`] because a soft delete (ADR-042) is a PATCH
    /// that sets the tombstone flag **without bumping `version`**. The tombstone
    /// therefore replicates back carrying the version of whichever content write
    /// preceded it — ours or a peer's — so the content-version namespace cannot
    /// represent "we deleted this" without colliding with "we wrote this".
    ///
    /// Only a delete **we** pushed belongs here. Never stamp this from the pull
    /// path on applying a *foreign* tombstone: that would make this device
    /// suppress the next genuine delete of the same id.
    ///
    /// `version` is the cloud row's version the delete took (the tombstone does not
    /// bump it), when the database returned the row; `None` when it did not. It lets
    /// [`Self::is_late_edit_of_own_delete`] recognise an edit event that was already
    /// in flight when the delete landed.
    pub fn record_cloud_delete(&self, node_id: &str, version: Option<u64>) {
        self.cloud_deleted.insert(node_id.to_owned(), version);
    }

    /// Return `true` if a live (non-tombstone) node event for `node_id` at `version`
    /// is an edit that was delivered late: this device deleted the note, the cloud row
    /// stood at a version at or above `version` when it did, and no live node has been
    /// pushed under the id since. Applying it would re-create, here only, a note the
    /// cloud and every peer have deleted (delete wins, ADR-042). A higher version is a
    /// genuine later write (the note re-created elsewhere) and is not matched; so is
    /// any delete whose version is unknown.
    pub fn is_late_edit_of_own_delete(&self, node_id: &str, version: u64) -> bool {
        let hit = self
            .cloud_deleted
            .get(node_id)
            .flatten()
            .is_some_and(|deleted_at| version <= deleted_at);
        if hit {
            tracing::trace!(node_id, version, "late edit of an own delete suppressed");
        }
        hit
    }

    /// Return `true` if an incoming soft-delete tombstone for `node_id` is the
    /// echo of a delete **we** pushed.
    ///
    /// Version-free by construction. The tombstone leaves `version` untouched, so
    /// the version it carries identifies the last content write, never the delete
    /// — comparing it would classify a *foreign* delete of a row we last wrote as
    /// our own echo and silently drop it, leaving the node alive locally forever
    /// (the cursor moves past the tombstone's `sync_seq` on the next live change,
    /// and the replay only ever pulls `sync_seq > cursor`).
    ///
    /// An entry therefore means "we deleted this id and still hold no live node
    /// under it", which is what makes the id alone a sufficient key. It is **not**
    /// a claim that a node is deleted once and for all: `delete_node` carries no
    /// `is_deleted` filter, so re-deleting an already-tombstoned row re-broadcasts
    /// a fresh tombstone. Suppressing those is correct while the entry stands (the
    /// node is already gone locally), and [`Self::record_cloud_write`] clears the
    /// entry as soon as this device pushes a live node under that id again.
    pub fn is_cloud_delete_echo(&self, node_id: &str) -> bool {
        let hit = self.cloud_deleted.contains_key(node_id);
        if hit {
            tracing::trace!(node_id, "cloud delete echo suppressed (Layer 2)");
        }
        hit
    }

    // ── Layer 2: Version tracking (pull path) ────────────────────────────────

    /// Record that we wrote `version` of `node_id` to the local DB.
    ///
    /// Call this after every successful local write so the resulting domain
    /// event echo can be identified and skipped.
    pub fn record_local_write(&self, node_id: &str, version: u64) {
        self.local_written.insert(node_id.to_owned(), version);
    }

    /// Return `true` if the domain event is an echo of our own pull.
    pub fn is_local_echo(&self, node_id: &str, version: u64) -> bool {
        let hit = self.local_written.get(node_id) == Some(version);
        if hit {
            tracing::trace!(node_id, version, "local echo suppressed (Layer 2)");
        }
        hit
    }

    // ── Combined checks ──────────────────────────────────────────────────────

    /// Echo check for an incoming LIVE SELECT **content** change (pull-path entry
    /// point).
    ///
    /// Returns `true` if the event **should be skipped**.
    ///
    /// LIVE SELECT events carry no `source_client_id`, so only Layer 2 applies.
    /// This is not the whole pull-path gate: a soft-delete tombstone carries no
    /// version of its own and must go to [`Self::is_cloud_delete_echo`] instead —
    /// routing one here matches it against the content write it inherited its
    /// version from.
    pub fn should_skip_live_select(&self, node_id: &str, version: u64) -> bool {
        self.is_cloud_echo(node_id, version)
    }
}

impl Default for EchoGuard {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    // ── cloud_version_for_echo ────────────────────────────────────────────────

    /// `cloud_version_for_echo` floors negative versions to 0 (and
    /// warns) rather than wrapping into `u64::MAX`. The schema invariant
    /// is `version >= 1`, so a negative value would be cloud-side
    /// corruption — we want a 0 in the echo cache, not 2^63.
    #[test]
    fn cloud_version_for_echo_floors_negative_to_zero() {
        assert_eq!(cloud_version_for_echo(-1, "n1"), 0);
        assert_eq!(cloud_version_for_echo(i64::MIN, "n1"), 0);
        assert_eq!(cloud_version_for_echo(0, "n1"), 0);
        assert_eq!(cloud_version_for_echo(1, "n1"), 1);
        assert_eq!(cloud_version_for_echo(i64::MAX, "n1"), i64::MAX as u64);
    }

    // ── Layer 1: is_own_event ─────────────────────────────────────────────────

    #[test]
    fn is_own_event_matches_sync_service_id() {
        assert!(EchoGuard::is_own_event(Some(SYNC_SERVICE_CLIENT_ID)));
    }

    #[test]
    fn is_own_event_rejects_other_client_ids() {
        assert!(!EchoGuard::is_own_event(Some("tauri-main")));
        assert!(!EchoGuard::is_own_event(Some("frontend")));
        assert!(!EchoGuard::is_own_event(Some("")));
    }

    #[test]
    fn is_own_event_rejects_none() {
        assert!(!EchoGuard::is_own_event(None));
    }

    // ── Layer 2: cloud_written (push path) ───────────────────────────────────

    #[test]
    fn cloud_echo_detected_after_record() {
        let guard = EchoGuard::new();
        guard.record_cloud_write("node-1", 42);
        assert!(guard.is_cloud_echo("node-1", 42));
    }

    #[test]
    fn cloud_echo_not_detected_before_record() {
        let guard = EchoGuard::new();
        assert!(!guard.is_cloud_echo("node-1", 42));
    }

    #[test]
    fn cloud_echo_different_node_id_no_false_positive() {
        let guard = EchoGuard::new();
        guard.record_cloud_write("node-1", 42);
        assert!(!guard.is_cloud_echo("node-2", 42));
    }

    #[test]
    fn cloud_echo_different_version_no_false_positive() {
        let guard = EchoGuard::new();
        guard.record_cloud_write("node-1", 42);
        assert!(!guard.is_cloud_echo("node-1", 43));
    }

    #[test]
    fn cloud_echo_version_update_overwrites_old_entry() {
        let guard = EchoGuard::new();
        guard.record_cloud_write("node-1", 1);
        guard.record_cloud_write("node-1", 2);
        // Only the latest version is an echo
        assert!(!guard.is_cloud_echo("node-1", 1));
        assert!(guard.is_cloud_echo("node-1", 2));
    }

    // ── Layer 2: is_own_cloud_write (single-writer self-echo detection) ──────

    #[test]
    fn own_cloud_write_true_for_recorded_and_older_versions() {
        let guard = EchoGuard::new();
        guard.record_cloud_write("node-1", 10);
        // The exact latest version and any older one we pushed are "ours":
        // cloud versions are monotonic, so nothing at or below our latest push
        // can carry a foreign edit.
        assert!(guard.is_own_cloud_write("node-1", 10));
        assert!(guard.is_own_cloud_write("node-1", 7));
        assert!(guard.is_own_cloud_write("node-1", 1));
    }

    #[test]
    fn own_cloud_write_false_for_newer_version() {
        // A version beyond our latest push is a foreign edit — it must NOT be
        // mistaken for our own echo, or a real conflict would be dropped.
        let guard = EchoGuard::new();
        guard.record_cloud_write("node-1", 10);
        assert!(!guard.is_own_cloud_write("node-1", 11));
    }

    #[test]
    fn own_cloud_write_false_when_unrecorded() {
        let guard = EchoGuard::new();
        assert!(!guard.is_own_cloud_write("node-1", 1));
        guard.record_cloud_write("node-2", 5);
        assert!(!guard.is_own_cloud_write("node-1", 5));
    }

    // ── Layer 2: cloud_deleted (push path — soft-delete tombstones) ─────────

    #[test]
    fn cloud_delete_echo_detected_after_record() {
        let guard = EchoGuard::new();
        guard.record_cloud_delete("node-1", None);
        assert!(guard.is_cloud_delete_echo("node-1"));
    }

    #[test]
    fn cloud_delete_echo_not_detected_before_record() {
        let guard = EchoGuard::new();
        assert!(!guard.is_cloud_delete_echo("node-1"));
    }

    #[test]
    fn cloud_delete_echo_different_node_id_no_false_positive() {
        let guard = EchoGuard::new();
        guard.record_cloud_delete("node-1", None);
        assert!(!guard.is_cloud_delete_echo("node-2"));
    }

    /// The delete and content-version namespaces are independent in BOTH
    /// directions, which is the whole point of separating them.
    ///
    /// A soft delete does not bump `version`, so a tombstone replicates back
    /// carrying the version of the content write before it. Recording a content
    /// push must therefore never make a *foreign* delete of that row look like our
    /// own echo (that is what left deleted nodes alive as zombies), and recording
    /// a delete must never make a content write at that version look like ours.
    #[test]
    fn cloud_delete_and_cloud_write_namespaces_are_independent() {
        // Push content, then delete it — the production order, and the exact state
        // a device is in when the tombstone collision fires. Both facts are held
        // for the SAME id, and neither reads as the other. (The reverse order does
        // not hold both: `record_cloud_write` clears the delete entry by design.)
        let guard = EchoGuard::new();
        guard.record_cloud_write("node-1", 5);
        guard.record_cloud_delete("node-1", None);
        assert!(
            guard.is_cloud_echo("node-1", 5),
            "the delete must not mask the content write it followed"
        );
        assert!(
            guard.is_cloud_delete_echo("node-1"),
            "the content write must not mask the delete that followed it"
        );

        // Neither namespace answers for the other's fact.
        let guard = EchoGuard::new();
        guard.record_cloud_write("node-1", 5);
        assert!(
            !guard.is_cloud_delete_echo("node-1"),
            "our content push at v5 must not mask a peer's tombstone at v5"
        );

        let guard = EchoGuard::new();
        guard.record_cloud_delete("node-1", None);
        assert!(!guard.is_cloud_echo("node-1", 5));
    }

    /// #1024: an edit at or below the version our delete took is late; a higher one,
    /// another id, an unknown delete version, and a re-created note are not.
    #[test]
    fn a_late_edit_of_our_own_delete_is_recognised_by_version() {
        let guard = EchoGuard::new();
        guard.record_cloud_delete("n", Some(2));
        assert!(guard.is_late_edit_of_own_delete("n", 1));
        assert!(guard.is_late_edit_of_own_delete("n", 2));
        assert!(!guard.is_late_edit_of_own_delete("n", 3));
        assert!(!guard.is_late_edit_of_own_delete("other", 1));

        guard.record_cloud_delete("unknown", None);
        assert!(!guard.is_late_edit_of_own_delete("unknown", 1));

        guard.record_cloud_write("n", 1);
        assert!(!guard.is_late_edit_of_own_delete("n", 1));
    }

    /// A landed content write clears the delete entry for that id.
    ///
    /// Ids are not all opaque UUIDs — date pages and schema slugs are fixed
    /// strings, so the same id genuinely can be deleted, re-created, and deleted
    /// again. Without the clear, the second (genuine, possibly foreign) delete
    /// would be suppressed as our own echo and the node would survive locally:
    /// the very zombie this namespace exists to prevent, re-entered through the
    /// back door.
    #[test]
    fn a_content_write_clears_the_delete_echo_for_that_id() {
        let guard = EchoGuard::new();
        guard.record_cloud_delete("2026-06-08", None);
        assert!(guard.is_cloud_delete_echo("2026-06-08"));

        // The date page is re-created and pushed — the row we tombstoned is not
        // the row now under that id.
        guard.record_cloud_write("2026-06-08", 1);
        assert!(
            !guard.is_cloud_delete_echo("2026-06-08"),
            "a later tombstone for a re-created id is a NEW delete, not our echo"
        );
        assert!(guard.is_cloud_echo("2026-06-08", 1));

        // Only that id is cleared.
        guard.record_cloud_delete("other", None);
        guard.record_cloud_write("2026-06-08", 2);
        assert!(guard.is_cloud_delete_echo("other"));
    }

    #[test]
    fn ttl_expiry_clears_delete_echo_entry() {
        let guard = EchoGuard::with_config(Duration::from_millis(50), 100);
        guard.record_cloud_delete("node-1", None);
        assert!(guard.is_cloud_delete_echo("node-1"));

        thread::sleep(Duration::from_millis(100));

        // Past the TTL a re-broadcast tombstone is applied instead of skipped —
        // harmless, the node is already gone locally.
        assert!(!guard.is_cloud_delete_echo("node-1"));
    }

    // ── Layer 2: local_written (pull path) ───────────────────────────────────

    #[test]
    fn local_echo_detected_after_record() {
        let guard = EchoGuard::new();
        guard.record_local_write("node-1", 7);
        assert!(guard.is_local_echo("node-1", 7));
    }

    #[test]
    fn local_echo_not_detected_before_record() {
        let guard = EchoGuard::new();
        assert!(!guard.is_local_echo("node-1", 7));
    }

    #[test]
    fn local_echo_different_node_id_no_false_positive() {
        let guard = EchoGuard::new();
        guard.record_local_write("node-1", 7);
        assert!(!guard.is_local_echo("node-2", 7));
    }

    #[test]
    fn local_echo_different_version_no_false_positive() {
        let guard = EchoGuard::new();
        guard.record_local_write("node-1", 7);
        assert!(!guard.is_local_echo("node-1", 8));
    }

    // ── Combined: should_skip_live_select ────────────────────────────────────

    #[test]
    fn skip_live_select_when_cloud_written_matches() {
        let guard = EchoGuard::new();
        guard.record_cloud_write("node-1", 3);
        assert!(guard.should_skip_live_select("node-1", 3));
    }

    #[test]
    fn pass_live_select_for_genuine_remote_change() {
        let guard = EchoGuard::new();
        assert!(!guard.should_skip_live_select("node-1", 3));
    }

    // ── TTL expiry ───────────────────────────────────────────────────────────

    #[test]
    fn ttl_expiry_clears_echo_entry() {
        // 50 ms TTL, 100 ms sleep — fast but reliable on CI runners
        let guard = EchoGuard::with_config(Duration::from_millis(50), 100);
        guard.record_cloud_write("node-1", 1);
        assert!(
            guard.is_cloud_echo("node-1", 1),
            "should be echo before TTL"
        );

        thread::sleep(Duration::from_millis(100));

        // After TTL the entry is gone — no longer treated as an echo
        assert!(
            !guard.is_cloud_echo("node-1", 1),
            "should not be echo after TTL expiry"
        );
    }

    // ── Cache capacity ───────────────────────────────────────────────────────

    #[test]
    fn cache_does_not_grow_unbounded() {
        // Insert more entries than max_capacity; moka evicts LRU entries.
        let max = 50u64;
        let guard = EchoGuard::with_config(Duration::from_secs(60), max);

        for i in 0..(max * 2) {
            guard.record_cloud_write(&format!("node-{i}"), i);
        }

        // After inserting 2× capacity the cache size must be ≤ max_capacity.
        // moka uses an approximate eviction policy, so we allow a small buffer.
        let size = guard.cloud_written.entry_count();
        assert!(
            size <= max + 10,
            "cache size {size} exceeds max_capacity {max} by too much"
        );
    }
}
