//! Sync error types and error taxonomy. See cloud-sync-error-handling.md.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Classification of sync errors determining retry behavior.
/// See cloud-sync-error-handling.md § Error Taxonomy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncErrorCategory {
    /// WebSocket disconnect, DNS timeout, TCP reset — auto-retry with backoff
    Network,
    /// Write sent but no response, subscription stall — retry up to 3x
    Timeout,
    /// Cloud 429 — respect Retry-After, backoff
    RateLimit,
    /// Token expired, session revoked — refresh or re-auth
    Auth,
    /// Cloud unreachable, 5xx — extended backoff with health checks
    CloudOutage,
}

/// Tracks the sync status of a single node.
/// Used by the reconciliation sweep to determine what needs syncing.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeSyncState {
    /// The node being tracked
    pub node_id: String,
    /// Cloud version confirmed as synced — recorded **only** when this device's row
    /// and the cloud row are known to have held the same content at that cloud
    /// version: a confirmed push, or a pull apply that actually landed (or that the
    /// stale/LWW gate recognised as this device's own echo).
    ///
    /// The restriction is load-bearing, not decorative. Two consumers read this as
    /// evidence rather than as a hint:
    /// - it is the OCC base for conflict resolution, so a value recorded without the
    ///   corresponding content makes `ConflictResolver::detect` report `NoConflict`
    ///   for two rows that share no ancestor — and the connect-heal sweep then
    ///   fast-forwards a write over the other side with no conflict resolution and
    ///   no recovery snapshot;
    /// - it gates the push sweep (`find_unsynced_nodes` selects
    ///   `local_version > last_synced_cloud_version`), so raising it on a row this
    ///   device never adopted also narrows what the sweep will ever re-push.
    ///
    /// A pull whose upsert the gate DECLINED, and a sweep that YIELDS to the cloud,
    /// therefore record nothing here: neither leaves the local row holding the cloud
    /// content. One exception: a sweep that yields a built-in root at first contact
    /// records the workspace's row as the base
    /// (`SyncStateManager::record_first_contact_base`), so the person's later edit of the
    /// root is pushed; the workspace's text it replaces is saved on this device when the
    /// push lands.
    pub last_synced_cloud_version: u64,
    /// The LOCAL row version at which this device's row held exactly the cloud's
    /// content: set when a pull landed the cloud row (the version it landed at, which
    /// after a version tie the cloud won is ONE ABOVE `last_synced_cloud_version`) and
    /// when a push was acknowledged. `0` = never confirmed. Unlike the sweep mark above
    /// it is never lowered to steer the push sweep, so "the local row is past this" means
    /// exactly "edited here since the cloud last held its text". The removal journal
    /// reads it to tell the cloud's own text from the person's unsynced edit.
    #[serde(default)]
    pub confirmed_local_version: u64,
    /// Set durably BEFORE a pulled row is written to the local database and cleared
    /// once the apply is settled. If the daemon dies in between, the row is present
    /// locally without a confirmed mark; this flag is then the evidence that it came
    /// from the cloud, so the removal journal never saves it as a never-synced note.
    #[serde(default)]
    pub incoming_from_cloud: bool,
    /// The content fingerprint (`crate::merge::content_fingerprint`) of the cloud row the
    /// flag above announced, `None` when that row carried none. The flag is evidence only
    /// while the local row still holds exactly this content: a row flagged and then
    /// never written (a page that halted before it, or was aborted, or a daemon that
    /// quit) keeps the person's own text, and so does a row edited here since.
    #[serde(default)]
    pub incoming_content: Option<String>,
    /// The LOCAL row version at which a push sweep found the cloud row already holding
    /// exactly this device's content, so nothing needed writing. `0` = never.
    ///
    /// It exists because no other counter can say this. The sweep mark
    /// (`last_synced_cloud_version`) is the OCC base against the CLOUD's counter, so it
    /// must stay at or below the cloud version it was recorded at; a row that a pull
    /// landed one version above the cloud's (a version tie the cloud won) therefore
    /// reads ahead of its mark for good. `confirmed_local_version` cannot stand in: a
    /// sweep that wrote the content but left a structural retry owing records it too.
    /// The sweep skips a row whose local version has not moved past this.
    #[serde(default)]
    pub converged_local_version: u64,
    /// Digest of the content (text, properties, type, lifecycle) this device and the
    /// cloud last held in common, set wherever a pull landed the cloud's row or a push
    /// was acknowledged. It is the base of the three-way merge that lets a text edit on
    /// one device and a move on another both survive (`crate::merge`). `None` = unknown,
    /// which reads as "edited here", the behaviour before the merge existed.
    #[serde(default)]
    pub synced_content: Option<String>,
    /// The cloud's own version of the row that held `synced_content` (`0` = unknown).
    /// Unlike the sweep mark it is never lowered into local version space, so a cloud
    /// row with a higher number is certainly a newer one, never a stale re-delivery.
    #[serde(default)]
    pub synced_cloud_version: u64,
    /// A pull landed the cloud's row over a local row that had changed since it was
    /// last confirmed (a move not yet pushed, or an edit the cloud's text replaced). The
    /// landing confirms the row, so nothing else says the local PLACE may still be
    /// ahead of the cloud's: this flag keeps the node in the push sweep, and keeps a
    /// replayed older cloud parent edge from moving it back, until the sweep has
    /// settled its parent edge.
    ///
    /// It is also the ledger of a parent-edge change owed to the cloud: when the live push
    /// of a `has_child` create or delete fails (the cloud refused or was unreachable), the
    /// child is flagged here. A move changes only a relationship and the node's version
    /// can be acknowledged on its own, so the sweep's version comparison alone would never
    /// offer the note again. Durable, so it survives a restart; cleared only once the
    /// cloud shows the note under its local parent.
    #[serde(default)]
    pub pending_move: bool,
    /// A push sweep yielded this built-in root to the workspace's row at first contact
    /// (`SyncStateManager::record_first_contact_base`): the device's row still holds the
    /// person's own text and has never held the workspace's. Cleared when a push of the
    /// root is acknowledged or a pull lands the workspace's row. While set, the copy of
    /// the person's text stays in the Saved copies list, and the next edit is left to
    /// the sweep, which saves the workspace's text before replacing it.
    #[serde(default)]
    pub first_contact_hold: bool,
    /// The parent a local write last placed the note under, and when the live push saw
    /// that write. A later write under the same parent (a reorder) leaves it alone, so
    /// it keeps the time the note arrived under the parent, which core's edge time
    /// cannot say: core stamps the parent edge's `modified_at` on a same-parent reorder
    /// just as on a move. The first write seen for a note counts as the move whichever
    /// it was (the edge's own time is never later, so nothing is lost by that). `None` =
    /// nothing observed, and the edge's own time is all there is. The record is not
    /// updated while Sync is not running, so a move made then can leave an older record
    /// standing. See [`crate::state::SyncStateManager::reparented_at`].
    #[serde(default)]
    pub local_parent: Option<String>,
    /// When the move recorded in [`Self::local_parent`] was made (this device's clock).
    #[serde(default)]
    pub local_parent_since: Option<DateTime<Utc>>,
}

impl NodeSyncState {
    /// Create a fresh `NodeSyncState` for a node that has never been synced.
    pub fn new(node_id: impl Into<String>) -> Self {
        Self {
            node_id: node_id.into(),
            last_synced_cloud_version: 0,
            confirmed_local_version: 0,
            incoming_from_cloud: false,
            incoming_content: None,
            converged_local_version: 0,
            synced_content: None,
            synced_cloud_version: 0,
            pending_move: false,
            first_contact_hold: false,
            local_parent: None,
            local_parent_since: None,
        }
    }
}
