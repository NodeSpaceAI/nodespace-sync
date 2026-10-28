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
    /// OCC version mismatch, RLS rejection — requires resolution logic
    Conflict,
    /// Node deleted in cloud, schema violation — skip, notify, conflict journal
    Permanent,
    /// Cloud unreachable, 5xx — extended backoff with health checks
    CloudOutage,
}

impl SyncErrorCategory {
    /// Returns true for categories that should be automatically retried.
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::Network | Self::Timeout | Self::RateLimit | Self::CloudOutage
        )
    }

    /// Returns true for auth-related errors requiring token refresh or re-auth.
    pub fn is_auth_related(&self) -> bool {
        matches!(self, Self::Auth)
    }
}

/// Optional context about what was affected by a sync error.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncErrorContext {
    /// Which node was affected (if applicable)
    pub node_id: Option<String>,
    /// HTTP status code (if HTTP-based error)
    pub http_status: Option<u16>,
}

/// A sync operation error with classification metadata.
#[derive(Debug, Clone, thiserror::Error, Serialize, Deserialize)]
#[error("[{category:?}/{code}] {message}")]
pub struct SyncError {
    /// Error classification for retry/routing decisions
    pub category: SyncErrorCategory,
    /// Machine-readable error code (e.g., "WEBSOCKET_CLOSED", "TOKEN_EXPIRED", "OCC_CONFLICT")
    pub code: String,
    /// Human-readable message for logs (NOT for UI display)
    pub message: String,
    /// Whether this error can be retried
    pub retryable: bool,
    /// When the error occurred
    pub timestamp: DateTime<Utc>,
    /// Optional context about what was affected
    pub context: Option<SyncErrorContext>,
}

impl SyncError {
    /// Create a new error with auto-populated timestamp and retryable flag.
    pub fn new(
        category: SyncErrorCategory,
        code: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        let retryable = category.is_retryable();
        Self {
            category,
            code: code.into(),
            message: message.into(),
            retryable,
            timestamp: Utc::now(),
            context: None,
        }
    }

    /// Convenience constructor for network errors.
    pub fn network(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(SyncErrorCategory::Network, code, message)
    }

    /// Convenience constructor for timeout errors.
    pub fn timeout(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(SyncErrorCategory::Timeout, code, message)
    }

    /// Convenience constructor for auth errors.
    pub fn auth(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(SyncErrorCategory::Auth, code, message)
    }

    /// Convenience constructor for conflict errors.
    pub fn conflict(
        code: impl Into<String>,
        node_id: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        let node_id = node_id.into();
        Self::new(SyncErrorCategory::Conflict, code, message).with_node_id(node_id)
    }

    /// Convenience constructor for permanent (non-retryable) errors.
    pub fn permanent(
        code: impl Into<String>,
        node_id: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        let node_id = node_id.into();
        Self::new(SyncErrorCategory::Permanent, code, message).with_node_id(node_id)
    }

    /// Builder method to attach context to the error, merging with any existing context.
    /// Fields set to `Some` in the incoming context overwrite existing values; `None` fields
    /// leave existing values intact.
    pub fn with_context(mut self, context: SyncErrorContext) -> Self {
        match &mut self.context {
            Some(existing) => {
                if context.node_id.is_some() {
                    existing.node_id = context.node_id;
                }
                if context.http_status.is_some() {
                    existing.http_status = context.http_status;
                }
            }
            None => self.context = Some(context),
        }
        self
    }

    /// Builder method to set node_id on the error context.
    pub fn with_node_id(mut self, node_id: impl Into<String>) -> Self {
        let context = self.context.get_or_insert(SyncErrorContext {
            node_id: None,
            http_status: None,
        });
        context.node_id = Some(node_id.into());
        self
    }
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
    /// content.
    pub last_synced_cloud_version: u64,
    /// Version awaiting cloud confirmation (partial write recovery)
    pub pending_confirmation: Option<u64>,
    /// For non-idempotent operations (RELATE), derived from operation semantics
    pub idempotency_key: Option<String>,
    /// Last error encountered for this node (cleared on success)
    pub last_error: Option<SyncError>,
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
            pending_confirmation: None,
            idempotency_key: None,
            last_error: None,
            confirmed_local_version: 0,
            incoming_from_cloud: false,
            incoming_content: None,
            converged_local_version: 0,
            synced_content: None,
            synced_cloud_version: 0,
            pending_move: false,
            local_parent: None,
            local_parent_since: None,
        }
    }
}

/// Well-known machine-readable error codes used throughout the sync service.
pub mod error_codes {
    // Network
    pub const WEBSOCKET_CLOSED: &str = "WEBSOCKET_CLOSED";
    pub const DNS_TIMEOUT: &str = "DNS_TIMEOUT";
    pub const TCP_RESET: &str = "TCP_RESET";
    pub const CONNECTION_REFUSED: &str = "CONNECTION_REFUSED";

    // Timeout
    pub const WRITE_TIMEOUT: &str = "WRITE_TIMEOUT";
    pub const QUERY_TIMEOUT: &str = "QUERY_TIMEOUT";
    pub const SUBSCRIPTION_TIMEOUT: &str = "SUBSCRIPTION_TIMEOUT";

    // Auth
    pub const TOKEN_EXPIRED: &str = "TOKEN_EXPIRED";
    pub const SESSION_REVOKED: &str = "SESSION_REVOKED";
    pub const REFRESH_FAILED: &str = "REFRESH_FAILED";
    pub const OAUTH_PROVIDER_DOWN: &str = "OAUTH_PROVIDER_DOWN";

    // Conflict
    pub const OCC_CONFLICT: &str = "OCC_CONFLICT";
    pub const RLS_REJECTION: &str = "RLS_REJECTION";

    // Permanent
    pub const NODE_DELETED_REMOTE: &str = "NODE_DELETED_REMOTE";
    pub const SCHEMA_VIOLATION: &str = "SCHEMA_VIOLATION";
    pub const MALFORMED_PAYLOAD: &str = "MALFORMED_PAYLOAD";

    // Rate limit
    pub const RATE_LIMITED: &str = "RATE_LIMITED";

    // Cloud outage
    pub const CLOUD_UNREACHABLE: &str = "CLOUD_UNREACHABLE";
    pub const CLOUD_5XX: &str = "CLOUD_5XX";
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn category_is_retryable_correct_for_all_variants() {
        assert!(SyncErrorCategory::Network.is_retryable());
        assert!(SyncErrorCategory::Timeout.is_retryable());
        assert!(SyncErrorCategory::RateLimit.is_retryable());
        assert!(SyncErrorCategory::CloudOutage.is_retryable());

        assert!(!SyncErrorCategory::Auth.is_retryable());
        assert!(!SyncErrorCategory::Conflict.is_retryable());
        assert!(!SyncErrorCategory::Permanent.is_retryable());
    }

    #[test]
    fn category_is_auth_related_correct_for_all_variants() {
        assert!(SyncErrorCategory::Auth.is_auth_related());

        assert!(!SyncErrorCategory::Network.is_auth_related());
        assert!(!SyncErrorCategory::Timeout.is_auth_related());
        assert!(!SyncErrorCategory::RateLimit.is_auth_related());
        assert!(!SyncErrorCategory::CloudOutage.is_auth_related());
        assert!(!SyncErrorCategory::Conflict.is_auth_related());
        assert!(!SyncErrorCategory::Permanent.is_auth_related());
    }

    #[test]
    fn sync_error_new_populates_timestamp_and_retryable() {
        let before = Utc::now();
        let err = SyncError::new(
            SyncErrorCategory::Network,
            error_codes::WEBSOCKET_CLOSED,
            "connection lost",
        );
        let after = Utc::now();

        assert_eq!(err.category, SyncErrorCategory::Network);
        assert_eq!(err.code, error_codes::WEBSOCKET_CLOSED);
        assert_eq!(err.message, "connection lost");
        assert!(err.retryable);
        assert!(err.timestamp >= before && err.timestamp <= after);
        assert!(err.context.is_none());
    }

    #[test]
    fn sync_error_new_non_retryable_category() {
        let err = SyncError::new(
            SyncErrorCategory::Permanent,
            error_codes::NODE_DELETED_REMOTE,
            "node gone",
        );
        assert!(!err.retryable);
    }

    #[test]
    fn convenience_constructor_network() {
        let err = SyncError::network(error_codes::WEBSOCKET_CLOSED, "ws closed");
        assert_eq!(err.category, SyncErrorCategory::Network);
        assert_eq!(err.code, error_codes::WEBSOCKET_CLOSED);
        assert!(err.retryable);
    }

    #[test]
    fn convenience_constructor_network_with_specific_code() {
        let err = SyncError::network(error_codes::DNS_TIMEOUT, "dns lookup failed");
        assert_eq!(err.category, SyncErrorCategory::Network);
        assert_eq!(err.code, error_codes::DNS_TIMEOUT);
        assert!(err.retryable);
    }

    #[test]
    fn convenience_constructor_timeout() {
        let err = SyncError::timeout(error_codes::WRITE_TIMEOUT, "no ack received");
        assert_eq!(err.category, SyncErrorCategory::Timeout);
        assert_eq!(err.code, error_codes::WRITE_TIMEOUT);
        assert!(err.retryable);
    }

    #[test]
    fn convenience_constructor_timeout_with_specific_code() {
        let err = SyncError::timeout(error_codes::QUERY_TIMEOUT, "query stalled");
        assert_eq!(err.category, SyncErrorCategory::Timeout);
        assert_eq!(err.code, error_codes::QUERY_TIMEOUT);
        assert!(err.retryable);
    }

    #[test]
    fn convenience_constructor_auth() {
        let err = SyncError::auth(error_codes::TOKEN_EXPIRED, "token expired");
        assert_eq!(err.category, SyncErrorCategory::Auth);
        assert_eq!(err.code, error_codes::TOKEN_EXPIRED);
        assert!(!err.retryable);
    }

    #[test]
    fn convenience_constructor_conflict() {
        let err = SyncError::conflict(error_codes::OCC_CONFLICT, "node:abc", "version mismatch");
        assert_eq!(err.category, SyncErrorCategory::Conflict);
        assert_eq!(err.code, error_codes::OCC_CONFLICT);
        assert!(!err.retryable);
        assert_eq!(
            err.context.as_ref().and_then(|c| c.node_id.as_deref()),
            Some("node:abc")
        );
    }

    #[test]
    fn convenience_constructor_conflict_with_rls_code() {
        let err = SyncError::conflict(error_codes::RLS_REJECTION, "node:abc", "access denied");
        assert_eq!(err.category, SyncErrorCategory::Conflict);
        assert_eq!(err.code, error_codes::RLS_REJECTION);
    }

    #[test]
    fn convenience_constructor_permanent() {
        let err =
            SyncError::permanent(error_codes::NODE_DELETED_REMOTE, "node:xyz", "node deleted");
        assert_eq!(err.category, SyncErrorCategory::Permanent);
        assert_eq!(err.code, error_codes::NODE_DELETED_REMOTE);
        assert!(!err.retryable);
        assert_eq!(
            err.context.as_ref().and_then(|c| c.node_id.as_deref()),
            Some("node:xyz")
        );
    }

    #[test]
    fn convenience_constructor_permanent_with_schema_violation() {
        let err =
            SyncError::permanent(error_codes::SCHEMA_VIOLATION, "node:xyz", "schema mismatch");
        assert_eq!(err.category, SyncErrorCategory::Permanent);
        assert_eq!(err.code, error_codes::SCHEMA_VIOLATION);
    }

    #[test]
    fn with_context_attaches_context() {
        let ctx = SyncErrorContext {
            node_id: Some("node:1".to_string()),
            http_status: Some(429),
        };
        let err = SyncError::new(
            SyncErrorCategory::RateLimit,
            error_codes::RATE_LIMITED,
            "too many requests",
        )
        .with_context(ctx);

        let c = err.context.expect("context should be set");
        assert_eq!(c.node_id.as_deref(), Some("node:1"));
        assert_eq!(c.http_status, Some(429));
    }

    #[test]
    fn with_node_id_creates_context_when_absent() {
        let err = SyncError::new(
            SyncErrorCategory::Network,
            error_codes::TCP_RESET,
            "tcp reset",
        )
        .with_node_id("node:42");

        let c = err.context.expect("context should be set");
        assert_eq!(c.node_id.as_deref(), Some("node:42"));
        assert!(c.http_status.is_none());
    }

    #[test]
    fn with_node_id_preserves_existing_context_fields() {
        let ctx = SyncErrorContext {
            node_id: None,
            http_status: Some(503),
        };
        let err = SyncError::new(
            SyncErrorCategory::CloudOutage,
            error_codes::CLOUD_5XX,
            "server error",
        )
        .with_context(ctx)
        .with_node_id("node:7");

        let c = err.context.expect("context should be set");
        assert_eq!(c.node_id.as_deref(), Some("node:7"));
        assert_eq!(c.http_status, Some(503));
    }

    #[test]
    fn sync_error_serializes_and_deserializes() {
        let err = SyncError::conflict(error_codes::OCC_CONFLICT, "node:test", "occ conflict")
            .with_context(SyncErrorContext {
                node_id: Some("node:test".to_string()),
                http_status: Some(409),
            });

        let json = serde_json::to_string(&err).expect("serialization failed");
        let deserialized: SyncError = serde_json::from_str(&json).expect("deserialization failed");

        assert_eq!(deserialized.category, err.category);
        assert_eq!(deserialized.code, err.code);
        assert_eq!(deserialized.message, err.message);
        assert_eq!(deserialized.retryable, err.retryable);
        assert_eq!(deserialized.timestamp, err.timestamp);
        let c = deserialized
            .context
            .expect("context should survive round-trip");
        assert_eq!(c.node_id.as_deref(), Some("node:test"));
        assert_eq!(c.http_status, Some(409));
    }

    #[test]
    fn node_sync_state_serializes_and_deserializes() {
        let state = NodeSyncState {
            node_id: "node:abc123".to_string(),
            last_synced_cloud_version: 42,
            pending_confirmation: Some(43),
            idempotency_key: Some("op-uuid-here".to_string()),
            last_error: Some(SyncError::timeout(
                error_codes::QUERY_TIMEOUT,
                "query stalled",
            )),
            confirmed_local_version: 0,
            incoming_from_cloud: false,
            incoming_content: None,
            converged_local_version: 7,
            synced_content: Some("digest".to_string()),
            synced_cloud_version: 9,
            pending_move: true,
            local_parent: Some("node:p".to_string()),
            local_parent_since: Some(Utc::now()),
        };

        let json = serde_json::to_string(&state).expect("serialization failed");
        let deserialized: NodeSyncState =
            serde_json::from_str(&json).expect("deserialization failed");

        assert_eq!(deserialized.node_id, state.node_id);
        assert_eq!(
            deserialized.last_synced_cloud_version,
            state.last_synced_cloud_version
        );
        assert_eq!(deserialized.converged_local_version, 7);
        assert_eq!(
            deserialized.pending_confirmation,
            state.pending_confirmation
        );
        assert_eq!(deserialized.idempotency_key, state.idempotency_key);
        assert!(deserialized.last_error.is_some());
    }

    #[test]
    fn sync_error_implements_display_and_std_error() {
        let err = SyncError::auth(error_codes::TOKEN_EXPIRED, "token expired");
        let display = format!("{err}");
        assert!(display.contains("Auth"), "Display should include category");
        assert!(
            display.contains("TOKEN_EXPIRED"),
            "Display should include code"
        );
        assert!(
            display.contains("token expired"),
            "Display should include message"
        );
        // std::error::Error is implemented — source() is accessible
        let _: &dyn std::error::Error = &err;
    }

    #[test]
    fn with_context_merge_preserves_existing_node_id() {
        // conflict() sets node_id; with_context({node_id: None, http_status: 409}) must not drop it
        let err = SyncError::conflict(error_codes::OCC_CONFLICT, "node:abc", "version mismatch")
            .with_context(SyncErrorContext {
                node_id: None,
                http_status: Some(409),
            });

        let c = err.context.expect("context should be set");
        assert_eq!(
            c.node_id.as_deref(),
            Some("node:abc"),
            "node_id set by conflict() must survive with_context merge"
        );
        assert_eq!(c.http_status, Some(409));
    }

    #[test]
    fn with_context_merge_overwrites_some_fields() {
        // with_context({node_id: Some("node:new")}) must overwrite existing node_id
        let err = SyncError::conflict(error_codes::OCC_CONFLICT, "node:old", "version mismatch")
            .with_context(SyncErrorContext {
                node_id: Some("node:new".to_string()),
                http_status: Some(409),
            });

        let c = err.context.expect("context should be set");
        assert_eq!(c.node_id.as_deref(), Some("node:new"));
        assert_eq!(c.http_status, Some(409));
    }

    #[test]
    fn error_codes_are_non_empty() {
        use super::error_codes::*;
        for code in [
            WEBSOCKET_CLOSED,
            DNS_TIMEOUT,
            TCP_RESET,
            CONNECTION_REFUSED,
            WRITE_TIMEOUT,
            QUERY_TIMEOUT,
            SUBSCRIPTION_TIMEOUT,
            TOKEN_EXPIRED,
            SESSION_REVOKED,
            REFRESH_FAILED,
            OAUTH_PROVIDER_DOWN,
            OCC_CONFLICT,
            RLS_REJECTION,
            NODE_DELETED_REMOTE,
            SCHEMA_VIOLATION,
            MALFORMED_PAYLOAD,
            RATE_LIMITED,
            CLOUD_UNREACHABLE,
            CLOUD_5XX,
        ] {
            assert!(!code.is_empty(), "error code should not be empty: {code}");
        }
    }
}
