//! Phase 2 — membership reconciliation.
//!
//! **Stub.** The full implementation needs the cloud-worker to expose
//! a `/v1/memberships` endpoint that lists the authenticated user's
//! current collection-tag set. That endpoint is tracked in the
//! `nodespace-cloud` repo; until it lands here we return an empty
//! delta so [`crate::reconnect::ReconnectFlow`] can run end-to-end
//! without blocking on cross-repo work.
//!
//! ## Intended semantics (post-#14-membership)
//!
//! - LOST membership → caller purges every local node whose
//!   `access_tags` only contains the lost tag. (Nodes that overlap
//!   another held tag stay.)
//! - GAINED membership → caller pulls every cloud row stamped with
//!   the gained tag and applies via the standard apply closure.
//!
//! Both branches are orchestrator-side operations because they need
//! NodeService access; this module just describes the *delta*.

use serde::{Deserialize, Serialize};
use std::collections::HashSet;

/// Difference between the user's previous and current collection-tag
/// set. Produced by [`fetch_delta`] (today: empty), consumed by the
/// orchestrator to drive local purges and pulls.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MembershipDelta {
    /// Tags the user *had* on the previous successful sync but no
    /// longer holds. Orchestrator purges or marks-inaccessible.
    pub lost: HashSet<String>,
    /// Tags the user holds now that they didn't have before.
    /// Orchestrator pulls cloud rows stamped with these.
    pub gained: HashSet<String>,
}

impl MembershipDelta {
    pub fn is_empty(&self) -> bool {
        self.lost.is_empty() && self.gained.is_empty()
    }
}

/// Compute the delta between two membership snapshots. Pure — orchestrator
/// passes `previous` from sync-state and `current` from the (future)
/// memberships endpoint.
pub fn compute_delta(previous: &HashSet<String>, current: &HashSet<String>) -> MembershipDelta {
    MembershipDelta {
        lost: previous.difference(current).cloned().collect(),
        gained: current.difference(previous).cloned().collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(tags: &[&str]) -> HashSet<String> {
        tags.iter().map(|t| (*t).to_string()).collect()
    }

    #[test]
    fn delta_empty_when_unchanged() {
        let d = compute_delta(&s(&["col:a", "col:b"]), &s(&["col:a", "col:b"]));
        assert!(d.is_empty());
    }

    #[test]
    fn delta_captures_both_sides() {
        let d = compute_delta(&s(&["col:a", "col:b"]), &s(&["col:b", "col:c"]));
        assert_eq!(d.lost, s(&["col:a"]));
        assert_eq!(d.gained, s(&["col:c"]));
    }

    #[test]
    fn delta_handles_full_replacement() {
        let d = compute_delta(&s(&["col:a"]), &s(&["col:b"]));
        assert_eq!(d.lost, s(&["col:a"]));
        assert_eq!(d.gained, s(&["col:b"]));
    }
}
