//! Post-push verification for the Core→Pro migration (T16).
//!
//! The old verifier confirmed every local row carried the right `access_tags`.
//! Under ADR-036 there is no stamping — the migration pushes nodes to cloud — so
//! verification is a **count check**: the cloud `nodes` count (RLS-scoped to the
//! acting user, via [`crate::push::postgrest::PostgrestWriter::count_nodes`]) must
//! match the number of local nodes scanned. A mismatch means the push was
//! incomplete (some inserts dropped) and the migration is surfaced as `Error`.

/// Result of the post-push count check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifyReport {
    /// Local nodes scanned (what we tried to push).
    pub local_total: usize,
    /// Cloud nodes the user can now see (RLS-scoped).
    pub cloud_total: usize,
}

impl VerifyReport {
    /// Every local node is accounted for in cloud (cloud may legitimately have
    /// *more* — pre-existing rows from another device — so the gate is "cloud
    /// covers local", i.e. `cloud_total >= local_total`).
    pub fn ok(&self) -> bool {
        self.cloud_total >= self.local_total
    }

    /// Signed cloud − local difference (negative ⇒ nodes missing from cloud).
    pub fn delta(&self) -> i64 {
        self.cloud_total as i64 - self.local_total as i64
    }
}

/// Build a [`VerifyReport`] from the two counts.
pub fn verify_counts(local_total: usize, cloud_total: usize) -> VerifyReport {
    VerifyReport {
        local_total,
        cloud_total,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn equal_counts_are_ok() {
        let r = verify_counts(10, 10);
        assert!(r.ok());
        assert_eq!(r.delta(), 0);
    }

    #[test]
    fn cloud_covering_more_is_ok() {
        // Cloud already had rows from another device — still covers local.
        let r = verify_counts(10, 12);
        assert!(r.ok());
        assert_eq!(r.delta(), 2);
    }

    #[test]
    fn missing_cloud_rows_fail_with_negative_delta() {
        let r = verify_counts(10, 7);
        assert!(!r.ok());
        assert_eq!(r.delta(), -3);
    }
}
