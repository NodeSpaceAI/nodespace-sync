//! Post-push verification for the Core→Sync migration (T16).
//!
//! The old verifier confirmed every local row carried the right `access_tags`.
//! Under ADR-036 there is no stamping — the migration pushes nodes to cloud — so
//! verification confirms the **migrated set specifically** landed: how many of the
//! pushed node ids exist in cloud (via
//! [`crate::push::postgrest::PostgrestWriter::count_present`]) must equal the
//! number of migratable local nodes. Scoping to the pushed ids (not a plain
//! `count(*)`) means unrelated pre-existing cloud rows can't mask a dropped node.

/// Result of the post-push presence check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifyReport {
    /// Migratable local nodes (what we tried to push).
    pub local_total: usize,
    /// How many of those node ids are now present in cloud.
    pub cloud_present: usize,
}

impl VerifyReport {
    /// Every migratable node landed in cloud.
    pub fn ok(&self) -> bool {
        self.cloud_present >= self.local_total
    }

    /// Signed present − expected difference (negative ⇒ nodes missing from cloud).
    pub fn delta(&self) -> i64 {
        self.cloud_present as i64 - self.local_total as i64
    }
}

/// Build a [`VerifyReport`] from the expected (migratable local) count and how
/// many of those ids were found present in cloud.
pub fn verify_counts(local_total: usize, cloud_present: usize) -> VerifyReport {
    VerifyReport {
        local_total,
        cloud_present,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_present_is_ok() {
        let r = verify_counts(10, 10);
        assert!(r.ok());
        assert_eq!(r.delta(), 0);
    }

    #[test]
    fn missing_some_fails_with_negative_delta() {
        // 3 of the migrated ids never landed (RLS / dropped) → not ok.
        let r = verify_counts(10, 7);
        assert!(!r.ok());
        assert_eq!(r.delta(), -3);
    }

    #[test]
    fn empty_migration_is_vacuously_ok() {
        let r = verify_counts(0, 0);
        assert!(r.ok());
    }
}
