//! Support for tests that capture log output with a scoped subscriber.
//!
//! Tracing caches, per callsite, whether any subscriber wants it, and rebuilds that
//! cache whenever a subscriber is installed or dropped. A test that installs a scoped
//! subscriber while other tests run in parallel can lose a log line when a callsite's
//! first registration on another thread settles the cache as "never" just before the
//! scoped subscriber exists. Installing one process-wide subscriber that is interested
//! in everything keeps every callsite enabled for the whole run, so each scoped
//! subscriber is consulted for every event and the cache can no longer hide one.

/// Make every callsite in this test binary enabled. Call it before installing a scoped
/// subscriber; it is cheap and does its work once.
pub(crate) fn keep_every_callsite_enabled() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        // A global default another part of the binary already set is just as good: it
        // is the same "interested in everything" subscriber or the caller's own.
        let _ = tracing::subscriber::set_global_default(tracing_subscriber::registry());
        tracing::callsite::rebuild_interest_cache();
    });
}
