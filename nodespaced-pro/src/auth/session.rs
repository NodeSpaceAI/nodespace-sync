//! Persisted Pro session (#154; keychain-backed since #199 S2) — survives daemon
//! restarts so a returning user resumes without re-signing-in.
//!
//! Stores ONLY the rotating **refresh token** (+ the non-secret worker URL) in the
//! OS keychain via [`super::keychain`] — never the access JWT (short-lived; a
//! refresh grant re-mints it on boot), and never a plaintext file. On boot the
//! daemon seeds an already-expired [`super::token::TokenEntry`] carrying this
//! refresh token and lets the orchestrator's proactive-refresh step mint a fresh
//! JWT, so no new sign-in is needed.
//!
//! The keychain item is keyed by `user_id` (the daemon's stable local-identity
//! handle — S1). The [`super::keychain::SecretStore`] is passed in so tests use an
//! in-memory store and never touch the real keychain.

use super::keychain::SecretStore;
use anyhow::Result;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistedSession {
    pub refresh_token: String,
    pub worker_url: String,
}

/// Persist the rotating refresh token + worker URL to the keychain (one item per
/// `user_id`). Best-effort at the call site — callers log and continue.
pub fn save(
    store: &dyn SecretStore,
    user_id: &str,
    refresh_token: &str,
    worker_url: &str,
) -> Result<()> {
    let json = serde_json::to_string(&PersistedSession {
        refresh_token: refresh_token.to_string(),
        worker_url: worker_url.to_string(),
    })?;
    store.set(user_id, &json)
}

/// Load a persisted session, or `None` if absent/unreadable/corrupt.
pub fn load(store: &dyn SecretStore, user_id: &str) -> Option<PersistedSession> {
    let json = store.get(user_id).ok().flatten()?;
    serde_json::from_str(&json).ok()
}

/// Remove the persisted session from the keychain (explicit sign-out / terminal
/// reauth). Best-effort — a missing item is not an error.
pub fn clear(store: &dyn SecretStore, user_id: &str) {
    let _ = store.delete(user_id);
}

/// One-time cleanup of the legacy #154 plaintext session file, superseded by
/// keychain storage (#199 S2). A pre-existing install left a long-lived refresh
/// token in `~/.nodespace/session-<user_id>.json`; delete it so no credential
/// lingers on disk. Best-effort, no-op if absent. Called once at daemon startup.
pub fn purge_legacy_file(user_id: &str) {
    if let Ok(home) = std::env::var("HOME") {
        let path = std::path::PathBuf::from(home)
            .join(".nodespace")
            .join(format!("session-{user_id}.json"));
        let _ = std::fs::remove_file(path);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::keychain::InMemoryStore;

    #[test]
    fn save_load_clear_round_trip() {
        let store = InMemoryStore::default();

        assert!(load(&store, "u1").is_none(), "nothing persisted yet");
        save(&store, "u1", "rt-abc", "https://pro.nodespace.ai").unwrap();

        let got = load(&store, "u1").expect("round-trips");
        assert_eq!(got.refresh_token, "rt-abc");
        assert_eq!(got.worker_url, "https://pro.nodespace.ai");

        // Overwrite (token rotation) replaces in place.
        save(&store, "u1", "rt-2", "https://pro.nodespace.ai").unwrap();
        assert_eq!(load(&store, "u1").unwrap().refresh_token, "rt-2");

        clear(&store, "u1");
        assert!(load(&store, "u1").is_none(), "cleared");
    }
}
