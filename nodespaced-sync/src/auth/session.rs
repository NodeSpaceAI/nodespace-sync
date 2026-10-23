//! Persisted Sync session (keychain-backed since S2) — survives daemon
//! restarts so a returning user resumes without re-signing-in.
//!
//! Stores ONLY the rotating **refresh token** in the OS keychain via [`super::keychain`] — never the access JWT (short-lived; a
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

#[derive(Clone, Serialize, Deserialize)]
pub struct PersistedSession {
    pub refresh_token: String,
}

/// The refresh token never reaches a log through `{:?}`.
impl std::fmt::Debug for PersistedSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PersistedSession")
            .field("refresh_token", &"<redacted>")
            .finish()
    }
}

/// Persist the rotating refresh token to the keychain. The store is already scoped
/// to one workspace (`service = nodespace.<tenant schema>`), so there is one item
/// per workspace and `user_id` is its account. The Worker host is NOT stored: it
/// comes from the plist environment on every boot. Best-effort at the call site —
/// callers log and continue.
pub fn save(store: &dyn SecretStore, user_id: &str, refresh_token: &str) -> Result<()> {
    let json = serde_json::to_string(&PersistedSession {
        refresh_token: refresh_token.to_string(),
    })?;
    store.set(user_id, &json)
}

/// Load a persisted session, or `None` if absent/unreadable/corrupt.
pub fn load(store: &dyn SecretStore, user_id: &str) -> Option<PersistedSession> {
    let json = store.get(user_id).ok().flatten()?;
    serde_json::from_str(&json).ok()
}

/// Remove the persisted session from the keychain (explicit sign-out / terminal
/// reauth). A missing item is not an error — the store treats absent as already
/// gone.
///
/// Returns the store's result rather than swallowing it: a delete that fails for
/// a real reason (a locked keychain, a revoked ACL) leaves a live refresh token
/// behind, which is precisely the state sign-out exists to prevent. Callers must
/// surface the failure — they cannot fix it, but a silent success here is
/// indistinguishable from a credential that was never destroyed.
pub fn clear(store: &dyn SecretStore, user_id: &str) -> Result<()> {
    store.delete(user_id)
}

/// One-time cleanup of the legacy plaintext session file, superseded by
/// keychain storage (S2). A pre-existing install left a long-lived refresh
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
        save(&store, "u1", "rt-abc").unwrap();

        let got = load(&store, "u1").expect("round-trips");
        assert_eq!(got.refresh_token, "rt-abc");

        // Overwrite (token rotation) replaces in place.
        save(&store, "u1", "rt-2").unwrap();
        assert_eq!(load(&store, "u1").unwrap().refresh_token, "rt-2");

        clear(&store, "u1").expect("delete succeeds");
        assert!(load(&store, "u1").is_none(), "cleared");
    }

    /// Restart after a revoke/sign-out cannot auto-resume. Boot's silent
    /// resume is gated on `load(...)` returning `Some` — only then does it
    /// seed the token bus and spawn the orchestrator. Once the keychain
    /// item is wiped (sign-out or a server-side revoke), `load` returns
    /// `None`, so the resume branch is never entered and the daemon falls
    /// through to the sign-in wait instead of a silent session.
    #[test]
    fn restart_after_revoke_has_no_session_to_resume() {
        let store = InMemoryStore::default();

        // A live session was persisted, then revoked / signed-out (keychain wiped).
        save(&store, "u1", "rt-abc").unwrap();
        assert!(
            load(&store, "u1").is_some(),
            "precondition: session present"
        );
        clear(&store, "u1").expect("delete succeeds");

        // Boot's `if let Some(sess) = load(...)` guard: no item → no resume.
        match load(&store, "u1") {
            Some(_) => panic!("must not auto-resume a wiped session"),
            None => { /* falls through to the sign-in wait — no silent session */ }
        }
    }

    #[test]
    fn debug_output_never_carries_the_refresh_token() {
        let shown = format!(
            "{:?}",
            PersistedSession {
                refresh_token: "secret-refresh-token".into()
            }
        );
        assert!(!shown.contains("secret-refresh-token"), "{shown}");
    }
}
