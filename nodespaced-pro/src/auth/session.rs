//! Persisted Pro session (#154) — survives daemon restarts so a returning user
//! resumes without re-signing-in.
//!
//! Stores ONLY the rotating **refresh token** + the worker URL — never the
//! access JWT (short-lived; a refresh grant re-mints it on boot). The file is
//! `0600` because the refresh token is a long-lived credential. On boot the
//! daemon seeds an already-expired [`super::token::TokenEntry`] carrying this
//! refresh token and lets the orchestrator's proactive-refresh step mint a fresh
//! JWT, so no new sign-in is needed.

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistedSession {
    pub refresh_token: String,
    pub worker_url: String,
}

/// `~/.nodespace/session-<user_id>.json` (mirrors `cloud_sync::sync_state_path`).
pub fn session_path(user_id: &str) -> Result<PathBuf> {
    let home = std::env::var("HOME").context("HOME unset; cannot resolve session path")?;
    Ok(PathBuf::from(home)
        .join(".nodespace")
        .join(format!("session-{user_id}.json")))
}

/// Persist the rotating refresh token + worker URL, created `0600` from the
/// start (no world-readable window). Best-effort — callers log and continue.
pub fn save(user_id: &str, refresh_token: &str, worker_url: &str) -> Result<()> {
    let path = session_path(user_id)?;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).ok();
    }
    let json = serde_json::to_vec_pretty(&PersistedSession {
        refresh_token: refresh_token.to_string(),
        worker_url: worker_url.to_string(),
    })?;
    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&path)
            .with_context(|| format!("open session file {path:?}"))?;
        f.write_all(&json)
            .with_context(|| format!("write session file {path:?}"))?;
    }
    #[cfg(not(unix))]
    std::fs::write(&path, &json).with_context(|| format!("write session file {path:?}"))?;
    Ok(())
}

/// Load a persisted session, or `None` if absent/unreadable/corrupt.
pub fn load(user_id: &str) -> Option<PersistedSession> {
    let path = session_path(user_id).ok()?;
    let bytes = std::fs::read(&path).ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// Remove the persisted session (explicit sign-out / terminal reauth).
pub fn clear(user_id: &str) {
    if let Ok(path) = session_path(user_id) {
        let _ = std::fs::remove_file(path);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn save_load_clear_round_trip() {
        // Isolate HOME so the test writes to a temp dir.
        let tmp = std::env::temp_dir().join(format!("ns-session-test-{}", std::process::id()));
        std::fs::create_dir_all(&tmp).unwrap();
        std::env::set_var("HOME", &tmp);

        assert!(load("u1").is_none(), "nothing persisted yet");
        save("u1", "rt-abc", "https://pro.nodespace.ai").unwrap();

        let got = load("u1").expect("round-trips");
        assert_eq!(got.refresh_token, "rt-abc");
        assert_eq!(got.worker_url, "https://pro.nodespace.ai");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(session_path("u1").unwrap())
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600, "session file must be 0600");
        }

        clear("u1");
        assert!(load("u1").is_none(), "cleared");
        let _ = std::fs::remove_dir_all(&tmp);
    }
}
