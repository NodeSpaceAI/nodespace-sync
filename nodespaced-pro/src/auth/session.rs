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

    // Write to a sibling temp at 0600, fsync, then atomically rename over the
    // target. Two reasons (it's a credential at rest):
    //   - atomicity: a crash mid-write never leaves a torn file — readers see the
    //     old or the new session, never a truncated middle.
    //   - perms: the final file IS the freshly-created 0600 temp's inode, so a
    //     pre-existing target with looser perms (older build / manual copy /
    //     restore-from-backup) can never persist a world-readable token. (`.mode`
    //     only applies on creation, so a plain rewrite-in-place would not retighten.)
    let tmp_path = path.with_extension("tmp");
    {
        use std::io::Write;
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut f = opts
            .open(&tmp_path)
            .with_context(|| format!("open temp session file {tmp_path:?}"))?;
        // Re-tighten in case a stale temp pre-existed with looser perms (mode on
        // OpenOptions only applies when the file is created).
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            f.set_permissions(std::fs::Permissions::from_mode(0o600))
                .ok();
        }
        f.write_all(&json)
            .with_context(|| format!("write temp session file {tmp_path:?}"))?;
        f.sync_all().ok();
    }
    std::fs::rename(&tmp_path, &path)
        .with_context(|| format!("persist session {tmp_path:?} -> {path:?}"))?;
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
            let p = session_path("u1").unwrap();
            let mode = std::fs::metadata(&p).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "session file must be 0600");

            // Rewrite over a pre-existing LOOSER-perm file must re-tighten to 0600
            // (the atomic temp+rename replaces the inode, so old perms can't stick).
            std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o644)).unwrap();
            save("u1", "rt-2", "https://pro.nodespace.ai").unwrap();
            let mode = std::fs::metadata(&p).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "rewrite must re-tighten to 0600");
            assert_eq!(load("u1").unwrap().refresh_token, "rt-2");
        }

        clear("u1");
        assert!(load("u1").is_none(), "cleared");
        let _ = std::fs::remove_dir_all(&tmp);
    }
}
