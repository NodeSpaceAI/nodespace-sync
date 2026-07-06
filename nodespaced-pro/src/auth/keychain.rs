//! OS keychain-backed secret storage for the Pro session (epic #199 S2).
//!
//! Replaces the `0600`-file credential-at-rest (#154): the rotating refresh token
//! now lives in the macOS keychain, never on disk and never in the libsql DB —
//! the S1 identity-model invariant (`docs/auto-signin-identity-model.md`).
//!
//! The store is a small trait so it can be dependency-injected: the daemon passes
//! [`KeychainStore`] (the real macOS keychain), tests pass [`InMemoryStore`] — so
//! the test suite never touches the real keychain (no prompts, no leftover items)
//! and stays parallel-safe (no process-global state).
//!
//! Dev-tooling secrets that are not tenant-scoped (e.g. the Supabase
//! service-role key used by `experiments/21-supabase-realtime-rust`) follow the
//! same item shape under a fixed service name (`nodespace.dev-tools`) instead of
//! `nodespace.<tenant_schema>`, so they never collide with a real session's
//! refresh token. Those consumers build outside this crate/workspace, so they
//! call `keyring::Entry` directly rather than through [`KeychainStore`].

use anyhow::{Context, Result};

/// A secret store keyed by an opaque account string. Values are the rotating
/// refresh token (wrapped in the session JSON by `session.rs`). `None` from
/// [`get`](SecretStore::get) means "no item" — distinct from an error.
pub trait SecretStore: Send + Sync {
    fn set(&self, account: &str, secret: &str) -> Result<()>;
    fn get(&self, account: &str) -> Result<Option<String>>;
    fn delete(&self, account: &str) -> Result<()>;
}

/// The real macOS keychain (generic password item) via the `keyring` crate.
///
/// **Tenant-scoped:** items live under `service = "nodespace.<tenant_schema>"`
/// (the S1 contract) so two tenants on one machine never collide — without the
/// schema scope, two daemons sharing a `user_id` (the account) would resolve to
/// the same item and clobber each other's refresh token. The account is the
/// daemon's stable `user_id`, the one value available at launch before any
/// session/JWT exists (so it, not the `supabase_uid`, keys the bootstrap item).
pub struct KeychainStore {
    service: String,
}

impl KeychainStore {
    pub fn new(tenant_schema: &str) -> Self {
        Self {
            service: format!("nodespace.{tenant_schema}"),
        }
    }
}

impl SecretStore for KeychainStore {
    fn set(&self, account: &str, secret: &str) -> Result<()> {
        keyring::Entry::new(&self.service, account)
            .context("open keychain entry")?
            .set_password(secret)
            .context("write keychain secret")
    }

    fn get(&self, account: &str) -> Result<Option<String>> {
        match keyring::Entry::new(&self.service, account)
            .context("open keychain entry")?
            .get_password()
        {
            Ok(secret) => Ok(Some(secret)),
            Err(keyring::Error::NoEntry) => Ok(None),
            Err(e) => Err(anyhow::Error::new(e).context("read keychain secret")),
        }
    }

    fn delete(&self, account: &str) -> Result<()> {
        match keyring::Entry::new(&self.service, account)
            .context("open keychain entry")?
            .delete_credential()
        {
            Ok(()) | Err(keyring::Error::NoEntry) => Ok(()), // absent == already gone
            Err(e) => Err(anyhow::Error::new(e).context("delete keychain secret")),
        }
    }
}

/// In-memory store for tests — never touches the real keychain.
#[cfg(test)]
#[derive(Default)]
pub struct InMemoryStore {
    items: std::sync::Mutex<std::collections::HashMap<String, String>>,
}

#[cfg(test)]
impl SecretStore for InMemoryStore {
    fn set(&self, account: &str, secret: &str) -> Result<()> {
        self.items
            .lock()
            .unwrap()
            .insert(account.to_string(), secret.to_string());
        Ok(())
    }
    fn get(&self, account: &str) -> Result<Option<String>> {
        Ok(self.items.lock().unwrap().get(account).cloned())
    }
    fn delete(&self, account: &str) -> Result<()> {
        self.items.lock().unwrap().remove(account);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn in_memory_store_round_trips() {
        let s = InMemoryStore::default();
        assert!(s.get("u1").unwrap().is_none(), "absent");
        s.set("u1", "secret-a").unwrap();
        assert_eq!(s.get("u1").unwrap().as_deref(), Some("secret-a"));
        s.set("u1", "secret-b").unwrap(); // overwrite
        assert_eq!(s.get("u1").unwrap().as_deref(), Some("secret-b"));
        s.delete("u1").unwrap();
        assert!(s.get("u1").unwrap().is_none(), "deleted");
        s.delete("u1").unwrap(); // delete-absent is a no-op, not an error
    }
}
