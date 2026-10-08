//! OS keychain-backed secret storage for the Sync session (S2).
//!
//! Replaces the `0600`-file credential-at-rest: the rotating refresh token
//! now lives in the macOS keychain, never on disk and never in the libsql DB —
//! the S1 identity-model invariant (`docs/auto-signin-identity-model.md`).
//!
//! The store is a small trait so it can be dependency-injected: the daemon passes
//! [`KeychainStoreFactory`] (the real macOS keychain), tests pass
//! [`InMemoryStoreFactory`] — so an injected path never touches the real keychain
//! (no prompts, no leftover items) and stays parallel-safe (no process-global
//! state).
//!
//! Injection is universal: [`KeychainStoreFactory`] is the only thing that
//! constructs a [`KeychainStore`], and every session read, write and delete goes
//! through the factory the `CloudSyncSvc` was built with. A test can therefore
//! exercise the *resume* path — "a database switch after sign-out must not find a
//! credential to resume from" — against substitute stores, rather than only
//! asserting that an item was deleted.
//!
//! Dev-tooling secrets that are not tenant-scoped (e.g. a Supabase
//! service-role key used by out-of-workspace dev tooling) follow the
//! same item shape under a fixed service name (`nodespace.dev-tools`) instead of
//! `nodespace.<tenant_schema>`, so they never collide with a real session's
//! refresh token. Those consumers build outside this crate/workspace, so they
//! call `keyring::Entry` directly rather than through [`KeychainStore`].

use anyhow::{Context, Result};
use std::sync::Arc;

/// A secret store keyed by an opaque account string. Values are the rotating
/// refresh token (wrapped in the session JSON by `session.rs`). `None` from
/// [`get`](SecretStore::get) means "no item" — distinct from an error.
pub trait SecretStore: Send + Sync {
    fn set(&self, account: &str, secret: &str) -> Result<()>;
    fn get(&self, account: &str) -> Result<Option<String>>;
    fn delete(&self, account: &str) -> Result<()>;
}

/// Mints a [`SecretStore`] for one tenant schema.
///
/// Items are tenant-scoped (`service = "nodespace.<tenant_schema>"`), and under
/// ADR-053 one daemon can hold a persisted session per registered database — each
/// under its own tenant's service name. A caller that must act on *every* one of
/// them (sign-out) therefore cannot be handed a single store; it needs to build
/// one per schema, so this factory is the injection point for those callers
/// (tests substitute an in-memory factory and never touch the real keychain).
pub trait SecretStoreFactory: Send + Sync {
    fn store_for(&self, tenant_schema: &str) -> Arc<dyn SecretStore>;
}

/// The real OS keychain: one [`KeychainStore`] per tenant schema.
pub struct KeychainStoreFactory;

impl SecretStoreFactory for KeychainStoreFactory {
    fn store_for(&self, tenant_schema: &str) -> Arc<dyn SecretStore> {
        Arc::new(KeychainStore::new(tenant_schema))
    }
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

/// The keychain service name of one workspace's item: `nodespace.<tenant schema>`
/// (ADR-096 §7). One item per workspace, so two workspaces on one machine never
/// share or clobber a refresh token.
pub fn keychain_service(tenant_schema: &str) -> String {
    format!("nodespace.{tenant_schema}")
}

impl KeychainStore {
    pub fn new(tenant_schema: &str) -> Self {
        Self {
            service: keychain_service(tenant_schema),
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
    /// When set, [`delete`](SecretStore::delete) fails and leaves the item in
    /// place — the shape a locked keychain or a revoked ACL has. Lets a test
    /// exercise the branch where a credential provably survives a sign-out.
    deletes_fail: std::sync::atomic::AtomicBool,
    /// When set, [`delete`](SecretStore::delete) reports success and leaves the
    /// item in place — the nastier shape, because the caller has no error to react
    /// to. A real keychain can do this when the delete lands on a different item
    /// than the read resolves to, or when another writer re-creates it. Lets a test
    /// prove sign-out confirms destruction rather than trusting the return value.
    deletes_lie: std::sync::atomic::AtomicBool,
}

#[cfg(test)]
impl InMemoryStore {
    /// Make every later `delete` on this store fail, modelling an OS keychain
    /// that refuses the removal.
    pub fn fail_deletes(&self) {
        self.deletes_fail
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Make every later `delete` on this store report success while leaving the
    /// item readable, modelling a removal that silently did not take.
    pub fn lie_about_deletes(&self) {
        self.deletes_lie
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }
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
        if self.deletes_fail.load(std::sync::atomic::Ordering::SeqCst) {
            // The item deliberately stays: a failed delete means the credential
            // survived, which is the state callers must not mistake for success.
            anyhow::bail!("keychain delete refused (test)");
        }
        if self.deletes_lie.load(std::sync::atomic::Ordering::SeqCst) {
            // Success reported, item kept — the caller learns nothing from the
            // return value and has to read back to find out.
            return Ok(());
        }
        self.items.lock().unwrap().remove(account);
        Ok(())
    }
}

/// In-memory factory for tests: one [`InMemoryStore`] per tenant schema, created
/// on first use and handed back on every later call for that schema — so a test
/// can seed a session for a tenant and afterwards assert against the very item
/// the code under test acted on.
#[cfg(test)]
#[derive(Default)]
pub struct InMemoryStoreFactory {
    stores: std::sync::Mutex<std::collections::HashMap<String, Arc<InMemoryStore>>>,
}

#[cfg(test)]
impl InMemoryStoreFactory {
    /// The store backing `tenant_schema`, creating it on first use.
    pub fn store(&self, tenant_schema: &str) -> Arc<InMemoryStore> {
        Arc::clone(
            self.stores
                .lock()
                .unwrap()
                .entry(tenant_schema.to_string())
                .or_default(),
        )
    }
}

#[cfg(test)]
impl SecretStoreFactory for InMemoryStoreFactory {
    fn store_for(&self, tenant_schema: &str) -> Arc<dyn SecretStore> {
        self.store(tenant_schema)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keychain_item_is_one_per_workspace_under_nodespace_dot_schema() {
        assert_eq!(keychain_service("tenant_acme"), "nodespace.tenant_acme");
        assert_ne!(
            keychain_service("tenant_acme"),
            keychain_service("tenant_beta")
        );
        assert_eq!(
            KeychainStore::new("tenant_acme").service,
            "nodespace.tenant_acme"
        );
    }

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

    /// The refusing-store harness must actually refuse *and* keep the item, so a
    /// test asserting "the credential survived a failed delete" is asserting the
    /// real thing rather than a store that quietly succeeded.
    #[test]
    fn a_refusing_store_reports_the_failure_and_keeps_the_item() {
        let s = InMemoryStore::default();
        s.set("u1", "secret").unwrap();
        s.fail_deletes();

        assert!(s.delete("u1").is_err(), "the delete failure is surfaced");
        assert_eq!(
            s.get("u1").unwrap().as_deref(),
            Some("secret"),
            "a refused delete leaves the credential in place"
        );
    }

    /// The lying-store harness must report success while keeping the item, so a test
    /// asserting "sign-out confirmed destruction rather than trusting the return
    /// value" is asserting the real thing.
    #[test]
    fn a_lying_store_reports_success_and_keeps_the_item() {
        let s = InMemoryStore::default();
        s.set("u1", "secret").unwrap();
        s.lie_about_deletes();

        s.delete("u1").expect("the delete claims to have succeeded");
        assert_eq!(
            s.get("u1").unwrap().as_deref(),
            Some("secret"),
            "the credential is still readable — only a read-back can tell"
        );
    }

    /// The factory's whole point is tenant scoping: two schemas must resolve to
    /// two independent stores (so one tenant's session can never be read or
    /// deleted through another's), while one schema always resolves to the same
    /// store (so a write and a later read agree — the real keychain's behaviour).
    #[test]
    fn factory_isolates_stores_per_tenant_schema() {
        let f = InMemoryStoreFactory::default();

        f.store_for("tenant_a").set("u1", "a").unwrap();
        f.store_for("tenant_b").set("u1", "b").unwrap();

        assert_eq!(
            f.store_for("tenant_a").get("u1").unwrap().as_deref(),
            Some("a")
        );
        assert_eq!(
            f.store_for("tenant_b").get("u1").unwrap().as_deref(),
            Some("b")
        );

        // Deleting one tenant's item leaves the other's intact.
        f.store_for("tenant_a").delete("u1").unwrap();
        assert!(f.store_for("tenant_a").get("u1").unwrap().is_none());
        assert_eq!(
            f.store_for("tenant_b").get("u1").unwrap().as_deref(),
            Some("b")
        );

        // An unseen schema is empty, not an error.
        assert!(f
            .store_for("tenant_never_used")
            .get("u1")
            .unwrap()
            .is_none());
    }
}
