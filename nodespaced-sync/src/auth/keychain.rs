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

/// A debug-build-only session store: one `0600` file per (tenant schema, account)
/// under one directory, for a dev daemon whose Sync session must survive restarts
/// without the OS keychain.
///
/// This type does not exist in release builds (`cfg(debug_assertions)`), so no
/// plaintext refresh token can ship. The daemon selects it only when
/// `NODESPACED_SYNC_SESSION_DIR` is set (see `cloud_sync::secret_stores_for_build`).
///
/// File name: `session-<schema>-<account>.json`. The schema is a Postgres
/// identifier (`[A-Za-z0-9_]`, no `-`), so the first `-` after `session-` always
/// ends it and two (schema, account) pairs never map to one file; every other
/// character is refused rather than rewritten. An upper-case letter is written as
/// `+` followed by its lower-case form (`+` is not an accepted character), so names
/// that differ only in case stay distinct files on a case-insensitive filesystem.
///
/// Writes go to a sibling temp file created with mode `0600` at creation (never
/// widened and narrowed afterwards) and are renamed over the target, then the
/// directory is fsynced, so a reader sees the old or the new file, never a partial
/// one, and a completed write survives a crash. A temp file left behind by a crash
/// (named `.session-tmp-<schema>-<account>~<pid>~<n>`) is deleted by the next write
/// or delete for the same schema and account once its writer is gone.
///
/// The directory is created `0700`. An existing directory is refused when it is a
/// symlink, is not owned by the effective user, or is group- or world-accessible.
///
/// Honest limit: any process of the same macOS user can read these files. The
/// keychain does not give that away; this store trades it for restartable dev
/// daemons.
#[cfg(debug_assertions)]
pub struct FileStoreFactory {
    dir: std::path::PathBuf,
}

#[cfg(debug_assertions)]
impl FileStoreFactory {
    /// Validate `dir` (absolute; created `0700` if absent; not group/world
    /// accessible if present) and build the factory.
    #[cfg(unix)]
    pub fn new(dir: impl Into<std::path::PathBuf>) -> Result<Self> {
        use std::os::unix::fs::{DirBuilderExt, PermissionsExt};

        let dir = dir.into();
        anyhow::ensure!(
            dir.is_absolute(),
            "session directory must be an absolute path: {}",
            dir.display()
        );
        if std::fs::symlink_metadata(&dir).is_err() {
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(&dir)
                .with_context(|| format!("create session directory {}", dir.display()))?;
        }
        // `symlink_metadata`: a symlink at the directory path is refused, not followed.
        let meta = std::fs::symlink_metadata(&dir)
            .with_context(|| format!("inspect session directory {}", dir.display()))?;
        anyhow::ensure!(
            !meta.file_type().is_symlink(),
            "session directory {} is a symlink; point the variable at the real directory",
            dir.display()
        );
        anyhow::ensure!(
            meta.is_dir(),
            "session path is not a directory: {}",
            dir.display()
        );
        // SAFETY: geteuid has no preconditions and cannot fail.
        let euid = unsafe { libc::geteuid() };
        anyhow::ensure!(
            std::os::unix::fs::MetadataExt::uid(&meta) == euid,
            "session directory {} is not owned by the current user",
            dir.display()
        );
        anyhow::ensure!(
            meta.permissions().mode() & 0o077 == 0,
            "session directory {} is accessible to group or others; it must be mode 0700",
            dir.display()
        );
        Ok(Self { dir })
    }

    #[cfg(not(unix))]
    pub fn new(_dir: impl Into<std::path::PathBuf>) -> Result<Self> {
        anyhow::bail!("the file session store needs Unix file modes")
    }
}

#[cfg(debug_assertions)]
impl SecretStoreFactory for FileStoreFactory {
    fn store_for(&self, tenant_schema: &str) -> Arc<dyn SecretStore> {
        Arc::new(FileStore {
            dir: self.dir.clone(),
            schema: tenant_schema.to_string(),
        })
    }
}

/// Stands in for [`FileStoreFactory`] when the configured directory was refused:
/// every read and write fails (a read is then "no session", a write is logged by
/// its caller), so a refused directory never falls back to the real keychain.
#[cfg(debug_assertions)]
pub struct RefusedFileStoreFactory {
    reason: String,
}

#[cfg(debug_assertions)]
impl RefusedFileStoreFactory {
    pub fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }
}

#[cfg(debug_assertions)]
impl SecretStoreFactory for RefusedFileStoreFactory {
    fn store_for(&self, _tenant_schema: &str) -> Arc<dyn SecretStore> {
        Arc::new(RefusedFileStore {
            reason: self.reason.clone(),
        })
    }
}

#[cfg(debug_assertions)]
struct RefusedFileStore {
    reason: String,
}

#[cfg(debug_assertions)]
impl SecretStore for RefusedFileStore {
    fn set(&self, _account: &str, _secret: &str) -> Result<()> {
        anyhow::bail!("file session store refused: {}", self.reason)
    }
    fn get(&self, _account: &str) -> Result<Option<String>> {
        anyhow::bail!("file session store refused: {}", self.reason)
    }
    fn delete(&self, _account: &str) -> Result<()> {
        anyhow::bail!("file session store refused: {}", self.reason)
    }
}

#[cfg(debug_assertions)]
struct FileStore {
    dir: std::path::PathBuf,
    schema: String,
}

#[cfg(debug_assertions)]
impl FileStore {
    /// `session-<schema>-<account>.json` with upper-case letters escaped (see
    /// [`FileStoreFactory`]), or an error for any character not accepted.
    fn path(&self, account: &str) -> Result<std::path::PathBuf> {
        let (schema, account) = self.encoded(account)?;
        Ok(self.dir.join(format!("session-{schema}-{account}.json")))
    }

    fn encoded(&self, account: &str) -> Result<(String, String)> {
        let schema_ok = !self.schema.is_empty()
            && self
                .schema
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_');
        let account_ok = !account.is_empty()
            && account
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'));
        anyhow::ensure!(
            schema_ok && account_ok,
            "tenant schema or account has characters the file session store does not accept"
        );
        Ok((escape_case(&self.schema), escape_case(account)))
    }

    /// `.session-tmp-<schema>-<account>~` : every temp file of this schema and
    /// account starts with this, and `~` is not an accepted account character, so
    /// no other account's temp file does.
    fn temp_prefix(&self, account: &str) -> Result<String> {
        let (schema, account) = self.encoded(account)?;
        Ok(format!(".session-tmp-{schema}-{account}~"))
    }

    /// Delete leftover temp files of this schema and account whose writer is gone.
    /// Only a name of exactly `<prefix><pid>~<n>` in the store's own directory is
    /// touched. Callers hold `SET_LOCK`, so no temp file of this process is in flight.
    #[cfg(unix)]
    fn sweep_temp_files(&self, account: &str) -> Result<()> {
        let prefix = self.temp_prefix(account)?;
        let entries = match std::fs::read_dir(&self.dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(anyhow::Error::new(e).context("list session directory")),
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(rest) = name.to_str().and_then(|n| n.strip_prefix(&prefix)) else {
                continue;
            };
            let Some((pid, seq)) = rest.split_once('~') else {
                continue;
            };
            let (Ok(pid), true) = (
                pid.parse::<u32>(),
                !seq.is_empty() && seq.bytes().all(|b| b.is_ascii_digit()),
            ) else {
                continue;
            };
            // Only a regular file (never a symlink or directory) is removed.
            let is_file = entry.file_type().is_ok_and(|t| t.is_file());
            if is_file && (pid == std::process::id() || !process_is_alive(pid)) {
                let _ = std::fs::remove_file(entry.path());
            }
        }
        Ok(())
    }
}

/// Upper-case ASCII letter `X` becomes `+x`; everything else is unchanged.
#[cfg(debug_assertions)]
fn escape_case(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        if c.is_ascii_uppercase() {
            out.push('+');
            out.push(c.to_ascii_lowercase());
        } else {
            out.push(c);
        }
    }
    out
}

/// True when `pid` names a live process (or one this user may not signal).
#[cfg(all(debug_assertions, unix))]
fn process_is_alive(pid: u32) -> bool {
    let Ok(pid) = libc::pid_t::try_from(pid) else {
        return true; // not a real pid: leave the file alone
    };
    // SAFETY: signal 0 only checks that the process exists.
    let rc = unsafe { libc::kill(pid, 0) };
    rc == 0 || std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
}

/// fsync a directory so a rename inside it is durable.
#[cfg(all(debug_assertions, unix))]
fn sync_dir(dir: &std::path::Path) -> Result<()> {
    #[cfg(test)]
    DIR_SYNCS.with(|c| c.set(c.get() + 1));
    std::fs::File::open(dir)
        .and_then(|d| d.sync_all())
        .with_context(|| format!("sync session directory {}", dir.display()))
}

#[cfg(all(test, debug_assertions, unix))]
thread_local! {
    static DIR_SYNCS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

/// Serializes writes and deletes within the process, so the temp-file sweep never
/// removes a temp file another thread is still writing.
#[cfg(all(debug_assertions, unix))]
static SET_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(debug_assertions)]
impl SecretStore for FileStore {
    #[cfg(unix)]
    fn set(&self, account: &str, secret: &str) -> Result<()> {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        use std::sync::atomic::{AtomicU64, Ordering};

        static SEQ: AtomicU64 = AtomicU64::new(0);

        let path = self.path(account)?;
        let _guard = SET_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        self.sweep_temp_files(account)?;
        let tmp = self.dir.join(format!(
            "{}{}~{}",
            self.temp_prefix(account)?,
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let written = (|| -> Result<()> {
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&tmp)
                .with_context(|| format!("create temp session file in {}", self.dir.display()))?;
            file.write_all(secret.as_bytes())
                .context("write session file")?;
            file.sync_all().context("sync session file")?;
            std::fs::rename(&tmp, &path)
                .with_context(|| format!("replace session file {}", path.display()))
        })();
        if written.is_err() {
            let _ = std::fs::remove_file(&tmp);
            return written;
        }
        sync_dir(&self.dir)
    }

    #[cfg(not(unix))]
    fn set(&self, _account: &str, _secret: &str) -> Result<()> {
        anyhow::bail!("the file session store needs Unix file modes")
    }

    fn get(&self, account: &str) -> Result<Option<String>> {
        let path = self.path(account)?;
        match std::fs::read_to_string(&path) {
            Ok(text) => Ok(Some(text)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => {
                // Path only, never contents; the caller treats this as no session.
                tracing::warn!(path = %path.display(), error = %e, "session file unreadable");
                Err(anyhow::Error::new(e).context("read session file"))
            }
        }
    }

    fn delete(&self, account: &str) -> Result<()> {
        let path = self.path(account)?;
        #[cfg(unix)]
        {
            let _guard = SET_LOCK.lock().unwrap_or_else(|e| e.into_inner());
            let _ = self.sweep_temp_files(account); // best effort; the delete itself still runs
        }
        match std::fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(anyhow::Error::new(e).context("delete session file")),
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

#[cfg(all(test, debug_assertions, unix))]
mod file_store_tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn mode(p: &std::path::Path) -> u32 {
        std::fs::metadata(p).unwrap().permissions().mode() & 0o777
    }

    fn factory(root: &tempfile::TempDir) -> (FileStoreFactory, std::path::PathBuf) {
        let dir = root.path().join("sessions");
        (FileStoreFactory::new(&dir).unwrap(), dir)
    }

    #[test]
    fn file_store_round_trips_overwrites_and_reads_absent_as_none() {
        let root = tempfile::tempdir().unwrap();
        let (f, dir) = factory(&root);
        let s = f.store_for("tenant_acme");
        assert!(s.get("u1").unwrap().is_none(), "absent");
        s.set("u1", "secret-a").unwrap();
        assert_eq!(s.get("u1").unwrap().as_deref(), Some("secret-a"));
        s.set("u1", "secret-b").unwrap();
        assert_eq!(s.get("u1").unwrap().as_deref(), Some("secret-b"));
        assert!(dir.join("session-tenant_acme-u1.json").is_file());
        // A factory over the same directory (a restart) sees the same item.
        let again = FileStoreFactory::new(&dir).unwrap();
        assert_eq!(
            again.store_for("tenant_acme").get("u1").unwrap().as_deref(),
            Some("secret-b")
        );
    }

    #[test]
    fn file_store_separates_tenants_and_accounts() {
        let root = tempfile::tempdir().unwrap();
        let (f, _dir) = factory(&root);
        f.store_for("tenant_a").set("u-1", "a1").unwrap();
        f.store_for("tenant_b").set("u-1", "b1").unwrap();
        f.store_for("tenant_a").set("u-2", "a2").unwrap();
        assert_eq!(
            f.store_for("tenant_a").get("u-1").unwrap().as_deref(),
            Some("a1")
        );
        assert_eq!(
            f.store_for("tenant_b").get("u-1").unwrap().as_deref(),
            Some("b1")
        );
        assert_eq!(
            f.store_for("tenant_a").get("u-2").unwrap().as_deref(),
            Some("a2")
        );
        f.store_for("tenant_a").delete("u-1").unwrap();
        assert!(f.store_for("tenant_a").get("u-1").unwrap().is_none());
        assert_eq!(
            f.store_for("tenant_b").get("u-1").unwrap().as_deref(),
            Some("b1")
        );
    }

    #[test]
    fn file_store_refuses_names_that_could_escape_or_collide() {
        let root = tempfile::tempdir().unwrap();
        let (f, dir) = factory(&root);
        assert!(f.store_for("tenant_a").set("../evil", "x").is_err());
        assert!(f.store_for("tenant_a").set("a/b", "x").is_err());
        assert!(
            f.store_for("tenant-a").set("u", "x").is_err(),
            "dash in schema"
        );
        assert!(f.store_for("").set("u", "x").is_err());
        assert!(f.store_for("tenant_a").set("", "x").is_err());
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
        assert!(!root.path().join("evil").exists());
    }

    #[test]
    fn file_store_creates_file_0600_in_a_0700_directory() {
        let root = tempfile::tempdir().unwrap();
        let (f, dir) = factory(&root);
        f.store_for("tenant_acme").set("u1", "s").unwrap();
        assert_eq!(mode(&dir), 0o700);
        assert_eq!(mode(&dir.join("session-tenant_acme-u1.json")), 0o600);
        // A rewrite keeps the mode too.
        f.store_for("tenant_acme").set("u1", "s2").unwrap();
        assert_eq!(mode(&dir.join("session-tenant_acme-u1.json")), 0o600);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn file_store_dir_is_0700_even_under_a_permissive_umask() {
        let root = tempfile::tempdir().unwrap();
        // Created nested: both new levels must be 0700, whatever the umask.
        let dir = root.path().join("a").join("b");
        let old = unsafe { libc::umask(0o000) };
        let made = FileStoreFactory::new(&dir);
        unsafe { libc::umask(old) };
        made.unwrap();
        assert_eq!(mode(&dir), 0o700);
    }

    #[test]
    fn file_store_refuses_relative_and_group_or_world_accessible_directories() {
        assert!(FileStoreFactory::new("relative/sessions").is_err());
        assert!(FileStoreFactory::new("").is_err());
        let root = tempfile::tempdir().unwrap();
        for bad in [0o750, 0o705, 0o755, 0o770, 0o777] {
            let dir = root.path().join(format!("d{bad:o}"));
            std::fs::create_dir(&dir).unwrap();
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(bad)).unwrap();
            assert!(
                FileStoreFactory::new(&dir).is_err(),
                "{bad:o} must be refused"
            );
        }
        let ok = root.path().join("ok");
        std::fs::create_dir(&ok).unwrap();
        std::fs::set_permissions(&ok, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(FileStoreFactory::new(&ok).is_ok());
        let file = root.path().join("a-file");
        std::fs::write(&file, "x").unwrap();
        assert!(
            FileStoreFactory::new(&file).is_err(),
            "a file is not a directory"
        );
    }

    #[test]
    fn file_store_replace_is_atomic_and_leaves_no_temp_file() {
        let root = tempfile::tempdir().unwrap();
        let (f, dir) = factory(&root);
        let s = f.store_for("tenant_acme");
        s.set("u1", "first").unwrap();
        let target = dir.join("session-tenant_acme-u1.json");
        let inode_before =
            std::os::unix::fs::MetadataExt::ino(&std::fs::metadata(&target).unwrap());
        // Hold the old file open: an in-place truncate would change what it reads.
        let mut held = std::fs::File::open(&target).unwrap();
        s.set("u1", "second-longer-value").unwrap();
        let mut old = String::new();
        std::io::Read::read_to_string(&mut held, &mut old).unwrap();
        assert_eq!(
            old, "first",
            "the replaced file is a new file, not a rewrite"
        );
        let inode_after = std::os::unix::fs::MetadataExt::ino(&std::fs::metadata(&target).unwrap());
        assert_ne!(inode_before, inode_after);
        assert_eq!(s.get("u1").unwrap().as_deref(), Some("second-longer-value"));
        let names: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names, ["session-tenant_acme-u1.json"], "no temp file left");
    }

    #[test]
    fn file_store_failed_write_leaves_the_old_value_and_no_temp_file() {
        let root = tempfile::tempdir().unwrap();
        let (f, dir) = factory(&root);
        let s = f.store_for("tenant_acme");
        s.set("u1", "keep").unwrap();
        // Make the rename fail: the target path becomes a non-empty directory.
        std::fs::remove_file(dir.join("session-tenant_acme-u1.json")).unwrap();
        std::fs::create_dir(dir.join("session-tenant_acme-u1.json")).unwrap();
        std::fs::write(dir.join("session-tenant_acme-u1.json").join("x"), "x").unwrap();
        assert!(s.set("u1", "new").is_err());
        let leftovers: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with(".session-tmp"))
            .collect();
        assert!(leftovers.is_empty(), "{leftovers:?}");
    }

    #[test]
    fn file_store_delete_removes_the_file_and_is_idempotent() {
        let root = tempfile::tempdir().unwrap();
        let (f, dir) = factory(&root);
        let s = f.store_for("tenant_acme");
        s.set("u1", "s").unwrap();
        s.delete("u1").unwrap();
        assert!(!dir.join("session-tenant_acme-u1.json").exists());
        s.delete("u1").unwrap();
        assert!(s.get("u1").unwrap().is_none());
    }

    #[test]
    fn a_corrupt_or_unreadable_session_file_is_no_session() {
        let root = tempfile::tempdir().unwrap();
        let (f, dir) = factory(&root);
        let s = f.store_for("tenant_acme");
        let path = dir.join("session-tenant_acme-u1.json");
        std::fs::write(&path, "{ not json").unwrap();
        assert!(crate::auth::session::load(&*s, "u1").is_none(), "corrupt");
        std::fs::write(&path, [0xff, 0xfe, 0x00]).unwrap();
        assert!(crate::auth::session::load(&*s, "u1").is_none(), "not utf-8");
        std::fs::write(&path, "{}").unwrap();
        assert!(
            crate::auth::session::load(&*s, "u1").is_none(),
            "wrong shape"
        );
        // A directory where the file should be: unreadable, still no session.
        std::fs::remove_file(&path).unwrap();
        std::fs::create_dir(&path).unwrap();
        assert!(
            crate::auth::session::load(&*s, "u1").is_none(),
            "unreadable"
        );
    }

    fn names(dir: &std::path::Path) -> Vec<String> {
        let mut v: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        v.sort();
        v
    }

    /// A pid that is not a live process: spawn a child and reap it.
    fn dead_pid() -> u32 {
        let mut child = std::process::Command::new("true").spawn().unwrap();
        let pid = child.id();
        child.wait().unwrap();
        pid
    }

    #[test]
    fn file_store_syncs_the_directory_after_the_rename() {
        let root = tempfile::tempdir().unwrap();
        let (f, _dir) = factory(&root);
        let before = DIR_SYNCS.with(|c| c.get());
        f.store_for("tenant_acme").set("u1", "s").unwrap();
        assert_eq!(DIR_SYNCS.with(|c| c.get()), before + 1);
    }

    #[test]
    fn file_store_sweeps_leftover_temp_files_of_its_own_schema_and_account_only() {
        let root = tempfile::tempdir().unwrap();
        let (f, dir) = factory(&root);
        let dead = dead_pid();
        let live = std::process::id();
        let mine_dead = format!(".session-tmp-tenant_acme-u1~{dead}~0");
        let mine_own = format!(".session-tmp-tenant_acme-u1~{live}~77");
        // Not this store's pattern: another account (also one whose name extends
        // this one), another schema, a live foreign writer, a malformed name, an
        // unrelated file, and a directory with a matching name.
        let keep = [
            format!(".session-tmp-tenant_acme-u2~{dead}~0"),
            format!(".session-tmp-tenant_acme-u1-x~{dead}~0"),
            format!(".session-tmp-tenant_other-u1~{dead}~0"),
            ".session-tmp-tenant_acme-u1~notapid~0".to_string(),
            format!(".session-tmp-tenant_acme-u1~{dead}"),
            format!(".session-tmp-tenant_acme-u1~{dead}~"),
            "notes.txt".to_string(),
            "session-tenant_acme-u2.json".to_string(),
        ];
        for n in [&mine_dead, &mine_own].into_iter().chain(keep.iter()) {
            std::fs::write(dir.join(n), "leftover").unwrap();
        }
        let dir_named = format!(".session-tmp-tenant_acme-u1~{dead}~9");
        std::fs::create_dir(dir.join(&dir_named)).unwrap();
        // A parent process is alive and not us: its temp file must survive.
        let foreign_live = format!(".session-tmp-tenant_acme-u1~{}~5", unsafe {
            libc::getppid()
        });
        std::fs::write(dir.join(&foreign_live), "inflight").unwrap();

        f.store_for("tenant_acme").set("u1", "s").unwrap();

        let left = names(&dir);
        assert!(!left.contains(&mine_dead), "dead writer's temp file swept");
        assert!(!left.contains(&mine_own), "own stale temp file swept");
        for k in keep.iter().chain([&dir_named, &foreign_live]) {
            assert!(left.contains(k), "{k} must not be touched: {left:?}");
        }
        assert!(left.contains(&"session-tenant_acme-u1.json".to_string()));

        // delete sweeps too.
        let again = format!(".session-tmp-tenant_acme-u1~{dead}~1");
        std::fs::write(dir.join(&again), "leftover").unwrap();
        f.store_for("tenant_acme").delete("u1").unwrap();
        assert!(!names(&dir).contains(&again));
    }

    #[test]
    fn file_store_keeps_names_that_differ_only_in_case_in_separate_files() {
        let root = tempfile::tempdir().unwrap();
        let (f, dir) = factory(&root);
        let s = f.store_for("tenant_acme");
        s.set("User1", "upper").unwrap();
        s.set("user1", "lower").unwrap();
        f.store_for("Tenant_acme")
            .set("user1", "schema-upper")
            .unwrap();
        assert_eq!(s.get("User1").unwrap().as_deref(), Some("upper"));
        assert_eq!(s.get("user1").unwrap().as_deref(), Some("lower"));
        assert_eq!(
            f.store_for("Tenant_acme").get("user1").unwrap().as_deref(),
            Some("schema-upper")
        );
        // Distinct names even when compared case-insensitively.
        let lowered: std::collections::HashSet<_> =
            names(&dir).iter().map(|n| n.to_lowercase()).collect();
        assert_eq!(lowered.len(), 3, "{:?}", names(&dir));
        // The `+` escape cannot be spelled by a caller.
        assert!(s.set("+user1", "x").is_err());
    }

    #[test]
    fn file_store_refuses_a_symlinked_directory() {
        let root = tempfile::tempdir().unwrap();
        let real = root.path().join("real");
        std::fs::create_dir(&real).unwrap();
        std::fs::set_permissions(&real, std::fs::Permissions::from_mode(0o700)).unwrap();
        let link = root.path().join("link");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let err = FileStoreFactory::new(&link)
            .err()
            .expect("refused")
            .to_string();
        assert!(err.contains("symlink"), "{err}");
        assert!(FileStoreFactory::new(&real).is_ok());
        // A dangling symlink is refused, not created through.
        let dangling = root.path().join("dangling");
        std::os::unix::fs::symlink(root.path().join("nowhere"), &dangling).unwrap();
        assert!(FileStoreFactory::new(&dangling).is_err());
        assert!(!root.path().join("nowhere").exists());
    }

    #[test]
    fn file_store_refuses_a_directory_owned_by_another_user() {
        // `/` is owned by root; skip only when the tests themselves run as root.
        if unsafe { libc::geteuid() } == 0 {
            return;
        }
        let err = FileStoreFactory::new("/")
            .err()
            .expect("refused")
            .to_string();
        assert!(err.contains("not owned by the current user"), "{err}");
    }

    #[test]
    fn a_refused_directory_never_yields_a_session_or_a_write() {
        let f = RefusedFileStoreFactory::new("bad dir");
        let s = f.store_for("tenant_acme");
        assert!(s.set("u1", "x").is_err());
        assert!(s.get("u1").is_err());
        assert!(s.delete("u1").is_err());
        assert!(crate::auth::session::load(&*s, "u1").is_none());
    }
}
