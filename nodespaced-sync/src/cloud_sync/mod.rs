//! `CloudSyncService` gRPC adapter + Supabase orchestrator launch.
//!
//! Decomposed by concern:
//! - [`grpc`] — the tonic `CloudSyncServiceGrpc` trait impl and proto mapping.
//! - [`orchestrator`] — the reconnect loop, in-session token refresh, and the
//!   post-import push-unsynced sweep.
//! - [`reconnect`] — node/relationship replay and membership reconciliation
//!   (the architecture doc's reconnect-flow phases 2-4).
//! - [`identity`] — PersonNode ↔ Supabase-identity bind and JWT claim decode.
//! - [`apply`] — the pull-apply engine: has_child ordering, orphan-edge buffer,
//!   and the conflict-journal recording.
//! - [`status`] — the removed and suspended workspace states: the status check, the
//!   removal wipe, the five-minute poll and the in-session watcher.
//! - [`subtree_gate`] — the Sync answer to core's pre-delete subtree access gate,
//!   backed by the tenant's inaccessible-descendant count RPC.
//!
//! This module owns the shared state every submodule threads through: the
//! `SyncConfig`, the `CloudSyncSvc` gRPC-service struct, and `OrchestratorHandles`
//! (the auth/sync-state plumbing carried across orchestrator iterations).
//!
//! Reconnect/replay/reconciliation-sweep (the SurrealDB 5-phase flow) were
//! removed with the SurrealDB transport in T6; the Realtime client keeps
//! socket-level reconnect, and the full Supabase reconnect/cursor work is T9/T10.

mod apply;
mod bind;
mod bind_choice;
mod bulk_catch_up;
mod catch_up_backoff;
mod chat_sync;
mod conflicts;
#[cfg(test)]
mod fake_postgrest;
mod first_sync;
mod grpc;
mod identity;
mod membership_queue;
mod membership_rpc;
mod orchestrator;
mod reattach;
mod reconnect;
mod retained_text;
mod seed_adoption;
mod signin_cancel;
mod status;
mod subtree_gate;
mod update_gate;

pub use chat_sync::{ChatPolicyHub, ChatSyncError, ChatSyncSnapshot};
pub use first_sync::{FirstSyncGate, Launch};
#[cfg(debug_assertions)]
pub use orchestrator::AutoSignin;
pub use orchestrator::{seed_resumed_session, spawn_orchestrator};
pub use reattach::ServiceSource;
pub use subtree_gate::SyncSubtreeAccessGate;
pub use update_gate::UpdateGate;

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{anyhow, Context};
use nodespace_core::services::node_service::access_gate::{AlwaysAllowGate, SubtreeAccessGate};
use nodespace_core::NodeService;
use nodespace_daemon::{DatabaseManager, SubtreeGateFactory};
use nodespace_sync::conflict_journal::{notice_channel, ConflictNotice};
use nodespace_sync::state::{PersistedTenantLedger, SyncStateManager, WorkspaceTerminal};
use tokio::sync::{broadcast, watch, Mutex};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

#[cfg(debug_assertions)]
use crate::auth::keychain::{FileStoreFactory, RefusedFileStoreFactory};
use crate::auth::keychain::{KeychainStoreFactory, SecretStoreFactory};
use crate::auth::{
    refresh_if_due, AuthState, RefreshConfig, RefreshGate, RefreshOutcome, TokenEntry, TokenStore,
};
use crate::pb::sync_status_event::State as PbState;
use crate::pb::SyncStatusEvent;

/// The HTTP client every bounded cloud call uses: a 30 s timeout. A build failure is
/// returned to the caller, never papered over with a client that has no timeout.
pub(crate) fn bounded_http_client() -> reqwest::Result<reqwest::Client> {
    nodespace_sync::device_registry::workspace_client_builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
}

/// Tables both sync directions replicate.
const SYNC_TABLES: &[&str] = &["nodes", "relationships"];

/// Per-daemon Sync config. Captured at startup from the launchd plist environment
/// (`NODESPACED_SYNC_SUPABASE_URL`, `NODESPACED_SYNC_ANON_KEY`,
/// `NODESPACED_SYNC_HOST`); the daemon parses no configuration flags.
#[derive(Clone)]
pub struct SyncConfig {
    /// Supabase project URL, e.g. `https://abc.supabase.co`.
    pub base_url: String,
    /// Project anon/publishable key.
    pub anon_key: String,
    /// Tenant schema, e.g. `tenant_demo`.
    pub schema: String,
    /// The collection the daemon's new nodes join (the atomic node+`member_of`
    /// target). Empty for a workspace bound by sign-in, which stores no collection:
    /// new root nodes then go in unfiled (no collection, no `member_of` edge, open
    /// to every active member); a database still bound to a collection of its own keeps
    /// using it. The retired default id ([`nodespace_sync::push::LEGACY_DEFAULT_COLLECTION_ID`])
    /// counts as none.
    pub collection: String,
    /// User identity tag (per-user paths and the keychain account).
    pub user_id: String,
    /// The Worker host from `NODESPACED_SYNC_HOST` (e.g. `sync.nodespace.ai`), as
    /// given. Never taken from a request. Empty when the variable is unset. Use
    /// [`Self::worker_url`] for the validated base URL.
    pub worker_host: String,
    /// Pre-acquired access-token JWT (dev/test), e.g. minted by the admin
    /// magic-link script against the NON-production Supabase project. When
    /// non-empty, `--auto-signin` uses it directly. There is no password path.
    /// Debug builds only: the field does not exist in release.
    #[cfg(debug_assertions)]
    pub access_token: String,
}

// Hand-written so the injected access token can never reach a log line through `{:?}`.
impl std::fmt::Debug for SyncConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut d = f.debug_struct("SyncConfig");
        d.field("base_url", &self.base_url)
            .field("anon_key", &self.anon_key)
            .field("schema", &self.schema)
            .field("collection", &self.collection)
            .field("user_id", &self.user_id)
            .field("worker_host", &self.worker_host);
        #[cfg(debug_assertions)]
        d.field("access_token", &"<redacted>");
        d.finish()
    }
}

impl SyncConfig {
    /// DEV/TEST ONLY. Why the injected access token (`NODESPACED_SYNC_ACCESS_TOKEN`) must
    /// not be used with this configuration, or `None` when it may be. `None` as well when
    /// no token is set: the check guards the token, not the configuration.
    #[cfg(debug_assertions)]
    pub fn dev_token_refusal(&self) -> Option<String> {
        if self.access_token.is_empty() {
            return None;
        }
        refuse_production_target(&self.base_url, &self.worker_host)
            .err()
            .map(|e| e.to_string())
    }

    /// The Worker's base URL derived from [`Self::worker_host`]: `https://<host>`.
    /// The host must be a bare `host` or `host:port` (no scheme, userinfo, path,
    /// query or fragment) so a malformed plist value cannot redirect the sign-in
    /// or the refresh grant somewhere unintended. Debug builds also accept an
    /// explicit `http://127.0.0.1:<port>` / `http://localhost:<port>` for a local
    /// fake Worker; release builds speak https only.
    pub fn worker_url(&self) -> anyhow::Result<String> {
        worker_url_from_host(&self.worker_host, cfg!(debug_assertions))
    }

    /// Why cloud sync cannot run with this configuration, or `None` when all three
    /// plist variables are present and well formed. The daemon does not exit on a
    /// bad configuration: databases open and work as local, sign-in is refused
    /// with this message, and the status stream shows it.
    pub fn unavailable_reason(&self) -> Option<String> {
        if self.base_url.is_empty() {
            return Some("NODESPACED_SYNC_SUPABASE_URL is not set".into());
        }
        if let Err(e) = check_supabase_url_scheme(&self.base_url, cfg!(debug_assertions)) {
            return Some(format!("NODESPACED_SYNC_SUPABASE_URL is invalid: {e}"));
        }
        if self.anon_key.is_empty() {
            return Some("NODESPACED_SYNC_ANON_KEY is not set".into());
        }
        if self.worker_host.is_empty() {
            return Some("NODESPACED_SYNC_HOST is not set".into());
        }
        if let Err(e) = self.worker_url() {
            return Some(format!("NODESPACED_SYNC_HOST is invalid: {e}"));
        }
        None
    }
}

/// The status text for an unavailable configuration.
pub(crate) fn unavailable_status_detail(reason: &str) -> String {
    format!(
        "Sync is unavailable: {reason}. Your databases keep working as local. {}",
        crate::startup_advice::STATUS_HINT
    )
}

/// `https://<host>` for a bare host (see [`SyncConfig::worker_url`]).
fn worker_url_from_host(host: &str, allow_loopback_http: bool) -> anyhow::Result<String> {
    let host = host.trim();
    if host.is_empty() {
        return Err(anyhow!("no host configured"));
    }
    if allow_loopback_http {
        if let Some(rest) = host.strip_prefix("http://") {
            let parsed = url::Url::parse(host).context("parse http host")?;
            let loopback = matches!(parsed.host_str(), Some("127.0.0.1") | Some("localhost"));
            if loopback && parsed.path() == "/" && parsed.query().is_none() && rest.len() > 1 {
                return Ok(host.trim_end_matches('/').to_string());
            }
            return Err(anyhow!("http is allowed only for a loopback host"));
        }
    }
    if host.contains("://")
        || host.contains('/')
        || host.contains('@')
        || host.contains('?')
        || host.contains('#')
        || host.contains(char::is_whitespace)
    {
        return Err(anyhow!(
            "expected a bare host such as sync.nodespace.ai, got {host:?}"
        ));
    }
    let parsed = url::Url::parse(&format!("https://{host}")).context("parse host")?;
    if parsed.host_str().is_none() || parsed.path() != "/" {
        return Err(anyhow!("not a valid host: {host:?}"));
    }
    Ok(format!("https://{host}"))
}

/// Pure scheme check split out so the release invariant ("http is rejected") is
/// asserted under the default `cargo test` (a debug build), not only under
/// `cargo test --release`. `https` is always accepted; `http` only when
/// `allow_http`; everything else is rejected fail-closed.
pub fn check_supabase_url_scheme(url: &str, allow_http: bool) -> anyhow::Result<()> {
    if url.starts_with("https://") || (allow_http && url.starts_with("http://")) {
        return Ok(());
    }
    anyhow::bail!("supabase_url must use https:// (got {url:?})")
}

/// The production Supabase project ref. The dev/test access token must never reach it.
#[cfg(debug_assertions)]
const PRODUCTION_SUPABASE_REF: &str = "vorydxpabgkmikbhwdse";
/// The production Worker host. The dev/test access token must never be used with it.
#[cfg(debug_assertions)]
const PRODUCTION_WORKER_HOST: &str = "sync.nodespace.ai";

/// DEV/TEST ONLY. Refuses a Supabase URL that names the production project ref, or a
/// Worker host that is the production host (or a subdomain of it), for the injected
/// access token. Matching is deliberately broad and case-insensitive: the ref anywhere
/// in the URL (any subdomain, userinfo, path or port form), the host after stripping a
/// scheme, userinfo, port, path and a trailing dot. A custom domain in front of the
/// production project cannot be recognised from the URL alone; the rig scripts require
/// an explicit non-production ref for that reason.
#[cfg(debug_assertions)]
pub fn refuse_production_target(supabase_url: &str, worker_host: &str) -> anyhow::Result<()> {
    let url_refused = || {
        anyhow::anyhow!(
            "NODESPACED_SYNC_ACCESS_TOKEN is refused: NODESPACED_SYNC_SUPABASE_URL names the production project"
        )
    };
    let host_refused = || {
        anyhow::anyhow!(
            "NODESPACED_SYNC_ACCESS_TOKEN is refused: NODESPACED_SYNC_HOST is the production host"
        )
    };
    // The raw text first, then the host as the HTTP client will resolve it (the `url`
    // crate percent-decodes and IDNA-maps it, so `%76orydx...` or fullwidth letters fold
    // to the ASCII ref). Text that does not parse as a URL is refused: fail closed.
    let supabase_url = supabase_url.trim();
    if !supabase_url.is_empty() {
        if supabase_url
            .to_ascii_lowercase()
            .contains(PRODUCTION_SUPABASE_REF)
        {
            return Err(url_refused());
        }
        let parsed = url::Url::parse(supabase_url).map_err(|_| {
            anyhow::anyhow!(
                "NODESPACED_SYNC_ACCESS_TOKEN is refused: NODESPACED_SYNC_SUPABASE_URL does not parse"
            )
        })?;
        let host = parsed.host_str().unwrap_or("").to_ascii_lowercase();
        if host.contains(PRODUCTION_SUPABASE_REF) {
            return Err(url_refused());
        }
    }
    let worker_host = worker_host.trim();
    if !worker_host.is_empty() {
        let as_url = if worker_host.contains("://") {
            worker_host.to_string()
        } else {
            format!("https://{worker_host}")
        };
        let parsed = url::Url::parse(&as_url).map_err(|_| {
            anyhow::anyhow!(
                "NODESPACED_SYNC_ACCESS_TOKEN is refused: NODESPACED_SYNC_HOST does not parse"
            )
        })?;
        let host = parsed
            .host_str()
            .unwrap_or("")
            .to_ascii_lowercase()
            .trim_end_matches('.')
            .to_string();
        if host == PRODUCTION_WORKER_HOST || host.ends_with(&format!(".{PRODUCTION_WORKER_HOST}")) {
            return Err(host_refused());
        }
    }
    Ok(())
}

/// gRPC service state.
#[derive(Clone)]
pub struct CloudSyncSvc {
    pub config: SyncConfig,
    /// Local NodeService — drives both push (subscribe to domain events) and the
    /// pull apply closure.
    pub node_service: Arc<NodeService>,
    /// Cancellation hands shutdown down to spawned orchestrator loops.
    pub cancel: CancellationToken,
    token_store: TokenStore,
    auth_state_tx: watch::Sender<AuthState>,
    /// Held for the service's lifetime only to keep the auth-state channel open: a
    /// `watch` sender with no receiver discards what it is sent, so without it every
    /// transition would be lost and `auth_state_tx.borrow()` would stay at the
    /// initial value.
    _auth_state_rx: watch::Receiver<AuthState>,
    refresh_lock: Arc<Mutex<RefreshGate>>,
    sync_state: Arc<Mutex<SyncStateManager>>,
    status_tx: watch::Sender<SyncStatusEvent>,
    status_rx: watch::Receiver<SyncStatusEvent>,
    /// Bumped by `SignOut` to tear down the live connection: the orchestrator
    /// loop selects on a subscriber of this and returns to its no-token path
    /// (S6). A generation counter (not a `Notify`) so a sign-out that
    /// lands between iterations can't leave a stray permit that would drop a
    /// later fresh session.
    signout_tx: watch::Sender<u64>,
    /// Bumped when a migration completes, to kick the
    /// push sweep now that the connection is already live. Without it, enabling
    /// sync after sign-in (the consent-after-auth flow) flips the flag but leaves
    /// the pre-existing local graph unpushed until the next local create or
    /// reconnect. Same generation-counter shape as `signout_tx` so a bump that
    /// lands between loop iterations isn't lost.
    enable_sync_tx: watch::Sender<u64>,
    /// The doorway to the live session's AI-chat policy task: the getter and setter of
    /// the "Sync AI chats" setting go through it.
    chat_policy: ChatPolicyHub,
    /// Current signed-in user's email (decoded from the JWT), stamped onto every
    /// `WatchSyncStatus` event so the UI can show "signed in as <email>" (S6).
    /// Empty when signed out.
    user_email_tx: watch::Sender<String>,
    /// The workspace (tenant schema) of the signed-in session, stamped onto every
    /// `WatchSyncStatus` event beside the email. Empty when signed out.
    workspace_tx: watch::Sender<String>,
    /// The receiver every status stream reads the email through, held for the
    /// service's lifetime so the channel always keeps the latest write. A `watch`
    /// sender with no receiver discards what it is sent, and the email is written
    /// whether or not a status stream is open: a session resumed at login before the
    /// app starts publishes it with nobody subscribed, and a sign-out or an expiry
    /// can clear it after the app has closed.
    user_email_rx: watch::Receiver<String>,
    /// The receiver the status streams read the workspace through (kept for the same reason as `user_email_rx`).
    workspace_rx: watch::Receiver<String>,
    /// Conflict notifications. ONE channel for the daemon's lifetime, so a
    /// `WatchConflicts` stream survives a database switch (each orchestrator
    /// session writes its own journal but reports on this channel).
    conflict_tx: broadcast::Sender<ConflictNotice>,
    /// Cancelled when the daemon stops serving. Both streaming RPCs (`WatchSyncStatus`,
    /// `WatchConflicts`) end on it: their senders live in this service, which tonic
    /// holds until the drain finishes, so without it an open window would hold the
    /// drain open. Never cancelled unless [`CloudSyncSvc::with_serving_ended`] sets it.
    pub(crate) serving_ended: CancellationToken,
    /// The queue of membership intents (device-local, per user and database) and its wake
    /// signal; the replay worker started by [`CloudSyncSvc::start_membership_worker`] reads
    /// it.
    membership_queue: Arc<nodespace_sync::membership_worker::QueueHandle>,
    /// Multi-database manager (ADR-053). A database switch re-targets the
    /// cloud-sync session through it: [`CloudSyncSvc::activate`] opens the target
    /// database and reads its bound tenant via `resolve_database_id` +
    /// `get_or_open`.
    manager: Arc<DatabaseManager>,
    /// Registry id of the default database — the initial sync target and the
    /// fallback for an interactive sign-in that predates any switch.
    default_db_id: String,
    /// One live sync state per database; every path that touches a database's state goes
    /// through it.
    states: Arc<SyncStates>,
    /// The live cloud-sync session (ADR-053 single-active sync): which database
    /// is currently syncing, its tenant schema, and the child cancel token that
    /// stops just that session. Replaces the old "spawn-once, never-reset" latch:
    /// a switch cancels this session's child token and records a fresh one, so at
    /// most one orchestrator loop runs and it always tracks the active database.
    /// `None` when no session is live (signed out, or a local-only database).
    active: Arc<Mutex<Option<ActiveSession>>>,
    /// Every tenant schema this daemon has started a cloud-sync session for — in
    /// this process *and* in every earlier one, since the ledger is file-backed.
    ///
    /// A session persists its rotating refresh token under its own tenant's
    /// keychain, so sign-out must clear all of them; a tenant that was switched away
    /// from is no longer named by [`Self::active`], and one whose database has been
    /// unbound or dropped from the registry is not named by the registry mirror
    /// either. Written by [`SessionRegistrar::begin`], the single choke point every
    /// spawn path goes through, and pruned by sign-out once a tenant's credential has
    /// provably been destroyed.
    tenant_ledger: Arc<Mutex<PersistedTenantLedger>>,
    /// Mints the tenant-scoped secret store for every session read, write and
    /// delete. Injected so tests substitute in-memory stores for the whole session
    /// lifecycle — including `activate`'s resume read, which is what lets a test
    /// prove a switch after sign-out finds nothing to resume from rather than only
    /// that an item was deleted.
    secrets: Arc<dyn SecretStoreFactory>,
    /// Base directory the sync service's own local state files (per-database
    /// sync-state, the conflict journal) live under: `~/.nodespace` in
    /// production, an isolated `TempDir` in tests. Injected here — rather than
    /// resolved from `$HOME` at the point of use — so the `activate` switch path
    /// and the orchestrator's conflict journal never reach outside a directory the
    /// caller controls. The boot database's own sync-state file is loaded by the
    /// caller (`main.rs`) BEFORE this struct exists and handed in as `sync_state`,
    /// so it needs the same root passed to it separately; the two must always
    /// agree, which is why both come from one `state_root` computed once by the
    /// caller.
    state_root: PathBuf,
    /// Serialises `SignOut` against `activate`/`deactivate` (S6): the whole body
    /// of each runs under this lock, so a database switch can never read a
    /// not-yet-wiped credential sign-out is mid-deleting, and sign-out can never
    /// finish believing every named tenant is wiped while a switch it raced has
    /// already re-armed one. Deliberately the one exception to this file's "every
    /// guard is a statement temporary, never held across an `.await`" discipline
    /// (see `SessionRegistrar::begin`) — the whole point is to hold it across
    /// every `.await` in `do_sign_out` and `activate`/`deactivate`. To keep lock
    /// ordering acyclic it must stay strictly outermost: acquired before
    /// `tenant_ledger`, `active` and `sync_state`, and never acquired while any
    /// of those is already held.
    ///
    /// Every place that acquires it, each for its whole body:
    /// - `activate` (here), around `activate_locked`;
    /// - `do_sign_out` (`grpc.rs`), around `do_sign_out_locked`;
    /// - `confirm_first_sync` (`grpc.rs`), which starts the parked first sync;
    /// - `bind_workspace_rpc` (`grpc.rs`, the `BindTenant` RPC), which binds, or
    ///   unbinds through `unbind_locked`, calling only `*_locked` bodies;
    /// - `SigninTask::complete` (`grpc.rs`), which finishes a browser sign-in;
    /// - `end_rejected_session` (`orchestrator.rs`, through
    ///   [`OrchestratorHandles::transition_lock`]), which ends a session whose
    ///   refresh token was rejected, holding nothing else.
    ///
    /// `deactivate` has no public wrapper of its own — a real caller only ever
    /// reaches `deactivate_locked` through `activate(String::new())` or from within
    /// `activate_locked` itself, both already holding this lock, so it never needs
    /// to acquire it. Nothing re-enters it: a holder calls only `*_locked` bodies,
    /// never `activate` or `do_sign_out` (the test helper `bind_tenant` holds
    /// nothing and calls the public `activate`). Nothing that holds this lock waits
    /// for an orchestrator loop.
    transition_lock: Arc<Mutex<()>>,
    /// The parked launch of a first sync the person has not confirmed yet.
    first_sync: FirstSyncGate,
    /// The browser sign-in in progress, which `CancelSignIn` stops.
    signin: signin_cancel::SigninSlot,
    /// A sign-in that finished its browser step and waits for the person to choose
    /// which local database the bind uses (`ConfirmBind`).
    bind_choice: bind_choice::BindChoiceGate,
    /// Tracks every cloud-sync session task, and once `PrepareForUpdate` holds it, cancels
    /// each session as it begins (see [`UpdateGate`]).
    update_gate: UpdateGate,
}

/// The database whose cloud-sync session is live (ADR-053 single-active sync).
pub(crate) struct ActiveSession {
    /// Registry id of the syncing database.
    pub db_id: String,
    /// Tenant schema it syncs to; empty when the database is local-only.
    pub schema: String,
    /// Child of the daemon-shutdown token that stops only this session. `None`
    /// for a local-only (unbound) database — recorded active but with no
    /// orchestrator loop to cancel.
    pub cancel: Option<CancellationToken>,
}

/// Records a fresh cloud-sync session and cancels the one it replaces, so the
/// spawn paths that acquire a token asynchronously (boot resume, `InitiateOAuth`,
/// `--auto-signin`) all register through one place. Minting the child from
/// `cancel` (the daemon-shutdown token) is what makes a switch tear down only the
/// outgoing session while a daemon shutdown still cancels every child at once.
#[derive(Clone)]
pub struct SessionRegistrar {
    cancel: CancellationToken,
    active: Arc<Mutex<Option<ActiveSession>>>,
    tenant_ledger: Arc<Mutex<PersistedTenantLedger>>,
    update_gate: UpdateGate,
}

impl SessionRegistrar {
    /// Cancel whatever session is currently recorded and return the lock guard
    /// still held, so the caller writes its replacement while still holding the
    /// same critical section the cancel happened in. That atomicity is the whole
    /// point: a session another task registers between this call's cancel and the
    /// caller's write is impossible, because the lock is never released in
    /// between. Shared by [`Self::begin`] and [`Self::begin_local_only`] so both
    /// spawn paths — the ones that start an orchestrator and the one that
    /// doesn't — go through one cancel-then-set implementation instead of two
    /// that could drift.
    async fn cancel_current(&self) -> tokio::sync::MutexGuard<'_, Option<ActiveSession>> {
        let mut slot = self.active.lock().await;
        if let Some(prev) = slot.take() {
            if let Some(c) = prev.cancel {
                c.cancel();
            }
        }
        slot
    }

    /// Cancel any live session, then record a new one for `(db_id, schema)` and
    /// return the child token to hand to [`spawn_orchestrator`].
    pub async fn begin(&self, db_id: String, schema: String) -> CancellationToken {
        // Remember the tenant before anything else: a session persists its rotating
        // refresh token under this schema's keychain, and sign-out clears exactly the
        // tenants recorded here (plus the registry's), so a session that started
        // without being recorded would leave a credential nothing can name.
        //
        // Fail-open: a session must start whether or not the ledger file could be
        // written. `record` keeps the tenant in memory regardless, so a write failure
        // costs only the durability half — this run can still name it, exactly as an
        // in-process-only record would — and it is logged rather than propagated.
        // `record` also owns the "an empty schema is a local-only database, ignore it"
        // rule, so there is no second copy of it here.
        //
        // The guard is a statement temporary, so it is released before `active` is
        // locked below — the two are never held at once, and neither is held across an
        // `.await`. Keep it that way: binding this guard to a local would nest the
        // locks.
        let recorded = self.tenant_ledger.lock().await.record(&schema);
        if let Err(e) = recorded {
            warn!(
                error = %e,
                tenant = %schema,
                "could not record this tenant durably; a sign-out in a LATER run may not \
                 be able to name it once its database is unbound or unregistered"
            );
        }
        let mut slot = self.cancel_current().await;
        let child = self.cancel.child_token();
        // The daemon is being stopped for an update: the session ends as it begins, so
        // nothing is pushed again in this process.
        if self.update_gate.is_held() {
            child.cancel();
        }
        *slot = Some(ActiveSession {
            db_id,
            schema,
            cancel: Some(child.clone()),
        });
        child
    }

    /// Cancel any live session, then record `db_id` as active with NO cloud
    /// session (a local-only / unbound database) — the unbound counterpart of
    /// [`Self::begin`], for the exact same chokepoint.
    ///
    /// Going through `cancel_current` (rather than writing `self.active` directly)
    /// is the fix for a real orphan: `activate`'s deactivate-then-match sequence
    /// awaits real I/O (opening the outgoing database, writing its `auth_status`)
    /// between clearing the slot and reaching this branch. A second `activate`
    /// call — for a different, BOUND database — can register a live session in
    /// that window via `begin`. A raw write here would silently clobber that
    /// session's slot entry without cancelling its orchestrator's token, leaving it
    /// running forever with nothing able to stop it (double-sync, ADR-053's
    /// single-active invariant broken until restart). Routing through
    /// `cancel_current` means whichever call's write actually lands last is the one
    /// that tears down whatever it replaces — the race can still pick either
    /// caller as the "winner", but the loser's session is always cancelled, never
    /// orphaned.
    pub async fn begin_local_only(&self, db_id: String) {
        let mut slot = self.cancel_current().await;
        *slot = Some(ActiveSession {
            db_id,
            schema: String::new(),
            cancel: None,
        });
    }

    /// Construct a registrar over a bare shutdown token and a throwaway ledger
    /// path, for tests that exercise the single-active cancel semantics without a
    /// full `CloudSyncSvc`.
    #[cfg(test)]
    pub fn for_test(cancel: CancellationToken, ledger_path: PathBuf) -> Self {
        Self {
            cancel,
            active: Arc::new(Mutex::new(None)),
            tenant_ledger: Arc::new(Mutex::new(PersistedTenantLedger::load(ledger_path))),
            update_gate: UpdateGate::default(),
        }
    }
}

/// Resolves the tenant schema a tenant-scoped call must target: the live session's
/// schema, or the boot config's when no session is active. Tenant-scoped calls
/// follow the switched database (ADR-053), so a membership operation — or a
/// pre-delete access check — after a switch hits the active tenant, not the boot one.
///
/// A handle rather than a method so a collaborator built outside `CloudSyncSvc`
/// (the subtree access gate, which core owns the lifetime of) resolves the tenant
/// through the same session slot instead of re-deriving it.
#[derive(Clone)]
pub struct ActiveSchema {
    active: Arc<Mutex<Option<ActiveSession>>>,
    fallback: String,
}

impl ActiveSchema {
    /// The tenant schema to target right now.
    pub async fn resolve(&self) -> String {
        self.active
            .lock()
            .await
            .as_ref()
            .map(|s| s.schema.clone())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| self.fallback.clone())
    }

    /// The tenant schema to target for a call scoped to *one specific database's*
    /// data, or `None` when this resolver cannot name that database's tenant.
    ///
    /// [`resolve`](Self::resolve) answers "which tenant should the daemon talk to
    /// right now", which is correct for calls the service issues on its own behalf
    /// (membership, enable-sync). A check about *node ids belonging to a particular
    /// database* needs a stronger guarantee: under ADR-053 single-active sync, a
    /// live session on a different database names a tenant that has never seen
    /// those ids, so asking it would produce a confident wrong answer rather than
    /// an error. `None` means "cannot answer" — callers should skip the check.
    pub async fn resolve_for_db(&self, db_id: &str) -> Option<String> {
        match self.active.lock().await.as_ref() {
            // A live session on another database: its schema does not describe db_id.
            Some(session) if session.db_id != db_id => None,
            // This database is syncing to a tenant.
            Some(session) if !session.schema.is_empty() => Some(session.schema.clone()),
            // Active but local-only (unbound): no tenant, so nothing to check.
            Some(_) => None,
            // No session at all: the configured schema is the boot database's tenant, matching
            // what every other tenant-scoped call assumes. Empty means the boot database is
            // local-only — no tenant to ask, same as the unbound case above.
            None => Some(self.fallback.clone()).filter(|s| !s.is_empty()),
        }
    }

    /// A resolver with a live session on `db_id` syncing to `schema`, for tests
    /// that need to distinguish "this database is active" from "another one is".
    #[cfg(test)]
    pub fn for_test_with_session(db_id: &str, schema: &str, fallback: String) -> Self {
        Self {
            active: Arc::new(Mutex::new(Some(ActiveSession {
                db_id: db_id.to_string(),
                schema: schema.to_string(),
                cancel: None,
            }))),
            fallback,
        }
    }

    /// A resolver with no live session, for tests that exercise a tenant-scoped
    /// call without standing up a full `CloudSyncSvc`.
    #[cfg(test)]
    pub fn for_test(fallback: String) -> Self {
        Self {
            active: Arc::new(Mutex::new(None)),
            fallback,
        }
    }
}

/// Durable local state the caller loads before constructing [`CloudSyncSvc`]:
/// the boot database's sync-state (reconnect cursor), the daemon-wide tenant
/// ledger, and the base directory both — and every later switch's sync-state and
/// the orchestrator's conflict journal — live under. Bundled into one struct
/// rather than three trailing constructor parameters so `new` doesn't grow an
/// unbounded positional-argument list as more injected local state is added.
pub struct LocalState {
    pub sync_state: Arc<Mutex<SyncStateManager>>,
    pub tenant_ledger: Arc<Mutex<PersistedTenantLedger>>,
    /// See [`CloudSyncSvc`]'s `state_root` field doc for why this is injected
    /// rather than resolved from `$HOME` internally.
    pub state_root: PathBuf,
}

/// The secret stores a real daemon uses: the OS keychain.
///
/// Debug builds only: when `NODESPACED_SYNC_SESSION_DIR` is set, sessions live in
/// `0600` files under that directory instead (see `FileStoreFactory`), so a dev
/// daemon keeps its session across restarts without touching the keychain. A
/// directory the file store refuses yields a store that fails every operation
/// (logged), never a silent fall back to the keychain. Release builds do not read
/// the variable at all.
fn secret_stores_for_build() -> Arc<dyn SecretStoreFactory> {
    #[cfg(debug_assertions)]
    {
        if let Some(stores) = session_dir_stores(|name| std::env::var_os(name)) {
            return stores;
        }
    }
    Arc::new(KeychainStoreFactory)
}

/// The file-backed stores chosen by the session-directory variable, read through
/// `lookup` (the real call site passes `std::env::var_os`), or `None` when the
/// variable is not set and the keychain applies.
#[cfg(debug_assertions)]
fn session_dir_stores(
    lookup: impl Fn(&str) -> Option<std::ffi::OsString>,
) -> Option<Arc<dyn SecretStoreFactory>> {
    lookup("NODESPACED_SYNC_SESSION_DIR").map(|dir| file_secret_stores(dir.into()))
}

#[cfg(debug_assertions)]
fn file_secret_stores(dir: PathBuf) -> Arc<dyn SecretStoreFactory> {
    match FileStoreFactory::new(&dir) {
        Ok(factory) => {
            info!(dir = %dir.display(), "Sync session stored in files (debug build), not the keychain");
            Arc::new(factory)
        }
        Err(e) => {
            warn!(error = %format!("{e:#}"), "NODESPACED_SYNC_SESSION_DIR refused; no Sync session will be saved or resumed");
            Arc::new(RefusedFileStoreFactory::new(format!("{e:#}")))
        }
    }
}

impl CloudSyncSvc {
    pub fn new(
        config: SyncConfig,
        node_service: Arc<NodeService>,
        manager: Arc<DatabaseManager>,
        default_db_id: String,
        local_state: LocalState,
        cancel: CancellationToken,
    ) -> Self {
        let LocalState {
            sync_state,
            tenant_ledger,
            state_root,
        } = local_state;
        // No detail: the app reads a DISCONNECTED status that carries one as "the daemon is not
        // answering"; a daemon that was simply never signed in must read as signed out.
        let init = SyncStatusEvent {
            state: PbState::Disconnected as i32,
            ..Default::default()
        };
        let states = Arc::new(SyncStates::new(
            state_root.clone(),
            config.user_id.clone(),
            default_db_id.clone(),
            sync_state.clone(),
        ));
        let (status_tx, status_rx) = watch::channel(init);
        let first_sync = FirstSyncGate::new(status_tx.clone());
        // The auth-state and email receivers are kept on the service (see the fields):
        // dropping them here would make every later `send` on these channels a no-op.
        let (auth_state_tx, auth_state_rx) = watch::channel(AuthState::ReauthRequired {
            reason: crate::auth::ReauthReason::NeverAuthenticated,
        });
        // Every write to these two goes through `send_modify`, which stores the value
        // with or without a receiver.
        let (signout_tx, _) = watch::channel(0u64);
        let (enable_sync_tx, _) = watch::channel(0u64);
        let (user_email_tx, user_email_rx) = watch::channel(String::new());
        let (workspace_tx, workspace_rx) = watch::channel(String::new());
        let conflict_tx = notice_channel();
        let membership_queue = Arc::new(nodespace_sync::membership_worker::QueueHandle::new(
            state_root.clone(),
            config.user_id.clone(),
        ));
        Self {
            config,
            node_service,
            cancel,
            token_store: TokenStore::new(),
            auth_state_tx,
            _auth_state_rx: auth_state_rx,
            refresh_lock: Arc::new(Mutex::new(RefreshGate::default())),
            sync_state,
            status_tx,
            status_rx,
            signout_tx,
            enable_sync_tx,
            chat_policy: ChatPolicyHub::default(),
            user_email_tx,
            user_email_rx,
            workspace_tx,
            workspace_rx,
            conflict_tx,
            serving_ended: CancellationToken::new(),
            membership_queue,
            manager,
            default_db_id,
            states,
            active: Arc::new(Mutex::new(None)),
            tenant_ledger,
            secrets: secret_stores_for_build(),
            state_root,
            transition_lock: Arc::new(Mutex::new(())),
            first_sync,
            signin: signin_cancel::SigninSlot::default(),
            bind_choice: bind_choice::BindChoiceGate::default(),
            update_gate: UpdateGate::default(),
        }
    }

    /// Hand the service the token the daemon cancels when it stops serving, so the
    /// status and conflict streams end with it.
    pub fn with_serving_ended(mut self, serving_ended: CancellationToken) -> Self {
        self.serving_ended = serving_ended;
        self
    }

    /// The gate every session start goes through: a database whose first sync the
    /// person has not confirmed is parked there instead of syncing.
    pub fn first_sync_gate(&self) -> FirstSyncGate {
        self.first_sync.clone()
    }

    /// Substitute the secret-store factory, so a test drives the whole session
    /// lifecycle — persist, resume, sign-out delete — against in-memory stores
    /// instead of the real OS keychain.
    #[cfg(test)]
    pub(crate) fn with_secret_stores(mut self, secrets: Arc<dyn SecretStoreFactory>) -> Self {
        self.secrets = secrets;
        self
    }

    /// The factory every tenant-scoped session secret is read from, written to and
    /// deleted through. Exposed so the boot-resume path reads the same way the
    /// running service does, rather than constructing a keychain store of its own.
    pub fn secret_stores(&self) -> Arc<dyn SecretStoreFactory> {
        self.secrets.clone()
    }

    /// A [`SessionRegistrar`] over this service's shutdown token, active-session
    /// slot and tenant records, so the async spawn paths can record their session
    /// before spawning.
    pub fn session_registrar(&self) -> SessionRegistrar {
        SessionRegistrar {
            cancel: self.cancel.clone(),
            active: self.active.clone(),
            tenant_ledger: self.tenant_ledger.clone(),
            update_gate: self.update_gate.clone(),
        }
    }

    /// Publish "sync is unavailable" on the status stream. Used at boot when the
    /// plist environment is missing or malformed: the daemon keeps running, every
    /// database works as local, and this is what `WatchSyncStatus` subscribers see
    /// until the configuration is fixed.
    pub fn announce_unavailable(&self, reason: &str) {
        let _ = self.status_tx.send(SyncStatusEvent {
            state: PbState::Error as i32,
            detail: unavailable_status_detail(reason),
            ..Default::default()
        });
    }

    /// Have the status notice read again now, after the person changed what it counts (a
    /// dismissed refusal): every status watcher is woken with the status unchanged, and the
    /// session's notice watcher re-reads the notice on that wake.
    pub(crate) fn recheck_status_notice(&self) {
        self.status_tx.send_modify(|_| {});
    }

    /// Clone the status sender so `--auto-signin` can drive the same channel
    /// `WatchSyncStatus` subscribers see. Debug builds only, like `--auto-signin`.
    #[cfg(debug_assertions)]
    pub fn status_tx_handle(&self) -> watch::Sender<SyncStatusEvent> {
        self.status_tx.clone()
    }

    /// Group the orchestrator-loop plumbing for [`spawn_orchestrator`], using this
    /// service's boot sync-state + tenant schema (the default database's session).
    pub fn handles(&self) -> OrchestratorHandles {
        self.handles_for(self.sync_state.clone(), self.config.schema.clone())
    }

    /// Same as [`handles`], but for a session on a *switched* database: its own
    /// per-database `sync_state` and tenant `schema` replace the boot ones so the
    /// orchestrator advances the right cursor and persists the session under the
    /// right tenant-scoped keychain (ADR-053 single-active sync).
    pub fn handles_for(
        &self,
        sync_state: Arc<Mutex<SyncStateManager>>,
        schema: String,
    ) -> OrchestratorHandles {
        OrchestratorHandles {
            secrets: self.secrets.clone(),
            token_store: self.token_store.clone(),
            auth_state_tx: self.auth_state_tx.clone(),
            supabase_url: self.config.base_url.clone(),
            anon_key: self.config.anon_key.clone(),
            refresh_lock: self.refresh_lock.clone(),
            sync_state,
            schema,
            signout_rx: self.signout_tx.subscribe(),
            enable_sync_rx: self.enable_sync_tx.subscribe(),
            enable_sync_tx: self.enable_sync_tx.clone(),
            chat_policy: self.chat_policy.clone(),
            user_email_tx: self.user_email_tx.clone(),
            workspace_tx: self.workspace_tx.clone(),
            conflict_tx: self.conflict_tx.clone(),
            state_root: self.state_root.clone(),
            transition_lock: self.transition_lock.clone(),
            service_source: None,
            update_gate: self.update_gate.clone(),
        }
    }
}

/// Auth + state plumbing the orchestrator loop carries across iterations.
#[derive(Clone)]
pub struct OrchestratorHandles {
    /// Mints this session's tenant-scoped secret store. Carried on the handles so
    /// the refresh loop persists (and, on a dead refresh token, drops) the session
    /// through the same injected factory the rest of the service uses.
    pub secrets: Arc<dyn SecretStoreFactory>,
    pub token_store: TokenStore,
    pub auth_state_tx: watch::Sender<AuthState>,
    /// The Supabase project URL and anon key the refresh grant is redeemed with
    /// (`NODESPACED_SYNC_SUPABASE_URL`, `NODESPACED_SYNC_ANON_KEY`). Either empty
    /// means sync is unavailable and there is nothing to refresh against.
    pub supabase_url: String,
    pub anon_key: String,
    pub refresh_lock: Arc<Mutex<RefreshGate>>,
    /// Per-user sync state — the `sync_seq` cursor the reconnect replay (T9/T10)
    /// reads and advances.
    pub sync_state: Arc<Mutex<SyncStateManager>>,
    /// Tenant schema — scopes the keychain session item so two tenants on one
    /// machine don't collide (S2). Lets `persist_session` build the
    /// tenant-scoped `KeychainStore` without threading config through the refresh
    /// loop.
    pub schema: String,
    /// Sign-out signal (S6): the loop selects on `changed` to tear down
    /// the current connection when the user signs out. A fresh subscriber per
    /// `handles()` call.
    pub signout_rx: watch::Receiver<u64>,
    /// Enable-sync signal: the push sweep selects on `changed()` to run an
    /// immediate heal pass when the user opts into sync on an already-live
    /// connection (consent-after-sign-in). A fresh subscriber per `handles()` call.
    pub enable_sync_rx: watch::Receiver<u64>,
    /// The sender behind `enable_sync_rx`: the AI-chat policy task bumps it to run the
    /// push sweep when chats become uploadable.
    pub enable_sync_tx: watch::Sender<u64>,
    /// The doorway to the AI-chat policy task (see [`ChatPolicyHub`]).
    pub chat_policy: ChatPolicyHub,
    /// Publishes the signed-in user's email so `WatchSyncStatus` can stamp it
    /// onto outgoing events (S6). The loop sets it on each connect.
    pub user_email_tx: watch::Sender<String>,
    /// Publishes the workspace (tenant schema) the session is on, stamped beside the email.
    pub workspace_tx: watch::Sender<String>,
    /// Base directory for this daemon's local sync-service state — the same
    /// injected root `CloudSyncSvc` resolves its own per-database sync-state paths
    /// under. Threaded through so the orchestrator's conflict journal
    /// (`ConflictJournal::for_user`) resolves under it too, instead of `$HOME` on
    /// its own.
    pub state_root: PathBuf,
    /// Where this session's conflict journal reports each superseded edit, for the
    /// daemon's `WatchConflicts` stream.
    pub conflict_tx: broadcast::Sender<ConflictNotice>,
    /// The service's transition lock (`CloudSyncSvc::transition_lock`): the loop holds
    /// it while it ends a session whose refresh token was rejected, so that ending never
    /// interleaves with a sign-in, a sign-out or a switch.
    pub transition_lock: Arc<Mutex<()>>,
    /// Where to ask which `NodeService` serves the session's database, so the session
    /// follows the database when the daemon closes it when idle and reopens it. `None`
    /// runs the session on the service it started with.
    pub service_source: Option<ServiceSource>,
    /// Every task of the session is spawned on it, so `PrepareForUpdate` can wait for them.
    pub update_gate: UpdateGate,
}

/// Record on `sync_state` that the cloud refused a request because the access token
/// expired, when `failure` (a rendered error) says so. The in-session refresh reads
/// the record and refreshes once. The expiry is logged once, when it starts; returns
/// whether `failure` was one, so the caller does not repeat the refusal in the log.
pub(crate) async fn note_if_jwt_expired(
    sync_state: &Mutex<SyncStateManager>,
    failure: &str,
) -> bool {
    if !nodespace_sync::auth::says_jwt_expired(failure) {
        return false;
    }
    if sync_state.lock().await.note_jwt_expired() {
        tracing::warn!(
            "sign-in expired: the cloud refused a request (HTTP 401, JWT expired); nothing is \
             sent or received until the sign-in is refreshed. Not repeated until it recovers"
        );
        nodespace_sync::auth::begin_signed_out_refusals();
    } else {
        nodespace_sync::auth::is_repeat_of_open_expiry(failure);
    }
    true
}

/// Whether `failure` repeats the refusal an open sign-in expiry already logged; the caller
/// then skips its own warning (see `nodespace_sync::auth::is_repeat_of_open_expiry`).
pub(crate) fn repeats_open_expiry(failure: &impl std::fmt::Display) -> bool {
    nodespace_sync::auth::is_repeat_of_open_expiry(&format!("{failure:#}"))
}

/// Why a recorded sign-in expiry ended.
#[derive(Debug, Clone, Copy)]
pub(crate) enum ExpiryEnd {
    Refreshed,
    SignedInAgain,
    SignedOut,
}

/// Ends the recorded expiry and logs, once, how it ended and how long it lasted. Nothing
/// is logged when none was recorded.
pub(crate) async fn note_sign_in_expiry_ended(
    sync_state: &Mutex<SyncStateManager>,
    how: ExpiryEnd,
) {
    if let Some(lasted) = sync_state.lock().await.end_sign_in_expiry() {
        nodespace_sync::auth::end_signed_out_refusals();
        tracing::info!(
            lasted_secs = lasted.as_secs(),
            how = ?how,
            "sign-in expiry ended"
        );
    }
}

/// The sign-in can no longer be refreshed by the device: logs, once, that the person
/// must sign in again.
pub(crate) async fn note_sign_in_needs_person(sync_state: &Mutex<SyncStateManager>) {
    let mut st = sync_state.lock().await;
    st.take_jwt_expired();
    if st.note_sign_in_needs_person() {
        tracing::warn!(
            "sign-in expired: it can no longer be refreshed; the person must sign in again"
        );
    }
}

impl OrchestratorHandles {
    /// Run the session on whichever `NodeService` `db_id` is served by (see
    /// [`ServiceSource`]).
    pub fn following(
        mut self,
        manager: Arc<nodespace_daemon::DatabaseManager>,
        db_id: &str,
    ) -> Self {
        self.service_source = Some(ServiceSource::new(manager, db_id));
        self
    }

    /// The current JWT + refresh-token entry, or `None` if signed out.
    pub async fn current_token(&self) -> Option<TokenEntry> {
        self.token_store.current().await
    }

    /// Proactive refresh through this handle's `token_store` + `refresh_lock` +
    /// `auth_state_tx` — the trio that always travels together at every refresh
    /// call site (boundary refresh, in-session refresh, `TriggerSync`). The grant
    /// is redeemed directly at Supabase Auth; the Worker is not involved. The
    /// rotated refresh token is saved to the workspace's keychain item before the
    /// in-memory store sees it. Returns `None` only when the Supabase URL or anon
    /// key is not configured.
    pub async fn refresh_if_due(
        &self,
        user_id: &str,
    ) -> Option<Result<RefreshOutcome, anyhow::Error>> {
        let config = self.refresh_config(user_id)?;
        Some(
            refresh_if_due(
                &self.token_store,
                &self.refresh_lock,
                &self.auth_state_tx,
                &config,
            )
            .await,
        )
    }

    /// Refresh now, even when the wall clock says the token is not due: the cloud
    /// answered a request with "JWT expired". Same handle trio and lock as
    /// [`Self::refresh_if_due`], so it never races the rotating refresh token.
    pub async fn refresh_now(
        &self,
        user_id: &str,
    ) -> Option<Result<RefreshOutcome, anyhow::Error>> {
        let config = self.refresh_config(user_id)?;
        Some(
            crate::auth::refresh::refresh_now(
                &self.token_store,
                &self.refresh_lock,
                &self.auth_state_tx,
                &config,
            )
            .await,
        )
    }

    /// The refresh settings for `user_id`, or `None` when the Supabase URL or anon key
    /// is not configured.
    fn refresh_config(&self, user_id: &str) -> Option<RefreshConfig> {
        if self.supabase_url.is_empty() || self.anon_key.is_empty() {
            return None;
        }
        let mut config = RefreshConfig::new(self.supabase_url.clone(), self.anon_key.clone());
        if !self.schema.is_empty() {
            let (secrets, schema, user_id) = (
                self.secrets.clone(),
                self.schema.clone(),
                user_id.to_owned(),
            );
            let (forget_secrets, forget_schema, forget_user) =
                (secrets.clone(), schema.clone(), user_id.clone());
            config = config
                .with_persist(Arc::new(move |refresh_token: &str| {
                    let store = secrets.store_for(&schema);
                    if let Err(e) = crate::auth::session::save(&*store, &user_id, refresh_token) {
                        report_session_save_failure(&SESSION_SAVE_WARNED, &e);
                    }
                }))
                .with_forget(Arc::new(move || {
                    let store = forget_secrets.store_for(&forget_schema);
                    if let Err(e) = crate::auth::session::clear(&*store, &forget_user) {
                        warn!(error = %e, "could not remove a refresh token saved after its session ended");
                    }
                }));
        }
        Some(config)
    }

    /// Persist the current session — the rotating refresh token — to this
    /// workspace's keychain item (`nodespace.<tenant schema>`) so the daemon
    /// resumes without a new sign-in after a restart. Best-effort: called after
    /// sign-in and after each successful refresh (the refresh token rotates, so the
    /// latest must be saved). Does nothing without a refresh token or without a
    /// workspace (a local-only session has no item to write).
    pub async fn persist_session(&self, user_id: &str) {
        if self.schema.is_empty() {
            return;
        }
        let refresh = self
            .token_store
            .current()
            .await
            .and_then(|e| e.refresh_token);
        if let Some(rt) = refresh {
            let store = self.secrets.store_for(&self.schema);
            if let Err(e) = crate::auth::session::save(&*store, user_id, &rt) {
                report_session_save_failure(&SESSION_SAVE_WARNED, &e);
            }
        }
    }
}

/// Set once the first failed keychain save of this process has been reported at
/// warning level.
static SESSION_SAVE_WARNED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// What a failed keychain save means for the person, with the cause chain.
fn session_save_failure_message(error: &anyhow::Error) -> String {
    format!(
        "the sign-in could not be saved to the OS keychain ({error:#}); sync keeps working for this run, \
         but you will need to sign in again after the daemon restarts. This is expected when the \
         daemon runs without access to the login keychain (for example in an SSH session)"
    )
}

/// Report a failed keychain save: a warning the first time in this process (`warned`
/// is the process-wide flag), a debug line afterwards, because every token refresh
/// would otherwise repeat it. Returns whether it warned.
fn report_session_save_failure(
    warned: &std::sync::atomic::AtomicBool,
    error: &anyhow::Error,
) -> bool {
    if warned.swap(true, std::sync::atomic::Ordering::SeqCst) {
        tracing::debug!(error = %format!("{error:#}"), "persist session: still not saved to the keychain");
        false
    } else {
        tracing::warn!("persist session: {}", session_save_failure_message(error));
        true
    }
}

/// Refuse `schema` when it is already bound to a registered database other than
/// `id` (ADR-053 §4, see [`write_tenant_binding`]).
pub(crate) async fn ensure_schema_free(
    manager: &DatabaseManager,
    exclude_id: &str,
    schema: &str,
) -> anyhow::Result<()> {
    if let Some(other) = manager.list().await.databases.into_iter().find(|l| {
        l.entry.id.as_str() != exclude_id
            && crate::sync_settings::registry_bound_schema(&l.entry.extensions) == Some(schema)
    }) {
        return Err(anyhow!(
            "bind_tenant: tenant {schema:?} is already bound to database {} ({}); \
             a tenant binds to at most one local database (ADR-053)",
            other.entry.id,
            other.entry.name
        ));
    }
    Ok(())
}

/// Write the binding of database `db_id` to `schema`/`collection` — the
/// authoritative node on the settings node, then the registry display mirror — and
/// return the database's `NodeService`. An empty `schema` clears both (unbind →
/// local-only). Enforces the ADR-053 §4 invariant that a tenant schema binds to at
/// most one local database per machine: a second database on the same tenant would
/// double-push and defeat echo prevention, so a schema already bound to a DIFFERENT
/// local database is refused (checked against the registry mirror, the ADR's
/// pre-open display source). Unbind and rebinding the same database always pass.
/// `enable_sync` additionally flips the database's `sync_enabled` consent flag.
pub(crate) async fn write_tenant_binding(
    manager: &DatabaseManager,
    db_id: &str,
    schema: &str,
    collection: &str,
    enable_sync: bool,
) -> anyhow::Result<Arc<NodeService>> {
    if !schema.is_empty() && !crate::auth::pkce::is_valid_tenant_schema(schema) {
        return Err(anyhow!(
            "bind_tenant: {schema:?} is not a valid workspace name"
        ));
    }
    let id = manager
        .resolve_database_id(Some(db_id))
        .await
        .with_context(|| format!("bind_tenant: unknown database {db_id}"))?;

    if !schema.is_empty() {
        ensure_schema_free(manager, id.as_str(), schema).await?;
    }

    let ns = manager
        .get_or_open(&id)
        .await
        .with_context(|| format!("bind_tenant: open database {db_id}"))?
        .node_service_grpc
        .node_service();

    if schema.is_empty() {
        // An unbound database has confirmed nothing.
        crate::sync_settings::set_sync_enabled(&ns, false)
            .await
            .with_context(|| format!("bind_tenant: reset sync consent for {db_id}"))?;
    }
    crate::sync_settings::set_bound_tenant(&ns, schema, collection)
        .await
        .with_context(|| format!("bind_tenant: write binding for {db_id}"))?;
    let (mirror_schema, mirror_collection) = if schema.is_empty() {
        (None, None)
    } else {
        (
            Some(schema.to_string()),
            (!collection.is_empty()).then(|| collection.to_string()),
        )
    };
    manager
        .set_extensions(
            &id,
            &crate::sync_settings::registry_binding_entries(mirror_schema, mirror_collection),
        )
        .await
        .with_context(|| format!("bind_tenant: mirror binding for {db_id}"))?;
    if enable_sync {
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .with_context(|| format!("bind_tenant: enable sync for {db_id}"))?;
    }
    Ok(ns)
}

/// Per-database sync-state file path, under the given `state_root` (`~/.nodespace`
/// in production; an isolated `TempDir` in tests — see [`CloudSyncSvc::state_root`]).
/// Scoped by both user and database id so a daemon that switches between several
/// local databases (ADR-053) keeps a distinct reconnect cursor + `known_collections`
/// set per database — sharing one file would clobber cursors across tenants and trip
/// the `db_epoch` reset on every switch.
///
/// Takes its root by injection rather than resolving `$HOME` itself — every caller
/// (the boot path in `main.rs`, and the switch path in [`CloudSyncSvc::activate`])
/// has one to hand, and a function that reached into the environment on its own
/// would put the real `~/.nodespace` back in reach of any test that calls it,
/// exactly the leak this shape exists to close.
pub fn sync_state_path(state_root: &Path, user_id: &str, db_id: &str) -> PathBuf {
    state_root.join(format!("sync-state-{user_id}-{db_id}.json"))
}

/// Path of the durable per-user tenant ledger — the record of every tenant this
/// daemon has started a cloud-sync session for.
///
/// Scoped by user only, unlike [`sync_state_path`]: the keychain item a sign-out has
/// to destroy is keyed by the user id, and the whole point of the ledger is to name
/// tenants whose database is no longer registered, so a per-database file could not
/// hold them.
///
/// Takes its root by injection, like [`sync_state_path`], so an isolated
/// `NODESPACE_HOME` redirects the ledger too and the function never reads `$HOME`.
pub fn persisted_tenants_path(state_root: &Path, user_id: &str) -> PathBuf {
    state_root.join(format!("persisted-tenants-{user_id}.json"))
}

/// Open the durable per-user tenant ledger under `state_root`, creating its
/// directory if needed.
pub async fn load_tenant_ledger(
    state_root: &Path,
    user_id: &str,
) -> anyhow::Result<Arc<Mutex<PersistedTenantLedger>>> {
    let path = persisted_tenants_path(state_root, user_id);
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .with_context(|| format!("create tenant-ledger parent dir {}", parent.display()))?;
    }
    Ok(Arc::new(Mutex::new(PersistedTenantLedger::load(path))))
}

/// Load the per-database sync state, running the DB-identity (`db_epoch`) guard:
/// if the database file was reset/replaced without also clearing this state, a
/// stale advanced cursor would skip rows the fresh DB never received. Stamp the
/// DB identity (its file creation time) and drop both cursors when it changes, so
/// "wipe DB + state together" stays load-bearing. Shared by the boot path and by
/// [`CloudSyncSvc::activate`] so a switched-into database gets the same guarantee.
///
/// `state_root` is injected (see [`sync_state_path`]) — this is the switch path's
/// only source of a sync-state file location, so it never reaches into `$HOME` on
/// its own.
pub async fn load_sync_state_for_db(
    state_root: &Path,
    user_id: &str,
    db_id: &str,
    db_file: &Path,
) -> anyhow::Result<Arc<Mutex<SyncStateManager>>> {
    let path = sync_state_path(state_root, user_id, db_id);
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .with_context(|| format!("create sync-state parent dir {}", parent.display()))?;
    }
    let loaded = SyncStateManager::load(path).context("load sync state")?;
    // The writes made to the database from now on are by the person this state names as
    // signed in, and the current person is that person or the one the database is bound to.
    crate::write_author::follow(db_file, &loaded);
    // The comments that person may change are decided for the same person.
    crate::comment_editors::follow(db_file, &loaded);
    let sync_state = Arc::new(Mutex::new(loaded));
    let db_epoch = std::fs::metadata(db_file)
        .and_then(|m| m.created().or_else(|_| m.modified()))
        .map(|t| format!("{t:?}"))
        .unwrap_or_else(|_| "unknown".to_string());
    {
        let mut st = sync_state.lock().await;
        if st.reset_cursors_if_db_changed(&db_epoch) {
            warn!(
                "sync state: local DB changed identity (reset without clearing state) — \
                 cursors and the membership base reset so the reconnect sweep re-pulls from \
                 the start and reads no lost membership as a removal"
            );
        }
        st.save()
            .context("persist sync state after DB-epoch check")?;
    }
    Ok(sync_state)
}

/// When the workspace of a database is removed for this device, drop the people lists cached
/// from it (they hold other people's addresses). The database is named by its sync-state file
/// (`sync-state-{user}-{db}.json`); a state saved anywhere else names no database and nothing
/// is dropped. Best effort: a failure is logged without any address.
pub(crate) async fn discard_membership_cache_if_removed(
    state_root: &Path,
    user_id: &str,
    sync_state: &Arc<Mutex<SyncStateManager>>,
) {
    let (removed, file) = {
        let st = sync_state.lock().await;
        (
            matches!(
                st.workspace_terminal(),
                Some(WorkspaceTerminal::Removed | WorkspaceTerminal::RemovedPendingWipe)
            ),
            st.file_path().to_path_buf(),
        )
    };
    if !removed {
        return;
    }
    let Some(db_id) = file
        .file_name()
        .and_then(|n| n.to_str())
        .and_then(|n| n.strip_prefix(&format!("sync-state-{user_id}-")))
        .and_then(|n| n.strip_suffix(".json"))
        .map(nodespace_sync::private_file::safe_key)
    else {
        return;
    };
    let root = state_root.to_path_buf();
    let done = tokio::task::spawn_blocking(move || {
        nodespace_sync::membership_read_cache::discard_database(&root, &db_id)
    })
    .await;
    match done {
        Ok(Ok(_)) => {}
        Ok(Err(e)) => {
            warn!(error = %e, "could not remove the cached people lists of a removed workspace")
        }
        Err(e) => warn!(error = %e, "removing the cached people lists failed"),
    }
}

/// Delete `db_id`'s sync-state files: the JSON file, the node table beside it and their
/// WAL files all start with the JSON file's stem.
pub(crate) async fn remove_sync_state_files(state_root: &Path, user_id: &str, db_id: &str) {
    // The database's queued membership changes and cached people lists go with it.
    {
        use nodespace_sync::private_file::safe_key;
        let (root, user, db) = (state_root.to_path_buf(), safe_key(user_id), safe_key(db_id));
        let _ = tokio::task::spawn_blocking(move || {
            if let Err(e) = nodespace_sync::membership_intents::discard_file(&root, &user, &db) {
                warn!(error = %e, "could not remove a database's queued membership changes");
            }
            if let Err(e) = nodespace_sync::membership_read_cache::discard_database(&root, &db) {
                warn!(error = %e, "could not remove a database's cached people lists");
            }
        })
        .await;
    }
    let json = sync_state_path(state_root, user_id, db_id);
    let (Some(dir), Some(stem)) = (json.parent(), json.file_stem().and_then(|s| s.to_str())) else {
        return;
    };
    let Ok(mut entries) = tokio::fs::read_dir(dir).await else {
        return;
    };
    while let Ok(Some(entry)) = entries.next_entry().await {
        let name = entry.file_name().to_string_lossy().to_string();
        if name == stem || name.starts_with(&format!("{stem}.")) {
            if let Err(e) = tokio::fs::remove_file(entry.path()).await {
                if e.kind() != std::io::ErrorKind::NotFound {
                    warn!(error = %e, path = %entry.path().display(), "could not remove a sync-state file");
                }
            }
        }
    }
}

/// A session on a database whose signed-in person a sign-out cleared takes it back from the
/// binding (`local_person_id`) when `access_token` is the account the database is bound for:
/// signing in to one workspace binds only its own database, and another bound database would
/// otherwise run with nobody signed in. Another account never inherits the person, and a
/// token that names no account (one not refreshed yet) restores nothing.
///
/// `access_token` may have been read a while ago (a session reads it before the workspace
/// status gate), so under the state's lock the daemon's `token_store` must still hold a
/// token of that account. Sign-out empties the store before it takes each state's lock to
/// clear the person: either it clears the person after this, or this sees no token.
pub(crate) async fn restore_signed_in_person(
    sync_state: &Arc<Mutex<SyncStateManager>>,
    token_store: &TokenStore,
    access_token: &str,
) {
    let Some(uid) = identity::jwt_subject(access_token) else {
        return;
    };
    let mut st = sync_state.lock().await;
    if st.bound_person_id().is_some() || st.account_uid() != Some(uid.as_str()) {
        return;
    }
    let still_signed_in = token_store
        .current()
        .await
        .and_then(|t| identity::jwt_subject(&t.access_token))
        .is_some_and(|now| now == uid);
    if !still_signed_in {
        return;
    }
    let Some(person) = st.local_person_id().map(str::to_string) else {
        return;
    };
    st.set_bound_person_id(&person, &uid);
    if let Err(e) = st.save() {
        warn!(error = %e, "persisting the restored signed-in person failed");
    }
}

/// The live sync state of every database: one `SyncStateManager` per database id, handed out
/// as the same `Arc` to every caller. Each instance writes its whole file on save, so two
/// instances of one database would let whichever saves last overwrite the other (an unbind
/// undone by a session's late save, or the reverse).
pub struct SyncStates {
    state_root: PathBuf,
    user_id: String,
    boot_id: String,
    boot: Arc<Mutex<SyncStateManager>>,
    others: Mutex<HashMap<String, Arc<Mutex<SyncStateManager>>>>,
}

impl SyncStates {
    pub fn new(
        state_root: PathBuf,
        user_id: String,
        boot_id: String,
        boot: Arc<Mutex<SyncStateManager>>,
    ) -> Self {
        Self {
            state_root,
            user_id,
            boot_id,
            boot,
            others: Mutex::new(HashMap::new()),
        }
    }

    /// The one live state of `db_id`, loaded from its file on first use.
    pub async fn get(
        &self,
        db_id: &str,
        db_file: &Path,
    ) -> anyhow::Result<Arc<Mutex<SyncStateManager>>> {
        if db_id == self.boot_id {
            return Ok(self.boot.clone());
        }
        let mut others = self.others.lock().await;
        if let Some(live) = others.get(db_id) {
            return Ok(live.clone());
        }
        let loaded =
            load_sync_state_for_db(&self.state_root, &self.user_id, db_id, db_file).await?;
        others.insert(db_id.to_string(), loaded.clone());
        Ok(loaded)
    }

    /// Write every loaded state to its file; true when every write succeeded.
    pub async fn save_all(&self) -> bool {
        let mut live = vec![self.boot.clone()];
        live.extend(self.others.lock().await.values().cloned());
        let mut saved = true;
        for state in live {
            if let Err(e) = state.lock().await.save() {
                warn!(error = %e, "could not save a sync state");
                saved = false;
            }
        }
        saved
    }

    /// Whether `db_id`'s state is loaded.
    pub async fn is_loaded(&self, db_id: &str) -> bool {
        db_id == self.boot_id || self.others.lock().await.contains_key(db_id)
    }

    /// Forget `db_id`'s live state, for a database whose files were deleted.
    pub async fn evict(&self, db_id: &str) {
        self.others.lock().await.remove(db_id);
    }

    /// Forget every cached non-boot state whose id is not in `registered` (a database that
    /// was removed from the registry), except `keep`. Returns the ids dropped.
    pub async fn prune(&self, registered: &HashSet<String>, keep: Option<&str>) -> Vec<String> {
        let mut others = self.others.lock().await;
        let gone: Vec<String> = others
            .keys()
            .filter(|id| !registered.contains(*id) && Some(id.as_str()) != keep)
            .cloned()
            .collect();
        for id in &gone {
            others.remove(id);
        }
        gone
    }
}

impl CloudSyncSvc {
    /// Drop the live state and the state files of every database that has left the registry
    /// since its state was loaded, so a removed database leaves nothing behind. The boot
    /// database and the active one are never touched. Best effort: a failed registry read
    /// prunes nothing.
    pub(crate) async fn prune_removed_database_state(&self) {
        let registered: HashSet<String> = self
            .manager
            .list()
            .await
            .databases
            .into_iter()
            .map(|l| l.entry.id.to_string())
            .collect();
        let active = self.active.lock().await.as_ref().map(|a| a.db_id.clone());
        for id in self.states.prune(&registered, active.as_deref()).await {
            remove_sync_state_files(&self.state_root, &self.config.user_id, &id).await;
        }
    }

    /// Sign-out: clear and save the signed-in person (`bound_person_id`) in the sync state
    /// of every database, the boot one, every one loaded, and every registered one with a
    /// state file, so no database names a person as signed in, or as the author of its
    /// writes, until a sign-in binds one or a session starts on it with the account it is
    /// bound for ([`Self::restore_signed_in_person`]). The binding itself
    /// (`local_person_id`, the account) stays, and so does the current person: with nobody
    /// signed in, "me" is still the person the database is bound to
    /// (`crate::write_author::SignedInPerson`).
    ///
    /// Best effort. A state that cannot be loaded or saved is logged and skipped: a loaded
    /// state is still cleared in memory, so it names nobody in this run, but after a
    /// restart its file names the person again. A registered database whose file is
    /// missing (a moved file, an unmounted drive) and whose state is not loaded is skipped:
    /// loading it would read the missing file as another database and drop the state's
    /// owed work, so its file keeps the person.
    pub(crate) async fn forget_signed_in_person(&self) {
        let mut states = vec![self.sync_state.clone()];
        for listing in self.manager.list().await.databases {
            let id = listing.entry.id.to_string();
            if id == self.default_db_id {
                continue;
            }
            if !self.states.is_loaded(&id).await {
                let has_file =
                    sync_state_path(&self.state_root, &self.config.user_id, &id).exists();
                if !has_file || !listing.entry.path.exists() {
                    continue;
                }
            }
            match self.states.get(&id, &listing.entry.path).await {
                Ok(state) => states.push(state),
                Err(e) => {
                    warn!(error = %e, database = %id, "SignOut: a database's sync state could not be loaded to clear its signed-in person");
                }
            }
        }
        for state in states {
            let mut st = state.lock().await;
            if st.bound_person_id().is_none() {
                continue;
            }
            st.clear_bound_person_id();
            if let Err(e) = st.save() {
                warn!(error = %e, "SignOut: persisting a cleared bound_person_id failed");
            }
        }
    }

    /// [`restore_signed_in_person`] with the token the daemon holds, when a database is
    /// switched to. A token not refreshed yet (a resumed session's) names no account, so the
    /// session restores the person itself once it holds one.
    pub(crate) async fn restore_signed_in_person(&self, sync_state: &Arc<Mutex<SyncStateManager>>) {
        if let Some(token) = self.token_store.current().await {
            restore_signed_in_person(sync_state, &self.token_store, &token.access_token).await;
        }
    }

    /// The one live sync state of `db_id`.
    pub(crate) async fn sync_state_of(
        &self,
        db_id: &str,
    ) -> anyhow::Result<Arc<Mutex<SyncStateManager>>> {
        let db_file = self.database_path(db_id).await?;
        self.states.get(db_id, &db_file).await
    }

    /// Switch the live cloud-sync session to follow `db_id` (ADR-053 single-active
    /// sync). Deactivates the outgoing session, opens the target through the
    /// manager, reads its bound tenant, and — when bound — starts a fresh
    /// orchestrator against that tenant, reusing the signed-in session. An empty
    /// `db_id` or an unbound target deactivates sync (the database is local-only).
    /// Returns `(session_started, schema)`. Idempotent for the active database.
    ///
    /// Acquires [`Self::transition_lock`] for its entire body, so a concurrent
    /// `SignOut` can never interleave with a switch: whichever of the two starts
    /// first runs to completion before the other is even let onto the token store
    /// or the persisted-session keychain.
    pub async fn activate(&self, db_id: String) -> anyhow::Result<(bool, String)> {
        let _transition = self.transition_lock.lock().await;
        self.activate_locked(db_id).await
    }

    /// [`Self::activate`]'s body. Assumes [`Self::transition_lock`] is already
    /// held by the caller — never call this directly from outside this impl;
    /// call [`Self::activate`] (or, for the activate-on-bind path,
    /// [`Self::bind_tenant`], which itself goes through the public `activate`
    /// rather than pre-acquiring the lock, so it never re-enters while already
    /// holding it).
    async fn activate_locked(&self, db_id: String) -> anyhow::Result<(bool, String)> {
        if db_id.is_empty() {
            self.deactivate_locked().await;
            return Ok((false, String::new()));
        }
        self.prune_removed_database_state().await;
        // Resolve + open the target (validates it is registered) and read the
        // tenant it is bound to FIRST — before the idempotent short-circuit and
        // before tearing the current session down. Reading bound state first means
        // a runtime rebind (the DB's bound tenant changed since it was last
        // activated, e.g. via BindTenant) is not swallowed by the no-op check, and
        // a bad id leaves the live session untouched.
        let id = self
            .manager
            .resolve_database_id(Some(db_id.as_str()))
            .await
            .with_context(|| format!("activate: unknown database {db_id}"))?;
        let services = self
            .manager
            .get_or_open(&id)
            .await
            .with_context(|| format!("activate: open database {db_id}"))?;
        let ns = services.node_service_grpc.node_service();
        let bound = crate::sync_settings::get_bound_tenant(&ns)
            .await
            .context("activate: read bound tenant")?;
        let target_schema = bound.as_ref().map(|(s, _)| s.clone()).unwrap_or_default();

        // Idempotent no-op only if the SAME database is already active on the SAME
        // tenant — a rebind changes `target_schema` and must re-activate.
        if let Some(active) = self.active.lock().await.as_ref() {
            if active.db_id == db_id && active.schema == target_schema {
                return Ok((active.cancel.is_some(), active.schema.clone()));
            }
        }

        // Stop the outgoing session before starting the new one (single-active).
        self.deactivate_locked().await;

        match bound {
            None => {
                // Local-only database: recorded active, but no cloud session. Goes
                // through the registrar (not a direct write to `self.active`) so a
                // session another `activate` call registered concurrently — in the
                // window `deactivate` just awaited above — is cancelled here rather
                // than silently orphaned (see `SessionRegistrar::begin_local_only`).
                self.session_registrar()
                    .begin_local_only(db_id.clone())
                    .await;
                info!(database = %db_id, "activate: database is local-only (unbound) — no cloud session");
                Ok((false, String::new()))
            }
            Some((schema, collection)) => {
                // One live instance per database, shared by the session, sign-in, bind,
                // unbind and sign-out; a second one loaded here would let them overwrite
                // each other.
                let sync_state = self.sync_state_of(&db_id).await?;
                // Reuse the shared signed-in token across tenants (the Supabase JWT
                // is tenant-agnostic); if the store is empty, resume from this
                // tenant's own keychain session, so a switch made before this
                // process has acquired a token — the first switch after a restart —
                // picks sync up without a fresh sign-in.
                //
                // NOT after a sign-out. Sign-out destroys the persisted session of
                // every tenant it can name, precisely so this read finds nothing:
                // resuming a signed-out account here would re-authenticate it with no
                // credential prompt (S6). The read is a restart convenience, and it
                // is safe only for as long as sign-out's reach stays complete.
                if self.token_store.current().await.is_none()
                    && self.config.unavailable_reason().is_none()
                {
                    if let Some(sess) = crate::auth::session::load(
                        &*self.secrets.store_for(&schema),
                        &self.config.user_id,
                    ) {
                        let h = self.handles_for(sync_state.clone(), schema.clone());
                        seed_resumed_session(&h, sess).await;
                    }
                }
                self.restore_signed_in_person(&sync_state).await;
                let config = SyncConfig {
                    schema: schema.clone(),
                    collection,
                    ..self.config.clone()
                };
                let child = self
                    .session_registrar()
                    .begin(db_id.clone(), schema.clone())
                    .await;
                let user_email = self.user_email_tx.borrow().clone();
                let handles = self
                    .handles_for(sync_state, schema.clone())
                    .following(self.manager.clone(), &db_id);
                let started = self
                    .first_sync
                    .start_or_await(Launch {
                        handles,
                        node_service: ns,
                        config,
                        child,
                        user_email,
                    })
                    .await;
                info!(database = %db_id, schema = %schema, ?started, "activate: cloud-sync session for switched database");
                Ok((true, schema))
            }
        }
    }

    /// Tear down the live cloud-sync session (if any): cancel its orchestrator
    /// loop, reflect local-only on the outgoing database's settings, and report
    /// Disconnected. Leaves no active session — the daemon is local-only until the
    /// next [`activate`] — equivalently, [`Self::activate`]`(String::new())`:
    /// there is no separate externally-reachable "deactivate" entry point, so
    /// this has no public wrapper of its own. A real caller only ever reaches it
    /// through `activate` with an empty id (`ActivateDatabase` with an empty id)
    /// or from within [`Self::activate_locked`] itself, both of which already
    /// hold [`Self::transition_lock`] — so, unlike [`Self::activate`] and
    /// `CloudSyncSvc::do_sign_out` (`grpc.rs`), this never needs to acquire it
    /// itself. Tests call this directly for teardown; there is no concurrent
    /// caller in those bodies, so the lock is immaterial there.
    async fn deactivate_locked(&self) {
        self.first_sync.clear().await;
        self.bind_choice.clear().await;
        let prev = self.active.lock().await.take();
        if let Some(session) = prev {
            if let Some(c) = session.cancel {
                c.cancel();
            }
            // Best-effort: mark the switched-away database local so its Sync UI
            // leaves the connected state.
            if let Ok(id) = self
                .manager
                .resolve_database_id(Some(session.db_id.as_str()))
                .await
            {
                if let Ok(services) = self.manager.get_or_open(&id).await {
                    if let Err(e) = crate::sync_settings::set_auth_status(
                        &services.node_service_grpc.node_service(),
                        crate::sync_settings::AUTH_LOCAL,
                    )
                    .await
                    {
                        warn!(error = %e, database = %session.db_id, "deactivate: reflecting auth_status=local failed");
                    }
                }
            }
        }
        let _ = self.status_tx.send(SyncStatusEvent {
            state: PbState::Disconnected as i32,
            detail: "sync deactivated (database switched)".into(),
            ..Default::default()
        });
    }

    /// The on-disk file path of a registered database, from the registry snapshot.
    async fn database_path(&self, db_id: &str) -> anyhow::Result<PathBuf> {
        self.manager
            .list()
            .await
            .databases
            .iter()
            .find(|listing| listing.entry.id.as_str() == db_id)
            .map(|listing| listing.entry.path.clone())
            .ok_or_else(|| anyhow!("no registry entry for database {db_id}"))
    }

    /// The active database's node service, or `None` when it cannot be opened (no
    /// database yet, or it is gone). For callers that only improve an answer with it.
    async fn active_node_service_best_effort(&self) -> Option<Arc<NodeService>> {
        let db_id = self.active_or_default_db_id().await;
        let resolved = self
            .manager
            .resolve_database_id(Some(db_id.as_str()))
            .await
            .ok()?;
        Some(
            self.manager
                .get_or_open(&resolved)
                .await
                .ok()?
                .node_service_grpc
                .node_service(),
        )
    }

    /// The currently-active database id, or the default when none is active.
    async fn active_or_default_db_id(&self) -> String {
        self.active
            .lock()
            .await
            .as_ref()
            .map(|s| s.db_id.clone())
            .unwrap_or_else(|| self.default_db_id.clone())
    }

    /// Handle that resolves the tenant schema tenant-scoped calls must target
    /// (see [`ActiveSchema`]).
    pub fn active_schema_handle(&self) -> ActiveSchema {
        ActiveSchema {
            active: self.active.clone(),
            fallback: self.config.schema.clone(),
        }
    }

    /// The tenant schema the control plane should target, for the tenant-scoped
    /// RPCs (membership, enable-sync) this service issues itself.
    pub(crate) async fn active_schema(&self) -> String {
        self.active_schema_handle().resolve().await
    }

    /// The Sync answer to core's pre-delete subtree access gate (ADR-041), wired to
    /// this service's session state: it resolves the acting JWT the same way the
    /// membership RPCs do, and the tenant schema for the boot/default database —
    /// the one whose `NodeService` the gate is injected into. Injected via
    /// `set_subtree_access_gate`; without it, core keeps its always-allow default.
    pub fn subtree_access_gate(&self) -> anyhow::Result<SyncSubtreeAccessGate> {
        SyncSubtreeAccessGate::new(
            &self.config,
            self.token_store.clone(),
            self.active_schema_handle(),
            self.default_db_id.clone(),
            self.chat_gate_source(),
        )
    }

    /// Where a subtree access gate reads the AI-chat policy of its database from.
    fn chat_gate_source(&self) -> Arc<dyn subtree_gate::ChatGateSource> {
        Arc::new(subtree_gate::DaemonChatGates {
            default_db_id: self.default_db_id.clone(),
            default_node_service: self.node_service.clone(),
            default_sync_state: self.sync_state.clone(),
            manager: self.manager.clone(),
        })
    }

    /// Builds a gate per database, for core's open-time hook — so a delete routed to a
    /// non-boot database by `x-ns-database-id` is checked against *that* database's tenant
    /// instead of reaching a service still carrying core's always-allow default.
    ///
    /// Each call constructs a fresh gate. Handing out one shared instance would be actively
    /// wrong: `set_subtree_access_gate` ignores a second call, so the first database's
    /// `guarded_db_id` would stick and every other database would be answered against the
    /// wrong tenant — a confident wrong answer rather than a missing one.
    ///
    /// Falls back to always-allow if a gate cannot be constructed. That matches the gate's
    /// standing contract: it is advisory, and every failure to reach an answer allows the
    /// delete rather than blocking a local edit on cloud reachability.
    pub fn subtree_gate_factory(&self) -> SubtreeGateFactory {
        let config = self.config.clone();
        let token_store = self.token_store.clone();
        let active_schema = self.active_schema_handle();
        let chats = self.chat_gate_source();

        Arc::new(move |db_id: &str| {
            match SyncSubtreeAccessGate::new(
                &config,
                token_store.clone(),
                active_schema.clone(),
                db_id.to_string(),
                chats.clone(),
            ) {
                Ok(gate) => Arc::new(gate) as Arc<dyn SubtreeAccessGate>,
                Err(e) => {
                    warn!(
                        db_id = %db_id,
                        error = %e,
                        "could not build a subtree access gate for this database; \
                         its cascade deletes stay ungated (fail-open)"
                    );
                    Arc::new(AlwaysAllowGate) as Arc<dyn SubtreeAccessGate>
                }
            }
        })
    }

    /// The node service of the active database, or the boot/default one when no
    /// session is active — so a tenant-scoped write (enable-sync) hits the
    /// switched database rather than the one the daemon booted on. Errors when a
    /// session IS active but its database can't be resolved/opened, rather than
    /// silently falling back to the boot database (which would mutate the wrong
    /// tenant and mask the failure).
    pub(crate) async fn active_node_service(&self) -> anyhow::Result<Arc<NodeService>> {
        let db_id = self.active.lock().await.as_ref().map(|s| s.db_id.clone());
        match db_id {
            Some(db_id) => {
                let id = self
                    .manager
                    .resolve_database_id(Some(db_id.as_str()))
                    .await
                    .with_context(|| format!("active database {db_id}"))?;
                Ok(self
                    .manager
                    .get_or_open(&id)
                    .await
                    .with_context(|| format!("open active database {db_id}"))?
                    .node_service_grpc
                    .node_service())
            }
            None => Ok(self.node_service.clone()),
        }
    }

    /// Test helper: bind a local database to a cloud tenant and activate it, with no
    /// discovery and no `bind_identity` (the `BindTenant` RPC does both). Writes the binding to the database's
    /// DatabaseSettingsNode (authoritative) and the registry display mirror (what
    /// `database list` shows), then activates the database (activate-on-bind) so a
    /// local-only one becomes synced in a single call. An empty `db_id` targets
    /// the active/default database; an empty `schema` unbinds (→ local-only).
    /// Returns `(session_started, schema)`.
    #[cfg(test)]
    pub async fn bind_tenant(
        &self,
        db_id: String,
        schema: String,
        collection: String,
    ) -> anyhow::Result<(bool, String)> {
        let db_id = if db_id.is_empty() {
            self.active_or_default_db_id().await
        } else {
            db_id
        };
        // Binding never opts the database into pushing: that waits for the person's
        // confirmation of the first sync (`ConfirmFirstSync`).
        write_tenant_binding(&self.manager, &db_id, &schema, &collection, false).await?;
        info!(database = %db_id, schema = %schema, "bind_tenant: bound database to tenant");

        // Activate-on-bind: `activate` re-reads the binding just written, so a
        // local-only → bound transition starts a session rather than no-op'ing.
        self.activate(db_id).await
    }

    /// The `(NodeService, SyncConfig, sync-state)` trio a fresh interactive
    /// sign-in/re-authentication should spawn its orchestrator against: the
    /// currently ACTIVE database's own bound tenant, re-read live, so
    /// `InitiateOAuth` resumes sync on the database the user is actually looking
    /// at instead of unconditionally restarting it on the boot/default one — the
    /// gap reported as a switched database's sync silently going dead on
    /// re-sign-in.
    ///
    /// Mirrors [`Self::active_node_service`]'s contract: no session active at all
    /// (nothing has ever switched, e.g. the very first sign-in) is the ONLY case
    /// that falls back to the boot database. Once a session IS active, a resolve
    /// failure or a local-only target (no tenant to sign in against) is reported
    /// as an error rather than silently mistargeting the new session at the boot
    /// database — the exact failure mode this exists to close.
    pub(crate) async fn interactive_signin_target(
        &self,
    ) -> anyhow::Result<(
        String,
        Arc<NodeService>,
        SyncConfig,
        Arc<Mutex<SyncStateManager>>,
    )> {
        let boot = || {
            (
                self.default_db_id.clone(),
                self.node_service.clone(),
                self.config.clone(),
                self.sync_state.clone(),
            )
        };
        let Some(db_id) = self.active.lock().await.as_ref().map(|s| s.db_id.clone()) else {
            return Ok(boot());
        };
        if db_id == self.default_db_id {
            return Ok(boot());
        }

        let id = self
            .manager
            .resolve_database_id(Some(db_id.as_str()))
            .await
            .with_context(|| format!("interactive sign-in: resolve active database {db_id}"))?;
        let services = self
            .manager
            .get_or_open(&id)
            .await
            .with_context(|| format!("interactive sign-in: open active database {db_id}"))?;
        let ns = services.node_service_grpc.node_service();
        let bound = crate::sync_settings::get_bound_tenant(&ns)
            .await
            .with_context(|| format!("interactive sign-in: read bound tenant for {db_id}"))?;
        // A local-only database is a valid sign-in target: the workspace the
        // browser sign-in names is bound to it once the code is exchanged.
        let (schema, collection) = bound.unwrap_or_default();
        let sync_state = self.sync_state_of(&db_id).await?;
        let config = SyncConfig {
            schema,
            collection,
            ..self.config.clone()
        };
        Ok((db_id, ns, config, sync_state))
    }

    /// The bound-person id `GetIdentity` should report: the ACTIVE database's own
    /// recorded bind, not the boot database's [`Self::sync_state`]. A switched
    /// database's identity bind is written into that database's OWN per-database
    /// sync-state file (the bind step is handed the session's `sync_state`, which for a switched
    /// database is its own, via [`Self::handles_for`]) — `self.sync_state` never sees it, so reading that
    /// field unconditionally returns the boot database's binding (or none) even
    /// after a switch. Reads the database's one live state.
    /// `None` when nothing is bound yet, or when the active database's sync-state
    /// can't be read (logged, not propagated — `GetIdentity` is best-effort and
    /// the UI already treats an empty id as "role unknown").
    pub(crate) async fn active_bound_person_id(&self) -> Option<String> {
        let db_id = self.active.lock().await.as_ref().map(|s| s.db_id.clone());
        let sync_state = match db_id {
            None => self.sync_state.clone(),
            Some(db_id) if db_id == self.default_db_id => self.sync_state.clone(),
            Some(db_id) => match self.sync_state_of(&db_id).await {
                Ok(s) => s,
                Err(e) => {
                    warn!(error = %e, database = %db_id, "GetIdentity: could not load active database's sync state");
                    return None;
                }
            },
        };
        let guard = sync_state.lock().await;
        guard.bound_person_id().map(|s| s.to_string())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    /// A directory the file store refuses never falls back to the keychain: the
    /// selected store fails every operation, so nothing is saved and nothing resumes.
    #[cfg(all(debug_assertions, unix))]
    #[test]
    fn a_refused_session_dir_selects_a_store_that_fails_not_the_keychain() {
        let stores = file_secret_stores(PathBuf::from("relative/dir"));
        let store = stores.store_for("tenant_acme");
        assert!(store.set("u1", "x").is_err());
        assert!(store.get("u1").is_err());
        assert!(crate::auth::session::load(&*store, "u1").is_none());
    }

    /// A usable directory selects the file store: a session written through the
    /// factory lands in `<dir>/session-<schema>-<account>.json`.
    #[cfg(all(debug_assertions, unix))]
    #[test]
    fn a_usable_session_dir_selects_the_file_store() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("sessions");
        let stores = file_secret_stores(dir.clone());
        stores.store_for("tenant_acme").set("u1", "x").unwrap();
        assert!(dir.join("session-tenant_acme-u1.json").is_file());
    }

    /// The variable's exact name drives the selection: a lookup that answers only
    /// to it selects the file store in that directory; a lookup that does not
    /// answer to it (unset, or a misspelt name) selects nothing, i.e. the keychain.
    #[cfg(all(debug_assertions, unix))]
    #[test]
    fn the_session_dir_variable_name_selects_the_file_store() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("sessions");
        let answer = dir.clone().into_os_string();
        let stores = session_dir_stores(|name| {
            (name == "NODESPACED_SYNC_SESSION_DIR").then(|| answer.clone())
        })
        .expect("the variable selects the file store");
        stores.store_for("tenant_acme").set("u1", "x").unwrap();
        assert!(dir.join("session-tenant_acme-u1.json").is_file());

        let seen = std::cell::RefCell::new(Vec::new());
        let none = session_dir_stores(|name| {
            seen.borrow_mut().push(name.to_string());
            None
        });
        assert!(none.is_none(), "unset variable selects the keychain");
        assert_eq!(*seen.borrow(), ["NODESPACED_SYNC_SESSION_DIR"]);
    }

    fn cfg_with(url: &str, key: &str, host: &str) -> SyncConfig {
        SyncConfig {
            base_url: url.into(),
            anon_key: key.into(),
            schema: String::new(),
            collection: String::new(),
            user_id: "u".into(),
            worker_host: host.into(),
            #[cfg(debug_assertions)]
            access_token: String::new(),
        }
    }

    #[cfg(debug_assertions)]
    fn with_token(url: &str, host: &str) -> SyncConfig {
        let mut c = cfg_with(url, "k", host);
        c.access_token = "eyJ.secret.token".into();
        c
    }

    #[cfg(debug_assertions)]
    #[test]
    fn an_unparseable_target_is_refused_when_a_token_is_set() {
        assert!(with_token("https://exa mple.supabase.co", "")
            .dev_token_refusal()
            .is_some());
        assert!(with_token("https://abcdef.supabase.co", "ho st")
            .dev_token_refusal()
            .is_some());
    }

    #[cfg(debug_assertions)]
    #[test]
    fn the_dev_token_is_refused_for_the_production_project_in_every_url_form() {
        for url in [
            "https://vorydxpabgkmikbhwdse.supabase.co",
            "https://VORYDXPABGKMIKBHWDSE.supabase.co/",
            "https://db.vorydxpabgkmikbhwdse.supabase.co:443",
            "https://user@vorydxpabgkmikbhwdse.supabase.co",
            "http://vorydxpabgkmikbhwdse.supabase.co",
            "https://%76orydxpabgkmikbhwdse.supabase.co",
            "https://\u{ff56}orydxpabgkmikbhwdse.supabase.co",
        ] {
            let c = with_token(url, "");
            assert!(c.dev_token_refusal().is_some(), "{url} must be refused");
        }
    }

    #[cfg(debug_assertions)]
    #[test]
    fn the_dev_token_is_refused_for_the_production_host_in_every_form() {
        for host in [
            "sync.nodespace.ai",
            "SYNC.NodeSpace.ai",
            "sync.nodespace.ai.",
            "sync.nodespace.ai:443",
            "https://sync.nodespace.ai",
            "https://sync.nodespace.ai/path",
            "u@sync.nodespace.ai",
            "x.sync.nodespace.ai",
            "%73ync.nodespace.ai",
            "\u{ff53}ync.nodespace.ai",
            "sync.nodespace.ai%2e",
        ] {
            let c = with_token("https://abcdef.supabase.co", host);
            assert!(c.dev_token_refusal().is_some(), "{host} must be refused");
        }
    }

    #[cfg(debug_assertions)]
    #[test]
    fn the_dev_token_is_allowed_for_a_non_production_target_or_when_unset() {
        for (url, host) in [
            ("https://abcdef.supabase.co", ""),
            ("https://abcdef.supabase.co", "sync.example.com"),
            ("http://127.0.0.1:54321", "http://127.0.0.1:8787"),
            (
                "https://abcdef.supabase.co",
                "notsync.nodespace.ai.evil.example",
            ),
            ("https://abcdef.supabase.co", "mysync.nodespace.ai"),
        ] {
            assert!(
                with_token(url, host).dev_token_refusal().is_none(),
                "{url} {host}"
            );
        }
        // No token set: nothing to refuse, even for the production target.
        let c = cfg_with(
            "https://vorydxpabgkmikbhwdse.supabase.co",
            "k",
            "sync.nodespace.ai",
        );
        assert!(c.dev_token_refusal().is_none());
    }

    #[cfg(debug_assertions)]
    #[test]
    fn the_debug_output_of_the_config_never_shows_the_token() {
        let c = with_token("https://abcdef.supabase.co", "");
        let shown = format!("{c:?}");
        assert!(!shown.contains("eyJ.secret.token"), "{shown}");
    }

    #[test]
    fn the_worker_url_comes_from_the_host_variable_as_https() {
        let c = cfg_with("https://p.supabase.co", "k", "sync.nodespace.ai");
        assert_eq!(c.worker_url().unwrap(), "https://sync.nodespace.ai");
        assert!(c.unavailable_reason().is_none());
        let c = cfg_with("https://p.supabase.co", "k", "sync.example.com:8443");
        assert_eq!(c.worker_url().unwrap(), "https://sync.example.com:8443");
    }

    #[test]
    fn each_missing_variable_makes_sync_unavailable_and_names_it() {
        assert!(cfg_with("https://p.supabase.co", "k", "h.example")
            .unavailable_reason()
            .is_none());
        let r = cfg_with("", "k", "h.example").unavailable_reason().unwrap();
        assert!(r.contains("NODESPACED_SYNC_SUPABASE_URL"), "{r}");
        let r = cfg_with("https://p.supabase.co", "", "h.example")
            .unavailable_reason()
            .unwrap();
        assert!(r.contains("NODESPACED_SYNC_ANON_KEY"), "{r}");
        let r = cfg_with("https://p.supabase.co", "k", "")
            .unavailable_reason()
            .unwrap();
        assert!(r.contains("NODESPACED_SYNC_HOST"), "{r}");
    }

    #[test]
    fn a_malformed_host_or_url_is_unavailable_not_trusted() {
        for bad in [
            "https://sync.nodespace.ai",
            "sync.nodespace.ai/path",
            "user@sync.nodespace.ai",
            "sync.nodespace.ai?x=1",
            "sync nodespace.ai",
            "ftp://x",
            "http://evil.example",
            "http://127.0.0.1.evil.example",
        ] {
            let c = cfg_with("https://p.supabase.co", "k", bad);
            // Debug builds accept an explicit loopback http host only; every one
            // of these must be refused in both profiles.
            assert!(c.worker_url().is_err(), "{bad:?} must be refused");
            let r = c.unavailable_reason().expect("unavailable");
            assert!(r.contains("NODESPACED_SYNC_HOST"), "{r}");
        }
        let r = cfg_with("ftp://x", "k", "h.example")
            .unavailable_reason()
            .unwrap();
        assert!(r.contains("NODESPACED_SYNC_SUPABASE_URL"), "{r}");
    }

    #[test]
    fn release_profile_accepts_https_hosts_only() {
        // allow_loopback_http = false models a release build.
        assert!(worker_url_from_host("http://127.0.0.1:8787", false).is_err());
        assert_eq!(
            worker_url_from_host("sync.nodespace.ai", false).unwrap(),
            "https://sync.nodespace.ai"
        );
        // allow_loopback_http = true models a debug build with a local fake Worker.
        assert_eq!(
            worker_url_from_host("http://127.0.0.1:8787", true).unwrap(),
            "http://127.0.0.1:8787"
        );
        assert!(worker_url_from_host("http://example.com", true).is_err());
    }

    use super::*;

    /// Single-active sync (ADR-053), the unbound counterpart of the sibling test
    /// `session_registrar_begin_cancels_the_previous_session` in
    /// `orchestrator::tests`: `begin_local_only` must cancel a session another task
    /// registered via `begin` — not just one an earlier `begin` call started.
    ///
    /// This is the concurrency race reported as a real bug: two concurrent
    /// `activate()` calls — one for an unbound database, one for a bound one — can
    /// interleave so the bound call's `begin()` completes WHILE the unbound call is
    /// still awaiting its own `deactivate()` I/O. The unbound call then reaches its
    /// own registrar write only after the bound session already exists. Forced
    /// deterministically here (per this repo's documented concurrency-test lesson:
    /// assert the guarantee, don't race for the interleaving) by simply calling
    /// `begin` before `begin_local_only` — the exact ordering the race produces.
    #[tokio::test]
    async fn begin_local_only_cancels_a_session_registered_by_a_concurrent_begin() {
        let dir = tempfile::tempdir().unwrap();
        let registrar =
            SessionRegistrar::for_test(CancellationToken::new(), dir.path().join("tenants.json"));

        let bound = registrar
            .begin("db-bound".into(), "tenant_bound".into())
            .await;
        assert!(!bound.is_cancelled(), "the bound session starts live");

        registrar.begin_local_only("db-unbound".into()).await;

        assert!(
            bound.is_cancelled(),
            "begin_local_only must cancel whatever live session it replaces — a raw \
             overwrite here would orphan the bound session's orchestrator with no way \
             to ever cancel it (double-sync, ADR-053's single-active invariant broken \
             until the daemon restarts)"
        );
        let active = registrar.active.lock().await;
        let active = active
            .as_ref()
            .expect("the unbound session is recorded active");
        assert_eq!(active.db_id, "db-unbound");
        assert!(
            active.schema.is_empty(),
            "a local-only session records no tenant schema"
        );
        assert!(
            active.cancel.is_none(),
            "a local-only session has no orchestrator token to cancel"
        );
    }

    /// The reverse ordering: a `begin` (bound) call after a prior
    /// `begin_local_only` must not try to cancel a nonexistent token (the
    /// local-only session recorded `cancel: None`) and must still replace the slot.
    #[tokio::test]
    async fn begin_after_local_only_replaces_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let registrar =
            SessionRegistrar::for_test(CancellationToken::new(), dir.path().join("tenants.json"));

        registrar.begin_local_only("db-unbound".into()).await;
        let bound = registrar
            .begin("db-bound".into(), "tenant_bound".into())
            .await;

        assert!(!bound.is_cancelled());
        let active = registrar.active.lock().await;
        assert_eq!(active.as_ref().unwrap().db_id, "db-bound");
    }

    /// Serializes every test in this module that mutates the process-wide `HOME`
    /// env var (`cargo test` runs the whole crate in one process, so an unguarded
    /// mutation here would race any other test reading it concurrently — see this
    /// repo's own CLAUDE.md lesson on process-global test state).
    static HOME_ENV_LOCK: Mutex<()> = Mutex::const_new(());

    /// Regression: `sync_state_path` must be a pure function of its
    /// `state_root` argument, never of `$HOME`. Before the fix it ignored any
    /// caller-supplied root entirely and re-derived the path from `$HOME` itself,
    /// so every caller landed in the developer's real `~/.nodespace` regardless of
    /// what it thought it was passing.
    #[test]
    fn sync_state_path_is_a_pure_function_of_state_root_not_home() {
        let _lock = HOME_ENV_LOCK.blocking_lock();
        let prev_home = std::env::var("HOME").ok();
        // A HOME that cannot possibly be resolved into a valid path — if
        // `sync_state_path` ever consults it, the assertions below catch it either
        // as a wrong path or (in the sibling I/O test) as an outright failure.
        std::env::set_var("HOME", "/nonexistent-home-for-sync461-regression/nope");

        let root_a = PathBuf::from("/tmp/sync461-state-root-a");
        let root_b = PathBuf::from("/tmp/sync461-state-root-b");
        let path_a = sync_state_path(&root_a, "alice", "db1");
        let path_b = sync_state_path(&root_b, "alice", "db1");

        match prev_home {
            Some(v) => std::env::set_var("HOME", v),
            None => std::env::remove_var("HOME"),
        }

        assert_eq!(path_a, root_a.join("sync-state-alice-db1.json"));
        assert_eq!(path_b, root_b.join("sync-state-alice-db1.json"));
        assert_ne!(
            path_a, path_b,
            "different state_root must produce a different path — proves the root \
             is actually what determines the path, not a red herring next to a \
             hidden $HOME read"
        );
    }

    /// The tenant ledger is a pure function of the injected `state_root`, never of
    /// `$HOME`: an isolated run (`NODESPACE_HOME` -> `state_root`) must not create or
    /// rewrite the real user's ledger.
    #[tokio::test]
    async fn tenant_ledger_lives_under_the_injected_state_root_not_home() {
        let _lock = HOME_ENV_LOCK.lock().await;
        let prev_home = std::env::var("HOME").ok();
        let real_home = tempfile::tempdir().unwrap();
        std::env::set_var("HOME", real_home.path());

        let iso = tempfile::tempdir().unwrap();
        let state_root = iso.path().join("state-root");
        let ledger = load_tenant_ledger(&state_root, "alice").await;

        match prev_home {
            Some(v) => std::env::set_var("HOME", v),
            None => std::env::remove_var("HOME"),
        }

        ledger.unwrap();
        assert_eq!(
            persisted_tenants_path(&state_root, "alice"),
            state_root.join("persisted-tenants-alice.json")
        );
        assert!(
            state_root.is_dir(),
            "the ledger directory is created under state_root"
        );
        assert!(
            std::fs::read_dir(real_home.path())
                .unwrap()
                .next()
                .is_none(),
            "nothing may be created under the ambient $HOME"
        );
    }

    /// Regression, I/O level: `load_sync_state_for_db` — the function
    /// `CloudSyncSvc::activate` calls on every switch — must succeed and write
    /// entirely under the injected `state_root` even when `$HOME` points somewhere
    /// that does not exist and cannot be created. Before the fix this function
    /// resolved its path via `std::env::var("HOME")` directly: every `activate()`
    /// call in the test suite (every `bind_tenant` test exercises it) wrote a real
    /// `sync-state-*` file into the developer's own `~/.nodespace`, thousands of
    /// them, never cleaned up.
    #[tokio::test]
    async fn load_sync_state_for_db_never_touches_home_env_var() {
        let _lock = HOME_ENV_LOCK.lock().await;
        let prev_home = std::env::var("HOME").ok();
        std::env::set_var("HOME", "/nonexistent-home-for-sync461-regression/nope");

        let root_dir = tempfile::tempdir().unwrap();
        let state_root = root_dir.path().join("state-root");
        let db_dir = tempfile::tempdir().unwrap();
        let db_file = db_dir.path().join("db.sqlite");
        std::fs::write(&db_file, b"stand-in db file").unwrap();

        let result = load_sync_state_for_db(&state_root, "alice", "db-1", &db_file).await;

        match prev_home {
            Some(v) => std::env::set_var("HOME", v),
            None => std::env::remove_var("HOME"),
        }

        result.expect(
            "must succeed purely from the injected state_root, independent of $HOME \
             (a real $HOME read would fail here — the bogus path can't be created)",
        );
        assert!(
            state_root.join("sync-state-alice-db-1.json").exists(),
            "the sync-state file must land under the injected state_root"
        );
        assert!(
            !std::path::Path::new("/nonexistent-home-for-sync461-regression").exists(),
            "must never have attempted to create anything under the bogus $HOME"
        );
    }

    /// Switching between databases hands each its own live state, the same one on every
    /// lookup, and a switch back finds what the other database left unsaved untouched.
    #[tokio::test]
    async fn switching_databases_keeps_one_independent_live_state_per_database() {
        let root_dir = tempfile::tempdir().unwrap();
        let state_root = root_dir.path().join("state-root");
        let db_dir = tempfile::tempdir().unwrap();
        let (file_a, file_b) = (db_dir.path().join("a.db"), db_dir.path().join("b.db"));
        std::fs::write(&file_a, b"a").unwrap();
        std::fs::write(&file_b, b"b").unwrap();
        let boot =
            load_sync_state_for_db(&state_root, "alice", "boot", &db_dir.path().join("boot.db"))
                .await
                .unwrap();
        let states = SyncStates::new(
            state_root.clone(),
            "alice".into(),
            "boot".into(),
            boot.clone(),
        );

        let a1 = states.get("db-a", &file_a).await.unwrap();
        let b1 = states.get("db-b", &file_b).await.unwrap();
        assert!(!Arc::ptr_eq(&a1, &b1), "two databases never share a state");
        assert!(
            !Arc::ptr_eq(&a1, &boot),
            "a switched database is not the boot state"
        );
        assert!(Arc::ptr_eq(
            &states.get("boot", &file_a).await.unwrap(),
            &boot
        ));

        a1.lock().await.set_bound_person_id("person-a", "uid-a");
        assert_eq!(
            b1.lock().await.bound_person_id(),
            None,
            "B does not see A's bind"
        );

        // Back to A: the same live instance, with the unsaved bind still in it.
        let a2 = states.get("db-a", &file_a).await.unwrap();
        assert!(Arc::ptr_eq(&a1, &a2));
        assert_eq!(a2.lock().await.bound_person_id(), Some("person-a"));
    }

    /// An evicted database is loaded afresh from its file on the next lookup: what was
    /// saved is there, what was never saved is not.
    #[tokio::test]
    async fn an_evicted_database_state_is_reloaded_from_its_file() {
        let root_dir = tempfile::tempdir().unwrap();
        let state_root = root_dir.path().join("state-root");
        let db_dir = tempfile::tempdir().unwrap();
        let file = db_dir.path().join("a.db");
        std::fs::write(&file, b"a").unwrap();
        let boot =
            load_sync_state_for_db(&state_root, "alice", "boot", &db_dir.path().join("boot.db"))
                .await
                .unwrap();
        let states = SyncStates::new(state_root, "alice".into(), "boot".into(), boot);

        let live = states.get("db-a", &file).await.unwrap();
        {
            let mut st = live.lock().await;
            st.set_bound_person_id("person-a", "uid-a");
            st.save().unwrap();
            st.set_bound_person_id("person-unsaved", "uid-unsaved");
        }
        states.evict("db-a").await;

        let fresh = states.get("db-a", &file).await.unwrap();
        assert!(
            !Arc::ptr_eq(&live, &fresh),
            "eviction drops the cached instance"
        );
        assert_eq!(fresh.lock().await.bound_person_id(), Some("person-a"));
    }

    /// A database restored from a backup (or rebuilt) as a new file under the same sync
    /// state: the membership base the state kept is for the old one and must go.
    #[tokio::test]
    async fn a_database_file_replaced_under_the_same_state_loses_the_membership_base() {
        let root_dir = tempfile::tempdir().unwrap();
        let state_root = root_dir.path().join("state-root");
        let db_dir = tempfile::tempdir().unwrap();
        let db_file = db_dir.path().join("db.sqlite");
        std::fs::write(&db_file, b"the database").unwrap();

        let membership = nodespace_sync::push::postgrest::member_of_edge_id("coll-a", "note-1");
        let state = load_sync_state_for_db(&state_root, "alice", "db-1", &db_file)
            .await
            .unwrap();
        {
            let mut st = state.lock().await;
            st.record_edge_endpoints(&membership, "coll-a", "note-1");
            st.save().unwrap();
        }
        drop(state);

        // The same file again (a restart): the base is kept.
        let state = load_sync_state_for_db(&state_root, "alice", "db-1", &db_file)
            .await
            .unwrap();
        assert!(state.lock().await.edge_endpoints(&membership).is_some());
        drop(state);

        // A restore: a different file at the same path.
        std::thread::sleep(std::time::Duration::from_millis(20));
        let restored = db_dir.path().join("db.sqlite.restored");
        std::fs::write(&restored, b"the database, restored from a backup").unwrap();
        std::fs::rename(&restored, &db_file).unwrap();
        let state = load_sync_state_for_db(&state_root, "alice", "db-1", &db_file)
            .await
            .unwrap();
        assert!(
            state.lock().await.edge_endpoints(&membership).is_none(),
            "the base of the old file must not be judged against the restored one"
        );
    }

    /// The orchestrator's local conflict journal must have the same property as the
    /// sync-state path: its location is a pure function of the injected state root and
    /// never reads `$HOME`.
    #[test]
    fn conflict_journal_path_never_touches_home_env_var() {
        let _lock = HOME_ENV_LOCK.blocking_lock();
        let prev_home = std::env::var("HOME").ok();
        std::env::set_var("HOME", "/nonexistent-home-for-sync461-regression/nope");

        let root_a = PathBuf::from("/tmp/sync461-recovery-root-a");
        let root_b = PathBuf::from("/tmp/sync461-recovery-root-b");
        let path_a = nodespace_sync::conflict_journal::ConflictJournal::path_for(&root_a, "alice");
        let path_b = nodespace_sync::conflict_journal::ConflictJournal::path_for(&root_b, "alice");

        match prev_home {
            Some(v) => std::env::set_var("HOME", v),
            None => std::env::remove_var("HOME"),
        }

        assert_eq!(path_a, root_a.join("conflict-journal-alice.jsonl"));
        assert_eq!(path_b, root_b.join("conflict-journal-alice.jsonl"));
        assert_ne!(path_a, path_b);
    }

    #[test]
    fn a_failed_keychain_save_warns_once_per_process_then_stays_quiet() {
        let warned = std::sync::atomic::AtomicBool::new(false);
        let error = anyhow::anyhow!("no keychain").context("write keychain secret");
        assert!(
            report_session_save_failure(&warned, &error),
            "first failure warns"
        );
        assert!(
            !report_session_save_failure(&warned, &error),
            "later failures are debug"
        );
        assert!(!report_session_save_failure(&warned, &error));
    }

    #[test]
    fn the_keychain_warning_names_the_cause_and_the_consequence() {
        let error = anyhow::anyhow!("no keychain").context("write keychain secret");
        let message = session_save_failure_message(&error);
        assert!(
            message.contains("write keychain secret: no keychain"),
            "{message}"
        );
        assert!(
            message.contains("sign in again after the daemon restarts"),
            "{message}"
        );
        assert!(message.contains("SSH"), "{message}");
    }

    /// Log lines captured from the thread running the test.
    #[derive(Clone, Default)]
    pub(crate) struct Captured(pub(crate) std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for Captured {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Captured {
        type Writer = Captured;
        fn make_writer(&'a self) -> Captured {
            self.clone()
        }
    }

    /// SQLite can be configured for libsql only before anything else initialises it, and
    /// opening a state file does that first when it runs first in the process, which makes
    /// the tests that open a local database through libsql panic. A test that opens a
    /// state file calls this first.
    pub(crate) fn libsql_first() {
        static OPENED: std::sync::Once = std::sync::Once::new();
        OPENED.call_once(|| {
            std::thread::spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .build()
                    .unwrap()
                    .block_on(async {
                        libsql::Builder::new_local(":memory:")
                            .build()
                            .await
                            .unwrap();
                    });
            })
            .join()
            .unwrap();
        });
    }

    fn state_with_two_removals() -> (tempfile::TempDir, Mutex<SyncStateManager>) {
        libsql_first();
        let dir = tempfile::tempdir().unwrap();
        let mut st = SyncStateManager::load(dir.path().join("state.json")).unwrap();
        st.mark_pending_delete("a");
        st.mark_pending_delete("b");
        (dir, Mutex::new(st))
    }

    const REFUSAL: &str = r#"the cloud refused the preference (HTTP 401): {"code":"PGRST303","message":"JWT expired"}"#;

    /// A device whose access token expired: the status says so, what happens next and the
    /// queued removals; the log has one line when the expiry starts and one when it ends,
    /// with how long it lasted, however many requests were refused in between; a different
    /// error is not taken for it; recovery resets it so a later expiry is logged again.
    #[tokio::test]
    async fn an_expired_sign_in_is_in_the_status_and_logged_once_each_way() {
        let log = Captured::default();
        let _guard = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_writer(log.clone())
                .with_ansi(false)
                .finish(),
        );
        let (_dir, state) = state_with_two_removals();

        for _ in 0..50 {
            assert!(note_if_jwt_expired(&state, REFUSAL).await);
        }
        assert!(
            !note_if_jwt_expired(&state, "HTTP 503: unavailable").await,
            "another error is left for the caller to log"
        );
        let notice = state.lock().await.status_notice().unwrap();
        assert!(notice.contains("sign-in has expired"), "{notice}");
        assert!(notice.contains("not been refreshed yet"), "{notice}");
        assert!(notice.contains("2 delete(s) and removal(s)"), "{notice}");

        note_sign_in_expiry_ended(&state, ExpiryEnd::Refreshed).await;
        note_sign_in_expiry_ended(&state, ExpiryEnd::Refreshed).await;
        assert!(state.lock().await.status_notice().is_none());
        assert!(
            note_if_jwt_expired(&state, REFUSAL).await,
            "a later expiry starts again"
        );

        let text = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
        let started = text.matches("sign-in expired: the cloud refused").count();
        let ended = text.matches("sign-in expiry ended").count();
        assert_eq!((started, ended), (2, 1), "{text}");
        assert!(text.contains("lasted_secs=0"), "{text}");
        assert!(text.contains("how=Refreshed"), "{text}");
        // The process-wide repeat counter must not stay open for other tests.
        nodespace_sync::auth::end_signed_out_refusals();
    }

    /// Expired, the refresh token gone: the status asks for a new sign-in and the log says so
    /// once; signing in again ends the expiry with exactly one end line and clears the status.
    #[tokio::test]
    async fn signing_in_again_ends_an_expiry_that_needed_the_person() {
        let log = Captured::default();
        let _guard = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_writer(log.clone())
                .with_ansi(false)
                .finish(),
        );
        let (_dir, state) = state_with_two_removals();
        note_if_jwt_expired(&state, REFUSAL).await;
        note_sign_in_needs_person(&state).await;
        note_sign_in_needs_person(&state).await;
        let notice = state.lock().await.status_notice().unwrap();
        assert!(notice.contains("Sign in again"), "{notice}");
        assert!(!notice.contains("refreshing"), "{notice}");

        note_sign_in_expiry_ended(&state, ExpiryEnd::SignedInAgain).await;
        assert!(state.lock().await.status_notice().is_none());
        note_sign_in_expiry_ended(&state, ExpiryEnd::SignedInAgain).await;

        let text = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
        assert_eq!(text.matches("must sign in again").count(), 1, "{text}");
        assert_eq!(text.matches("sign-in expiry ended").count(), 1, "{text}");
        assert!(text.contains("how=SignedInAgain"), "{text}");
    }

    /// Signing out ends a recorded expiry; with none recorded nothing is logged.
    #[tokio::test]
    async fn signing_out_ends_a_recorded_expiry() {
        let log = Captured::default();
        let _guard = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_writer(log.clone())
                .with_ansi(false)
                .finish(),
        );
        let (_dir, state) = state_with_two_removals();
        note_sign_in_expiry_ended(&state, ExpiryEnd::SignedOut).await;
        note_if_jwt_expired(&state, REFUSAL).await;
        note_sign_in_expiry_ended(&state, ExpiryEnd::SignedOut).await;
        assert!(state.lock().await.status_notice().is_none());
        let text = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
        assert_eq!(text.matches("sign-in expiry ended").count(), 1, "{text}");
        assert!(text.contains("how=SignedOut"), "{text}");
    }

    /// Replies from the cloud may be compressed: the client asks for gzip and brotli,
    /// decodes both, and still reads a reply that arrives uncompressed.
    mod compressed_replies {
        use std::io::Write;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        const BODY: &str = r#"[{"id":"n1","content":"hello"},{"id":"n2","content":"world"}]"#;

        fn gzip(raw: &[u8]) -> Vec<u8> {
            let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            enc.write_all(raw).unwrap();
            enc.finish().unwrap()
        }

        fn brotli(raw: &[u8]) -> Vec<u8> {
            let mut out = Vec::new();
            {
                let mut enc = ::brotli::CompressorWriter::new(&mut out, 4096, 5, 22);
                enc.write_all(raw).unwrap();
            }
            out
        }

        /// Answers one request with the given content encoding (or none) and body.
        /// Returns its URL and the request head it saw.
        async fn serve(
            encoding: Option<&'static str>,
            body: Vec<u8>,
        ) -> (String, tokio::sync::oneshot::Receiver<String>) {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let (tx, rx) = tokio::sync::oneshot::channel();
            tokio::spawn(async move {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 8192];
                let n = sock.read(&mut buf).await.unwrap();
                let _ = tx.send(String::from_utf8_lossy(&buf[..n]).to_string());
                let enc = encoding
                    .map(|e| format!("Content-Encoding: {e}\r\n"))
                    .unwrap_or_default();
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n{enc}Content-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                sock.write_all(head.as_bytes()).await.unwrap();
                sock.write_all(&body).await.unwrap();
                let _ = sock.shutdown().await;
            });
            (format!("http://{addr}"), rx)
        }

        async fn read_reply(encoding: Option<&'static str>, body: Vec<u8>) -> (String, String) {
            let (url, head) = serve(encoding, body).await;
            let http = super::super::bounded_http_client().unwrap();
            let text = http.get(&url).send().await.unwrap().text().await.unwrap();
            (text, head.await.unwrap().to_ascii_lowercase())
        }

        #[tokio::test]
        async fn the_client_asks_for_gzip_and_brotli_and_reads_a_gzip_reply() {
            let (text, head) = read_reply(Some("gzip"), gzip(BODY.as_bytes())).await;
            assert_eq!(text, BODY);
            let line = head
                .lines()
                .find(|l| l.starts_with("accept-encoding"))
                .unwrap_or("");
            assert!(line.contains("gzip") && line.contains("br"), "{head}");
        }

        #[tokio::test]
        async fn a_brotli_reply_is_read() {
            let (text, _) = read_reply(Some("br"), brotli(BODY.as_bytes())).await;
            assert_eq!(text, BODY);
        }

        #[tokio::test]
        async fn an_uncompressed_reply_is_still_read() {
            let (text, _) = read_reply(None, BODY.as_bytes().to_vec()).await;
            assert_eq!(text, BODY);
        }
    }
}
