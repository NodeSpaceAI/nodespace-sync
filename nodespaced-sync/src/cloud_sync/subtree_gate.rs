//! Sync implementation of core's pre-delete subtree access gate (ADR-041).
//!
//! Core hard-deletes a `has_child` subtree unconditionally and asks an injected gate whether
//! the actor may *read* every descendant first. Community installs have no access-control
//! concept, so core's default gate always allows; a synced Sync daemon answers from the tenant's
//! own access predicate instead, by asking the cloud to count the nodes under the target the
//! caller cannot read.
//!
//! The tenant schema exposes `subtree_inaccessible_count(p_root text) -> integer`
//! (SECURITY DEFINER, STABLE). It takes ONLY the root: the server walks the `has_child` subtree
//! itself and returns how many live descendants the caller cannot read, raising SQLSTATE `42501`
//! when even the root is unreadable. Handing it a client-supplied id list would turn it into a
//! count-fishing primitive (probe arbitrary ids, read back how many are hidden), so the walk
//! stays server-side.
//!
//! **This gate is advisory.** The authority over what a peer may delete is the tenant's RLS
//! policy set, applied when the delete is pushed. The gate exists only to surface the refusal
//! *before* a local delete the cloud would reject — so every failure to reach an answer
//! (transport error, an error that is not the RPC's own refusal, unparseable body, no usable
//! session) allows the delete rather than blocking the user's local edit on cloud reachability.
//! Only two outcomes deny: a positive count, and the RPC's own "cannot read the root" raise.
//!
//! **One caller is exempt: the membership-reconcile lost-collection wipe.** `reconnect`'s
//! `drop_collection_subtree` deletes a collection's local subtree only after an authoritative
//! membership diff has already determined the caller lost access to it. Asking this same gate
//! about those very nodes is not a meaningful second opinion — the tenant's answer is *certain*
//! to be the RPC's own refusal, because access loss is why the wipe is running at all. Denying
//! on it doesn't protect anything: it just leaves the revoked subtree on disk forever, since
//! every retry re-derives the same certain refusal, and the user cannot manually clear it either
//! because the identical gate denies their UI delete too. `bypass_for_reconcile_wipe`
//! scopes an exemption, via a task-local, to exactly that one call site — every other caller
//! (including a user-initiated delete of the same node, run outside the scope) is still gated
//! normally.

use std::time::Duration;

use async_trait::async_trait;
use nodespace_core::services::node_service::access_gate::{
    SubtreeAccessDecision, SubtreeAccessGate,
};
use nodespace_sync::chat_policy::{ChatGate, Subject};
use nodespace_sync::pull::membership::call_membership_rpc;
use nodespace_sync::push::postgrest::ACCESS_REFUSED_HINT;
use std::sync::Arc;
use tracing::{debug, warn};

use super::{ActiveSchema, SyncConfig};
use crate::auth::TokenStore;

/// Tenant RPC that counts the live descendants of a subtree the caller cannot read.
const INACCESSIBLE_COUNT_RPC: &str = "subtree_inaccessible_count";

/// PostgREST surfaces this SQLSTATE (`insufficient_privilege`) when the caller cannot read the
/// subtree root itself — the RPC raises rather than returning a count. Postgres raises the same
/// SQLSTATE for missing privileges generally, so the RPC's refusal also carries the tenant
/// database's access-refusal marker ([`ACCESS_REFUSED_HINT`]) in the error's `hint`. The pair
/// separates "you may not read this subtree" from a generic insufficient_privilege — a missing
/// EXECUTE grant or no USAGE on the schema (`permission denied for schema …`), which carries no
/// marker and must fail open. The message text is not read.
///
/// An actor with no identity row in this tenant does not raise it: the tenant schema raises
/// [`SQLSTATE_UNBOUND_IDENTITY`] for that case, handled below as an unanswerable check rather
/// than a refusal.
const SQLSTATE_INSUFFICIENT_PRIVILEGE: &str = "42501";

/// The tenant raises this (`invalid_authorization_specification`) when the caller has no bound
/// identity in this tenant at all — distinct from being refused a subtree they may not read.
///
/// It allows, because it means the check could not be answered rather than that the answer was
/// no. The window is not necessarily brief: the daemon holds a live JWT well before its identity
/// bind runs, that bind has several early-return failure paths, and it short-circuits on cached
/// local state without re-verifying the server row, so a tenant re-provision can leave a caller
/// unbound indefinitely. Denying here would block legitimate local deletes for that whole time.
const SQLSTATE_UNBOUND_IDENTITY: &str = "28000";

/// Budget for the readability probe. A delete is interactive, so a stalled tenant must fail open
/// promptly instead of freezing the UI behind the default (much longer) client timeout.
const CHECK_TIMEOUT: Duration = Duration::from_secs(10);

/// Budget for the remaining checks of a cascade after one could not reach the tenant.
const CASCADE_RETRY_TIMEOUT: Duration = Duration::from_secs(1);

tokio::task_local! {
    /// Set only for the duration of the membership-reconcile lost-collection wipe's own
    /// delete calls (see [`SyncSubtreeAccessGate::bypass_for_reconcile_wipe`]). Every gate
    /// instance reads the same task-local, so the exemption is keyed to the *call*, not to
    /// which database's gate happens to be answering it.
    static RECONCILE_WIPE_IN_PROGRESS: ();

    /// Set for the duration of a node-by-node cascade (see
    /// [`SyncSubtreeAccessGate::bounded_cascade`]). The first check in the scope that cannot
    /// reach the tenant sets it; later checks still ask, but with a short timeout, so a
    /// stalled tenant costs one full timeout plus a second per node, and a refusal that
    /// arrives later is still honoured.
    static CASCADE_TENANT_UNREACHABLE: std::sync::Arc<std::sync::atomic::AtomicBool>;
}

/// Where the access gate gets the AI-chat policy of the database it guards.
///
/// The gate is built when a database is opened, before any sign-in, and core hands it ids
/// only, so it cannot hold a [`ChatGate`] itself: the setting lives in the database's sync
/// state and the classification needs its local store. It asks for them at check time.
/// `None` means the policy could not be obtained, which the gate treats as "might be a chat".
#[async_trait]
pub trait ChatGateSource: Send + Sync {
    async fn chat_gate(&self, db_id: &str) -> Option<ChatGate>;
}

/// The daemon's [`ChatGateSource`]: the boot database's live setting cell and local store,
/// and for any other database a gate over its local store with the setting unread, so a
/// chat there is never named (chat sync is off, fail-closed, unless proven otherwise).
pub struct DaemonChatGates {
    pub default_db_id: String,
    pub default_node_service: Arc<nodespace_core::services::node_service::NodeService>,
    pub default_sync_state: Arc<tokio::sync::Mutex<nodespace_sync::state::SyncStateManager>>,
    pub manager: Arc<nodespace_daemon::DatabaseManager>,
}

#[async_trait]
impl ChatGateSource for DaemonChatGates {
    async fn chat_gate(&self, db_id: &str) -> Option<ChatGate> {
        if db_id == self.default_db_id {
            let setting = self.default_sync_state.lock().await.chat_sync_setting();
            return Some(ChatGate::new(setting, self.default_node_service.clone()));
        }
        let id = self.manager.resolve_database_id(Some(db_id)).await.ok()?;
        let ns = self
            .manager
            .get_or_open(&id)
            .await
            .ok()?
            .node_service_grpc
            .node_service();
        Some(ChatGate::new(
            nodespace_sync::chat_policy::ChatSyncSetting::unknown(),
            ns,
        ))
    }
}

/// Answers core's pre-delete readability question from the bound cloud tenant.
///
/// Resolves the acting JWT from the shared [`TokenStore`], exactly the way the service's
/// membership RPCs do. The tenant schema, however, is resolved *for the database this gate
/// guards* rather than for whichever session is live: under ADR-053 single-active sync, a
/// session on another database names a tenant that has never seen these ids, so its answer
/// would be meaningless rather than authoritative — an id it does not know takes the
/// open-by-default branch and reports nothing hidden. A meaningless answer is not worth acting
/// on in either direction, so the gate skips (allows) instead of asking.
///
/// **Coverage:** one gate guards one database, and every database gets one. The boot database is
/// gated at startup; each further database is gated as it is opened, via the factory core calls
/// from its open path. Each instance carries its own `guarded_db_id` — a shared instance would be
/// worse than none, since `set_subtree_access_gate` ignores a second call and the first
/// database's identity would then answer for all of them.
pub struct SyncSubtreeAccessGate {
    /// PostgREST endpoint + publishable key. Deliberately not the whole `SyncConfig`: the gate
    /// has no use for the session credentials it also carries.
    base_url: String,
    anon_key: String,
    token_store: TokenStore,
    active_schema: ActiveSchema,
    /// The database whose `NodeService` this gate guards. The check is only
    /// meaningful against that database's own tenant, so the schema is resolved
    /// for this id rather than for whichever session happens to be live.
    guarded_db_id: String,
    /// The AI-chat policy of the guarded database (ADR-085 section 3).
    chats: Arc<dyn ChatGateSource>,
    http: reqwest::Client,
    /// Used for the rest of a cascade once one check could not reach the tenant.
    http_after_failure: reqwest::Client,
}

impl SyncSubtreeAccessGate {
    /// Build a gate over the daemon's Sync config, its live token store, and the active-schema
    /// resolver. Fails only if the HTTP client cannot be constructed, which would break every
    /// other cloud call too.
    pub fn new(
        config: &SyncConfig,
        token_store: TokenStore,
        active_schema: ActiveSchema,
        guarded_db_id: String,
        chats: Arc<dyn ChatGateSource>,
    ) -> anyhow::Result<Self> {
        let http = nodespace_sync::device_registry::workspace_client_builder()
            .timeout(CHECK_TIMEOUT)
            .build()?;
        let http_after_failure = nodespace_sync::device_registry::workspace_client_builder()
            .timeout(CASCADE_RETRY_TIMEOUT)
            .build()?;
        Ok(Self {
            base_url: config.base_url.clone(),
            anon_key: config.anon_key.clone(),
            token_store,
            active_schema,
            guarded_db_id,
            chats,
            http,
            http_after_failure,
        })
    }

    /// Run `f` — an async subtree delete — with every gate's check bypassed for its duration.
    ///
    /// The exemption lives in a task-local, so it covers exactly `f`'s own call tree on the
    /// current task (`f` itself and whatever it `.await`s directly) and nothing else: a
    /// concurrent user-initiated delete running on any other task is unaffected, and the same
    /// delete run again outside this scope is gated normally. This is the sole sanctioned
    /// bypass of the subtree access gate — reserved for `reconnect::drop_collection_subtree`'s
    /// membership-reconcile lost-collection wipe. Do not reach for it elsewhere: the
    /// gate is meant to keep protecting every other caller unchanged.
    pub async fn bypass_for_reconcile_wipe<F, Fut, T>(f: F) -> T
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = T>,
    {
        RECONCILE_WIPE_IN_PROGRESS.scope((), f()).await
    }

    /// Run `f` — a cascade that deletes a subtree one node at a time, each delete asking the
    /// gate — so that the cost of an unreachable tenant is bounded.
    ///
    /// The gate fails open when it cannot reach the tenant, but each check waits out its own
    /// [`CHECK_TIMEOUT`] first; a large subtree on a stalled tenant would otherwise cost that
    /// timeout once per node. Within this scope the first unreachable answer is remembered and
    /// the remaining checks wait only [`CASCADE_RETRY_TIMEOUT`]. They still ask, so real
    /// answers, refusals included, stay effective.
    pub async fn bounded_cascade<F, Fut, T>(f: F) -> T
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = T>,
    {
        CASCADE_TENANT_UNREACHABLE
            .scope(Default::default(), f())
            .await
    }
}

#[async_trait]
impl SubtreeAccessGate for SyncSubtreeAccessGate {
    async fn check_subtree_access(&self, node_ids: &[String]) -> SubtreeAccessDecision {
        // The membership-reconcile lost-collection wipe is exempt (see module docs and
        // `bypass_for_reconcile_wipe`): its caller already holds an authoritative
        // access-loss signal, so asking the tenant again would only ever reproduce the
        // refusal that signal predicts — denying here would leave the revoked subtree
        // stranded on disk forever instead of actually being cleaned up.
        if RECONCILE_WIPE_IN_PROGRESS.try_with(|_| ()).is_ok() {
            debug!(
                "subtree access gate: bypassed for the membership-reconcile lost-collection wipe"
            );
            return SubtreeAccessDecision::Allowed;
        }

        // Core passes the target first, then every descendant. The RPC walks the subtree
        // server-side, so only the root travels.
        let Some(root) = node_ids.first() else {
            return SubtreeAccessDecision::Allowed;
        };
        // A chat never leaves the device while chat sync is off or unreadable, and not even
        // its id (ADR-085 section 3): the root is the one id this check sends, so a root
        // that is a chat, sits under one, or cannot be classified is allowed here without
        // any request. With chat sync on, a chat is named only when the writer would send
        // it (created here, private collection known). Descendants never travel, so a
        // chat below an ordinary root needs no handling.
        match self.chats.chat_gate(&self.guarded_db_id).await {
            Some(chats) => {
                if !chats.permits(Subject::Id(root)).await {
                    // The whole subtree goes with the root. Pin every id as a chat now,
                    // while the ancestry is still readable: once the cascade has run the
                    // descendants are gone from the store, and their delete events would
                    // otherwise classify as ordinary nodes and be pushed by id.
                    for id in node_ids {
                        chats.note_chat(id);
                    }
                    debug!(
                        "subtree access gate: not asking the tenant about an AI chat (or a node that cannot be classified)"
                    );
                    return SubtreeAccessDecision::Allowed;
                }
            }
            None => {
                warn!(
                    "subtree access gate: the AI-chat policy of the guarded database could not be obtained — allowing the delete without asking the tenant"
                );
                return SubtreeAccessDecision::Allowed;
            }
        }
        // No usable Sync session (community path, signed out, or not yet signed in): there is no
        // actor to evaluate the tenant predicate against, so behave like core's default gate.
        //
        // The empty-string check is load-bearing, not defensive: the boot-resume path seeds a
        // token entry holding only a refresh token until the first refresh lands, so `current()`
        // is `Some` with an empty access token. Sending that as `Bearer ` authenticates as anon,
        // which has no USAGE on the tenant schema — a privilege error we would otherwise read as
        // a refusal and use to block a legitimate delete.
        let Some(jwt) = self
            .token_store
            .current()
            .await
            .map(|t| t.access_token)
            .filter(|t| !t.is_empty())
        else {
            return SubtreeAccessDecision::Allowed;
        };
        // Only ask the tenant that actually owns this database's nodes. A session on a
        // different database names a tenant that has never seen these ids, so its answer says
        // nothing about them (an unknown id takes the open-by-default branch and reports
        // nothing hidden). Unanswerable means skip, not deny: this gate is advisory and the
        // owning tenant's RLS still enforces on push.
        let Some(schema) = self.active_schema.resolve_for_db(&self.guarded_db_id).await else {
            debug!(
                "subtree access gate: no tenant resolvable for the guarded database — allowing the delete (tenant RLS still enforces on push)"
            );
            return SubtreeAccessDecision::Allowed;
        };

        // Before this change an unreachable tenant already allowed per node, each waiting out
        // the full timeout. After one unreachable answer in a cascade the remaining checks
        // still ask (a refusal stays effective) but only wait `CASCADE_RETRY_TIMEOUT`.
        let http = if CASCADE_TENANT_UNREACHABLE
            .try_with(|u| u.load(std::sync::atomic::Ordering::SeqCst))
            .unwrap_or(false)
        {
            &self.http_after_failure
        } else {
            &self.http
        };
        let args = serde_json::json!({ "p_root": root });
        let (status, body) = match call_membership_rpc(
            http,
            &self.base_url,
            &self.anon_key,
            &schema,
            &jwt,
            INACCESSIBLE_COUNT_RPC,
            &args,
        )
        .await
        {
            Ok(result) => result,
            Err(e) => {
                // Fail open: the tenant's RLS still refuses the push, so an unreachable cloud
                // must not hold the user's local delete hostage.
                warn!(error = %e, "subtree access gate: could not reach the tenant — allowing the delete (tenant RLS still enforces on push)");
                let _ = CASCADE_TENANT_UNREACHABLE.try_with(|unreachable| {
                    unreachable.store(true, std::sync::atomic::Ordering::SeqCst)
                });
                return SubtreeAccessDecision::Allowed;
            }
        };

        if (200..300).contains(&status) {
            return match parse_scalar_count(&body) {
                Some(0) => SubtreeAccessDecision::Allowed,
                Some(inaccessible_count) => SubtreeAccessDecision::Denied { inaccessible_count },
                None => {
                    // Never echo the body — it can carry node ids/content.
                    warn!(
                        "subtree access gate: could not read a count from the tenant response — allowing the delete (tenant RLS still enforces on push)"
                    );
                    SubtreeAccessDecision::Allowed
                }
            };
        }

        // PostgREST error shape: `{"code":"<SQLSTATE>","message":"...", ...}`.
        let err = serde_json::from_str::<serde_json::Value>(&body).ok();
        let field = |name: &str| {
            err.as_ref()
                .and_then(|v| v.get(name).and_then(|c| c.as_str()).map(str::to_string))
                .unwrap_or_default()
        };
        let code = field("code");
        // `42501` alone is too coarse to refuse on: Postgres raises insufficient_privilege
        // whenever the role lacks EXECUTE/USAGE, which says nothing about this subtree. Refuse
        // only on the RPC's own raise, identified by the access-refusal marker in its hint; a generic privilege error is a
        // failure to get an answer, which allows (the tenant's RLS still enforces on push).
        //
        // Checked before the refusal so the two cannot be confused: an unbound caller is not a
        // refused one, and treating it as refused would block legitimate local deletes for the
        // whole identity-bind window.
        if code == SQLSTATE_UNBOUND_IDENTITY {
            debug!(
                "subtree access gate: no bound identity in this tenant — allowing the delete (tenant RLS still enforces on push)"
            );
            return SubtreeAccessDecision::Allowed;
        }
        if code == SQLSTATE_INSUFFICIENT_PRIVILEGE && field("hint") == ACCESS_REFUSED_HINT {
            // The root itself is unreadable, so nothing under it is either — the whole set the
            // caller asked to delete is inaccessible. `inaccessible_count` is the only detail
            // that leaves this boundary; no ids or names accompany it.
            return SubtreeAccessDecision::Denied {
                inaccessible_count: node_ids.len() as u64,
            };
        }
        warn!(
            %status,
            %code,
            "subtree access gate: tenant check failed — allowing the delete (tenant RLS still enforces on push)"
        );
        SubtreeAccessDecision::Allowed
    }
}

/// Read the count out of a scalar-returning RPC's body.
///
/// PostgREST renders a scalar return as a bare JSON number (`3`); tolerate surrounding
/// whitespace and a quoted rendering (`"3"`) so a serialization detail cannot flip the gate.
/// Anything else — an object, an array, a negative — is unreadable and left to the caller's
/// fail-open path.
fn parse_scalar_count(body: &str) -> Option<u64> {
    body.trim().trim_matches('"').trim().parse::<u64>().ok()
}

/// Test doubles for [`SyncSubtreeAccessGate`], shared with `reconnect`'s integration tests for
/// the membership-reconcile-wipe bypass (`bypass_for_reconcile_wipe`) — a real gate
/// pointed at a mock PostgREST is the only way those tests exercise the actual code path
/// `NodeService::delete_node` calls in production, rather than a hand-rolled trait double.
#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    use crate::auth::TokenEntry;
    use chrono::{Duration as ChronoDuration, Utc};
    use std::net::SocketAddr;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::sync::oneshot;

    /// One-shot mock PostgREST: accepts a single connection, captures the raw request, and
    /// replies with `response`. Returns the bound address and a receiver for the request text.
    pub(crate) async fn mock_postgrest(
        response: String,
    ) -> (SocketAddr, oneshot::Receiver<String>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (req_tx, req_rx) = oneshot::channel::<String>();
        tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                // Read until the whole request is in hand: the kernel may deliver headers and
                // body in separate reads, and the body is what the wire-contract test asserts.
                let mut req = Vec::new();
                let mut buf = vec![0u8; 4096];
                loop {
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    req.extend_from_slice(&buf[..n]);
                    let text = String::from_utf8_lossy(&req);
                    // Headers complete, and the declared body length has arrived.
                    if let Some((head, body)) = text.split_once("\r\n\r\n") {
                        let want = head
                            .lines()
                            .find_map(|l| {
                                l.strip_prefix("content-length: ")
                                    .or_else(|| l.strip_prefix("Content-Length: "))
                            })
                            .and_then(|v| v.trim().parse::<usize>().ok())
                            .unwrap_or(0);
                        if body.len() >= want {
                            break;
                        }
                    }
                }
                let _ = sock.write_all(response.as_bytes()).await;
                let _ = req_tx.send(String::from_utf8_lossy(&req).into_owned());
            }
        });
        (addr, req_rx)
    }

    /// An HTTP response with `body` under `status` (e.g. `"200 OK"`).
    pub(crate) fn http_response(status: &str, body: &str) -> String {
        format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
    }

    /// A chat source over a fixed gate (`None`: the policy cannot be obtained).
    pub(crate) struct FixedChats(pub(crate) Option<ChatGate>);

    #[async_trait]
    impl ChatGateSource for FixedChats {
        async fn chat_gate(&self, _db_id: &str) -> Option<ChatGate> {
            self.0.clone()
        }
    }

    /// A source whose gate judges by type only: every id of these tests is an ordinary node.
    pub(crate) fn ordinary_nodes() -> Arc<dyn ChatGateSource> {
        Arc::new(FixedChats(Some(ChatGate::by_type_only())))
    }

    pub(crate) fn test_config(base_url: String) -> SyncConfig {
        SyncConfig {
            base_url,
            anon_key: "anon".into(),
            schema: "tenant_demo".into(),
            collection: "c0000000-0000-0000-0000-000000000001".into(),
            user_id: "alice".into(),
            worker_host: String::new(),
            #[cfg(debug_assertions)]
            access_token: String::new(),
        }
    }

    /// A gate pointed at `base_url` with a live session token, guarding `db-default`.
    pub(crate) async fn signed_in_gate(base_url: String) -> SyncSubtreeAccessGate {
        let token_store = TokenStore::new();
        token_store
            .set(TokenEntry {
                access_token: "jwt-abc".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;
        SyncSubtreeAccessGate::new(
            &test_config(base_url),
            token_store,
            ActiveSchema::for_test("tenant_demo".into()),
            "db-default".into(),
            ordinary_nodes(),
        )
        .unwrap()
    }

    /// A signed-in gate guarding `db-default` while `active_schema` reflects whatever
    /// session the caller sets up — used to exercise the cross-database cases.
    pub(crate) async fn signed_in_gate_with_schema(
        base_url: String,
        active_schema: ActiveSchema,
    ) -> SyncSubtreeAccessGate {
        let token_store = TokenStore::new();
        token_store
            .set(TokenEntry {
                access_token: "jwt-abc".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;
        SyncSubtreeAccessGate::new(
            &test_config(base_url),
            token_store,
            active_schema,
            "db-default".into(),
            ordinary_nodes(),
        )
        .unwrap()
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::*;
    use super::*;
    use crate::auth::TokenEntry;
    use chrono::Utc;

    fn ids(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    /// ADR-053 single-active sync: when a *different* database holds the live session, its
    /// tenant has never seen these ids, so whatever it answers says nothing about them. The
    /// gate must skip the check entirely rather than act on a meaningless answer. The mock is
    /// armed with the RPC's own refusal, so a stray call would flip the decision to Denied.
    #[tokio::test]
    async fn another_database_active_allows_without_calling_out() {
        let body = r#"{"code":"42501","message":"cannot delete a node you cannot access","hint":"access_refused"}"#;
        let (addr, mut req_rx) = mock_postgrest(http_response("403 Forbidden", body)).await;
        let gate = signed_in_gate_with_schema(
            format!("http://{addr}"),
            ActiveSchema::for_test_with_session("db-other", "tenant_other", "tenant_demo".into()),
        )
        .await;

        let decision = gate.check_subtree_access(&ids(&["root", "kid-1"])).await;
        assert_eq!(decision, SubtreeAccessDecision::Allowed);
        assert!(
            req_rx.try_recv().is_err(),
            "a session on another database must not be asked about this database's nodes"
        );
    }

    /// The boot-resume path seeds a token entry carrying only a refresh token, so `current()`
    /// is `Some` with an EMPTY access token until the first refresh lands. Sending that as
    /// `Bearer ` authenticates as anon, which has no USAGE on the tenant schema — a privilege
    /// error that would otherwise read as a refusal and block every delete during the window
    /// (which a flaky refresh can hold open across backoff). No usable token means no actor,
    /// so the gate must allow *without* calling out — the `try_recv` assertion is what proves
    /// the skip.
    #[tokio::test]
    async fn empty_access_token_allows_without_calling_out() {
        let body = r#"{"code":"42501","message":"permission denied for schema tenant_demo"}"#;
        let (addr, mut req_rx) = mock_postgrest(http_response("403 Forbidden", body)).await;
        let token_store = TokenStore::new();
        token_store
            .set(TokenEntry {
                access_token: String::new(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now(),
            })
            .await;
        let gate = SyncSubtreeAccessGate::new(
            &test_config(format!("http://{addr}")),
            token_store,
            ActiveSchema::for_test("tenant_demo".into()),
            "db-default".into(),
            ordinary_nodes(),
        )
        .unwrap();

        let decision = gate.check_subtree_access(&ids(&["root", "kid-1"])).await;
        assert_eq!(decision, SubtreeAccessDecision::Allowed);
        assert!(
            req_rx.try_recv().is_err(),
            "a session with no usable access token must not call the tenant"
        );
    }

    /// `42501` is raised for missing privileges generally (no EXECUTE/USAGE), which says nothing
    /// about this subtree. Only the RPC's own refusal message may deny; a generic privilege error
    /// fails open.
    #[tokio::test]
    async fn insufficient_privilege_that_is_not_the_rpc_refusal_allows() {
        let body = r#"{"code":"42501","message":"permission denied for schema tenant_demo"}"#;
        let (addr, _rx) = mock_postgrest(http_response("403 Forbidden", body)).await;
        let gate = signed_in_gate(format!("http://{addr}")).await;

        let decision = gate.check_subtree_access(&ids(&["root", "kid-1"])).await;
        assert_eq!(decision, SubtreeAccessDecision::Allowed);
    }

    /// A caller with no identity row in this tenant is not a refused caller.
    ///
    /// Before the tenant schema raised a distinct SQLSTATE for it, this case produced the
    /// refusal message and denied — so a delete attempted during the identity-bind window
    /// was rejected with a misleading "N items are not visible to you". It allows now: the
    /// check could not be answered, and the tenant's RLS still enforces on push.
    #[tokio::test]
    async fn unbound_identity_allows_rather_than_denying() {
        let body = r#"{"code":"28000","message":"no bound identity in this tenant"}"#;
        let (addr, _rx) = mock_postgrest(http_response("403 Forbidden", body)).await;
        let gate = signed_in_gate(format!("http://{addr}")).await;

        let decision = gate.check_subtree_access(&ids(&["root", "kid-1"])).await;
        assert_eq!(decision, SubtreeAccessDecision::Allowed);
    }

    /// The genuine refusal must still deny — the point is to separate the two, not to stop
    /// refusing. Guards against "fix the false positive by allowing everything".
    #[tokio::test]
    async fn genuine_root_refusal_still_denies_after_the_split() {
        let body = r#"{"code":"42501","message":"cannot delete a node you cannot access","hint":"access_refused"}"#;
        let (addr, _rx) = mock_postgrest(http_response("403 Forbidden", body)).await;
        let gate = signed_in_gate(format!("http://{addr}")).await;

        let decision = gate
            .check_subtree_access(&ids(&["root", "kid-1", "kid-2"]))
            .await;
        assert_eq!(
            decision,
            SubtreeAccessDecision::Denied {
                inaccessible_count: 3
            }
        );
    }

    /// The refusal is read from the marker, not from the message: a reworded message that still
    /// carries the marker denies, and the old wording without the marker is a generic privilege
    /// error that fails open.
    #[tokio::test]
    async fn the_refusal_is_read_from_the_marker_not_the_message() {
        let reworded =
            r#"{"code":"42501","message":"you may not delete that","hint":"access_refused"}"#;
        let (addr, _rx) = mock_postgrest(http_response("403 Forbidden", reworded)).await;
        let gate = signed_in_gate(format!("http://{addr}")).await;
        assert_eq!(
            gate.check_subtree_access(&ids(&["root", "kid-1"])).await,
            SubtreeAccessDecision::Denied {
                inaccessible_count: 2
            }
        );

        let unmarked =
            r#"{"code":"42501","message":"cannot delete a node you cannot access","hint":null}"#;
        let (addr, _rx) = mock_postgrest(http_response("403 Forbidden", unmarked)).await;
        let gate = signed_in_gate(format!("http://{addr}")).await;
        assert_eq!(
            gate.check_subtree_access(&ids(&["root", "kid-1"])).await,
            SubtreeAccessDecision::Allowed
        );
    }

    /// The reconcile-wipe bypass returns `Allowed` without ever asking the tenant —
    /// even when the tenant is armed with the RPC's own genuine refusal. This is the fix: the
    /// wipe's caller already holds an access-loss signal the RPC could only confirm, so asking
    /// it would just reproduce the same refusal on every reconnect, forever.
    #[tokio::test]
    async fn reconcile_wipe_bypass_allows_without_calling_out() {
        let body = r#"{"code":"42501","message":"cannot delete a node you cannot access","hint":"access_refused"}"#;
        let (addr, mut req_rx) = mock_postgrest(http_response("403 Forbidden", body)).await;
        let gate = signed_in_gate(format!("http://{addr}")).await;
        let target_ids = ids(&["root", "kid-1", "kid-2"]);

        let decision = SyncSubtreeAccessGate::bypass_for_reconcile_wipe(|| {
            gate.check_subtree_access(&target_ids)
        })
        .await;

        assert_eq!(decision, SubtreeAccessDecision::Allowed);
        assert!(
            req_rx.try_recv().is_err(),
            "the reconcile-wipe bypass must not call the tenant at all"
        );
    }

    /// The bypass is scoped to its own call: the identical gate, asked again immediately
    /// outside the scope, still denies. Guards against the exemption leaking into ordinary,
    /// non-reconcile-driven deletes — the original protection must stay intact for
    /// every other caller.
    #[tokio::test]
    async fn reconcile_wipe_bypass_does_not_leak_outside_its_scope() {
        let body = r#"{"code":"42501","message":"cannot delete a node you cannot access","hint":"access_refused"}"#;
        let (addr, _rx) = mock_postgrest(http_response("403 Forbidden", body)).await;
        let gate = signed_in_gate(format!("http://{addr}")).await;
        let bypassed_ids = ids(&["root"]);

        let bypassed = SyncSubtreeAccessGate::bypass_for_reconcile_wipe(|| {
            gate.check_subtree_access(&bypassed_ids)
        })
        .await;
        assert_eq!(
            bypassed,
            SubtreeAccessDecision::Allowed,
            "inside the scope, the wipe's own delete is allowed"
        );

        // Outside the scope, the SAME gate instance reaches the tenant (the one-shot mock's
        // only connection, proving the bypassed call above made none) and is denied exactly
        // as originally intended.
        let unscoped_ids = ids(&["root", "kid-1", "kid-2"]);
        let unscoped = gate.check_subtree_access(&unscoped_ids).await;
        assert_eq!(
            unscoped,
            SubtreeAccessDecision::Denied {
                inaccessible_count: 3
            },
            "an unauthorized/non-reconcile-driven delete outside the scope is still refused"
        );
    }

    /// An active session on a local-only (unbound) database has no tenant to ask.
    #[tokio::test]
    async fn local_only_active_database_allows_without_calling_out() {
        let body = r#"{"code":"42501","message":"cannot delete a node you cannot access","hint":"access_refused"}"#;
        let (addr, mut req_rx) = mock_postgrest(http_response("403 Forbidden", body)).await;
        let gate = signed_in_gate_with_schema(
            format!("http://{addr}"),
            ActiveSchema::for_test_with_session("db-default", "", "tenant_demo".into()),
        )
        .await;

        let decision = gate.check_subtree_access(&ids(&["root"])).await;
        assert_eq!(decision, SubtreeAccessDecision::Allowed);
        assert!(
            req_rx.try_recv().is_err(),
            "an unbound database has no tenant to ask"
        );
    }

    /// When the guarded database IS the one syncing, the check runs against that session's
    /// schema — not the boot fallback.
    #[tokio::test]
    async fn guarded_database_active_uses_its_session_schema() {
        let (addr, mut req_rx) = mock_postgrest(http_response("200 OK", "2")).await;
        let gate = signed_in_gate_with_schema(
            format!("http://{addr}"),
            ActiveSchema::for_test_with_session("db-default", "tenant_live", "tenant_demo".into()),
        )
        .await;

        let decision = gate.check_subtree_access(&ids(&["root"])).await;
        assert_eq!(
            decision,
            SubtreeAccessDecision::Denied {
                inaccessible_count: 2
            }
        );
        let req = req_rx
            .try_recv()
            .expect("the tenant should have been asked");
        assert!(
            req.to_lowercase().contains("accept-profile: tenant_live"),
            "the active session's schema must be targeted, got: {req}"
        );
    }

    /// A non-zero count is the tenant saying "you cannot read this much of what you asked to
    /// delete" — refuse, carrying only the count.
    #[tokio::test]
    async fn nonzero_count_denies_with_that_count() {
        let (addr, _req_rx) = mock_postgrest(http_response("200 OK", "3")).await;
        let gate = signed_in_gate(format!("http://{addr}")).await;
        let decision = gate
            .check_subtree_access(&ids(&["root", "kid-1", "kid-2"]))
            .await;
        assert_eq!(
            decision,
            SubtreeAccessDecision::Denied {
                inaccessible_count: 3
            }
        );
    }

    /// Zero unreadable descendants ⇒ the actor can read the whole subtree ⇒ allow.
    #[tokio::test]
    async fn zero_count_allows() {
        let (addr, _req_rx) = mock_postgrest(http_response("200 OK", "0")).await;
        let gate = signed_in_gate(format!("http://{addr}")).await;
        let decision = gate.check_subtree_access(&ids(&["root", "kid-1"])).await;
        assert_eq!(decision, SubtreeAccessDecision::Allowed);
    }

    /// The RPC raises `42501` when the root itself is unreadable. Nothing under an unreadable
    /// root is reachable either, so the entire requested set counts as inaccessible.
    #[tokio::test]
    async fn root_permission_denied_denies_whole_set() {
        let body = r#"{"code":"42501","message":"cannot delete a node you cannot access","details":null,"hint":"access_refused"}"#;
        let (addr, _req_rx) = mock_postgrest(http_response("403 Forbidden", body)).await;
        let gate = signed_in_gate(format!("http://{addr}")).await;
        let decision = gate
            .check_subtree_access(&ids(&["root", "kid-1", "kid-2", "kid-3"]))
            .await;
        assert_eq!(
            decision,
            SubtreeAccessDecision::Denied {
                inaccessible_count: 4
            },
            "an unreadable root makes the whole requested set inaccessible"
        );
    }

    /// A server fault is not an access answer. The gate is advisory — the tenant's RLS is the
    /// authority on push — so an unusable response must never block a local delete.
    #[tokio::test]
    async fn server_error_fails_open() {
        let (addr, _req_rx) =
            mock_postgrest(http_response("500 Internal Server Error", "kaboom")).await;
        let gate = signed_in_gate(format!("http://{addr}")).await;
        let decision = gate.check_subtree_access(&ids(&["root"])).await;
        assert_eq!(decision, SubtreeAccessDecision::Allowed);
    }

    /// Same for a 2xx whose body isn't a scalar count — an unreadable answer is not a refusal.
    #[tokio::test]
    async fn unparseable_success_body_fails_open() {
        let (addr, _req_rx) = mock_postgrest(http_response("200 OK", "{\"oops\":true}")).await;
        let gate = signed_in_gate(format!("http://{addr}")).await;
        let decision = gate.check_subtree_access(&ids(&["root"])).await;
        assert_eq!(decision, SubtreeAccessDecision::Allowed);
    }

    /// An unreachable tenant fails open too (nothing is listening on this port).
    #[tokio::test]
    async fn transport_failure_fails_open() {
        let gate = signed_in_gate("http://127.0.0.1:1".into()).await;
        let decision = gate.check_subtree_access(&ids(&["root"])).await;
        assert_eq!(decision, SubtreeAccessDecision::Allowed);
    }

    /// Without a session there is no actor to evaluate, so the gate allows *without* calling
    /// out — a signed-out daemon must not emit a tenant request per delete. The mock is armed
    /// to deny, so a stray call would flip the decision.
    #[tokio::test]
    async fn no_session_allows_without_calling_out() {
        let body = r#"{"code":"42501","message":"cannot delete a node you cannot access","hint":"access_refused"}"#;
        let (addr, mut req_rx) = mock_postgrest(http_response("403 Forbidden", body)).await;
        let gate = SyncSubtreeAccessGate::new(
            &test_config(format!("http://{addr}")),
            TokenStore::new(),
            ActiveSchema::for_test("tenant_demo".into()),
            "db-default".into(),
            ordinary_nodes(),
        )
        .unwrap();

        let decision = gate.check_subtree_access(&ids(&["root", "kid-1"])).await;
        assert_eq!(decision, SubtreeAccessDecision::Allowed);
        assert!(
            req_rx.try_recv().is_err(),
            "a signed-out daemon must not call the tenant at all"
        );
    }

    /// An empty set has nothing to check.
    #[tokio::test]
    async fn empty_set_allows() {
        let gate = signed_in_gate("http://127.0.0.1:1".into()).await;
        assert_eq!(
            gate.check_subtree_access(&[]).await,
            SubtreeAccessDecision::Allowed
        );
    }

    /// Pin the wire contract: the RPC path, the JWT/profile headers, and — critically — that
    /// only the ROOT is sent. Shipping the descendant ids would hand the tenant a count-fishing
    /// primitive over arbitrary ids.
    #[tokio::test]
    async fn sends_only_the_root_to_the_count_rpc() {
        let (addr, req_rx) = mock_postgrest(http_response("200 OK", "0")).await;
        let gate = signed_in_gate(format!("http://{addr}")).await;
        gate.check_subtree_access(&ids(&["root", "kid-1", "kid-2"]))
            .await;

        let req = tokio::time::timeout(Duration::from_secs(5), req_rx)
            .await
            .expect("gate never called out")
            .expect("mock dropped the request");
        let line = req.lines().next().unwrap_or("");
        assert!(
            line.starts_with("POST /rest/v1/rpc/subtree_inaccessible_count"),
            "expected the subtree count RPC, got: {line:?}"
        );
        assert!(
            req.ends_with(r#"{"p_root":"root"}"#),
            "the root alone travels — no descendant id list; got:\n{req}"
        );
        assert!(
            !req.contains("kid-1"),
            "descendant ids must never leave the daemon; got:\n{req}"
        );
        assert!(
            req.to_ascii_lowercase()
                .contains("authorization: bearer jwt-abc"),
            "the caller's JWT gates the RPC; got:\n{req}"
        );
        assert!(
            req.to_ascii_lowercase()
                .contains("accept-profile: tenant_demo"),
            "the check resolves against the active tenant schema; got:\n{req}"
        );
    }

    const PAGE: &str = "bbbbbbbb-0000-0000-0000-000000000001";
    const NATIVE_CHAT: &str = "cccccccc-0000-0000-0000-000000000001";
    const NATIVE_MSG: &str = "cccccccc-0000-0000-0000-000000000002";
    const NATIVE_NOTE: &str = "cccccccc-0000-0000-0000-000000000003";
    const PTY_CHAT: &str = "cccccccc-0000-0000-0000-000000000011";
    const PTY_NOTE: &str = "cccccccc-0000-0000-0000-000000000012";
    const PRIVATE_COLLECTION: &str = "eeeeeeee-0000-0000-0000-00000000000a";
    const REFUSAL: &str = r#"{"code":"42501","message":"cannot delete a node you cannot access","hint":"access_refused"}"#;

    /// A local store holding an ordinary page, a native chat (a message and a note under
    /// it) and a pty chat (a note under it; a pty chat has no messages).
    async fn graph_with_chats() -> (tempfile::TempDir, Arc<nodespace_core::NodeService>) {
        use nodespace_core::{CreateNodeParams, InsertPositionOwned, NodeService, SqliteStore};
        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(SqliteStore::new(dir.path().join("db")).await.unwrap());
        let ns = Arc::new(NodeService::new(&mut store).await.unwrap());
        for (id, ty, parent) in [
            (PAGE, "text", None),
            (NATIVE_CHAT, "ai-chat-native", Some(PAGE)),
            (NATIVE_MSG, "ai-chat-message", Some(NATIVE_CHAT)),
            (NATIVE_NOTE, "text", Some(NATIVE_CHAT)),
            (PTY_CHAT, "ai-chat-pty", Some(PAGE)),
            (PTY_NOTE, "text", Some(PTY_CHAT)),
        ] {
            ns.create_node_with_parent(CreateNodeParams {
                id: Some(id.to_string()),
                node_type: ty.to_string(),
                content: "private words".to_string(),
                parent_id: parent.map(str::to_string),
                position: InsertPositionOwned::End,
                properties: if ty.starts_with("ai-chat-") && ty != "ai-chat-message" {
                    serde_json::json!({ "agent": "nodespace" })
                } else {
                    serde_json::json!({})
                },
                lifecycle_status: None,
            })
            .await
            .unwrap();
        }
        (dir, ns)
    }

    /// A signed-in gate over `chats`, pointed at a mock armed with the RPC's refusal.
    /// Returns the decision for deleting `root` and whether any request arrived.
    async fn delete_with(chats: Option<ChatGate>, root: &str) -> (SubtreeAccessDecision, bool) {
        let (addr, mut req_rx) = mock_postgrest(http_response("403 Forbidden", REFUSAL)).await;
        let gate = signed_in_gate(format!("http://{addr}")).await;
        let gate = SyncSubtreeAccessGate {
            chats: Arc::new(FixedChats(chats)),
            ..gate
        };
        let decision = gate.check_subtree_access(&ids(&[root, "descendant"])).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        (decision, req_rx.try_recv().is_ok())
    }

    fn setting(read: Option<bool>) -> nodespace_sync::chat_policy::ChatSyncSetting {
        let s = nodespace_sync::chat_policy::ChatSyncSetting::unknown();
        s.set_read(read);
        s
    }

    const EVERY_CHAT_ROOT: [&str; 5] = [NATIVE_CHAT, NATIVE_MSG, NATIVE_NOTE, PTY_CHAT, PTY_NOTE];

    /// Chat sync off, or never read: deleting any native or pty chat, a message under one,
    /// or a note filed under one sends no request, so no id leaves the device.
    #[tokio::test]
    async fn a_chat_delete_sends_nothing_while_chat_sync_is_off_or_unread() {
        let (_dir, ns) = graph_with_chats().await;
        for read in [Some(false), None] {
            for root in EVERY_CHAT_ROOT {
                let gate = ChatGate::new(setting(read), ns.clone());
                let (decision, sent) = delete_with(Some(gate), root).await;
                assert!(
                    !sent,
                    "{root} was named to the workspace (setting {read:?})"
                );
                assert_eq!(decision, SubtreeAccessDecision::Allowed);
            }
        }
    }

    /// A chat whose type is not (or no longer) readable from the store is still not named:
    /// a node that was seen to be a chat stays one after it is gone, and a store that
    /// cannot be read at all means the policy cannot be obtained.
    #[tokio::test]
    async fn an_unobtainable_policy_or_an_already_removed_chat_sends_nothing() {
        let (_dir, ns) = graph_with_chats().await;
        let (decision, sent) = delete_with(None, PAGE).await;
        assert!(!sent && decision == SubtreeAccessDecision::Allowed);

        let gate = ChatGate::new(setting(Some(false)), ns.clone());
        gate.note_chat(NATIVE_CHAT);
        let version = ns.get_node(NATIVE_CHAT).await.unwrap().unwrap().version;
        ns.delete_node(NATIVE_CHAT, version).await.unwrap();
        assert!(ns.get_node(NATIVE_CHAT).await.unwrap().is_none());
        let (decision, sent) = delete_with(Some(gate), NATIVE_CHAT).await;
        assert!(!sent && decision == SubtreeAccessDecision::Allowed);
    }

    /// Chat sync on: a chat this database created is checked like any node (the writer
    /// would send it anyway); one it did not create (received from the cloud) is not named.
    #[tokio::test]
    async fn with_chat_sync_on_only_an_admitted_chat_is_named() {
        let (_dir, ns) = graph_with_chats().await;

        let admitted = setting(Some(true));
        admitted.set_private_collection(Some(PRIVATE_COLLECTION));
        for id in [NATIVE_CHAT, NATIVE_MSG, PTY_CHAT] {
            admitted.record_created_here(id);
        }
        for root in [NATIVE_CHAT, NATIVE_MSG, PTY_CHAT] {
            let (decision, sent) =
                delete_with(Some(ChatGate::new(admitted.clone(), ns.clone())), root).await;
            assert!(sent, "an admitted chat ({root}) is checked like any node");
            assert!(matches!(decision, SubtreeAccessDecision::Denied { .. }));
        }

        // Received from the cloud / not created here / no private collection: withheld.
        let not_created = setting(Some(true));
        not_created.set_private_collection(Some(PRIVATE_COLLECTION));
        let no_collection = setting(Some(true));
        no_collection.record_created_here(NATIVE_CHAT);
        for s in [not_created, no_collection] {
            let (decision, sent) =
                delete_with(Some(ChatGate::new(s, ns.clone())), NATIVE_CHAT).await;
            assert!(!sent && decision == SubtreeAccessDecision::Allowed);
        }
    }

    /// The cascade removes a chat's descendants from the store, so their later delete
    /// events can no longer be classified by ancestry. The gate pins them as chats first.
    #[tokio::test]
    async fn a_chat_delete_pins_its_descendants_before_they_vanish() {
        let (_dir, ns) = graph_with_chats().await;
        let gate = ChatGate::new(setting(Some(false)), ns.clone());
        let (addr, _rx) = mock_postgrest(http_response("403 Forbidden", REFUSAL)).await;
        let access = SyncSubtreeAccessGate {
            chats: Arc::new(FixedChats(Some(gate.clone()))),
            ..signed_in_gate(format!("http://{addr}")).await
        };
        let subtree = ids(&[NATIVE_CHAT, NATIVE_MSG, NATIVE_NOTE]);
        assert_eq!(
            access.check_subtree_access(&subtree).await,
            SubtreeAccessDecision::Allowed
        );
        let version = ns.get_node(NATIVE_CHAT).await.unwrap().unwrap().version;
        ns.delete_node(NATIVE_CHAT, version).await.unwrap();
        assert!(ns.get_node(NATIVE_NOTE).await.unwrap().is_none());
        for id in [NATIVE_CHAT, NATIVE_MSG, NATIVE_NOTE] {
            assert!(!gate.permits(Subject::Id(id)).await, "{id} would be pushed");
        }
    }

    /// The control: an ordinary page is still checked with the setting off, so the skip is
    /// not a blanket one.
    #[tokio::test]
    async fn an_ordinary_delete_is_still_checked_while_chat_sync_is_off() {
        let (_dir, ns) = graph_with_chats().await;
        let (decision, sent) =
            delete_with(Some(ChatGate::new(setting(Some(false)), ns)), PAGE).await;
        assert!(sent, "an ordinary node must still be checked");
        assert!(matches!(decision, SubtreeAccessDecision::Denied { .. }));
    }

    /// The scalar decode tolerates PostgREST's renderings and rejects anything that isn't a
    /// plain count (which the caller then fails open on).
    #[test]
    fn scalar_count_parsing() {
        assert_eq!(parse_scalar_count("3"), Some(3));
        assert_eq!(parse_scalar_count(" 3\n"), Some(3));
        assert_eq!(parse_scalar_count("\"3\""), Some(3));
        assert_eq!(parse_scalar_count("0"), Some(0));
        assert_eq!(parse_scalar_count(""), None);
        assert_eq!(parse_scalar_count("null"), None);
        assert_eq!(parse_scalar_count("[3]"), None);
        assert_eq!(parse_scalar_count("-1"), None);
    }
}
