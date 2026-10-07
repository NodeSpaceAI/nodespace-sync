//! `CloudSyncService` gRPC adapter: the tonic trait impl on [`CloudSyncSvc`],
//! plus the small status/proto mapping helpers it uses.
//!
//! Owns the `watch::Sender<SyncStatusEvent>` driving the `WatchSyncStatus`
//! stream. `InitiateOAuth` runs the PKCE flow (token brokered by the cloud
//! Worker — T13 wires it to Supabase Auth), stores the resulting JWT, and hands
//! off to [`spawn_orchestrator`], which builds a
//! [`nodespace_sync::SupabaseSyncService`] on that JWT and bridges its status
//! into the gRPC-facing watch channel.
//!
//! The boot path (`--auto-signin`) signs in via the Supabase Auth password grant
//! ([`nodespace_sync::auth::supabase::sign_in_password`]) and calls
//! [`spawn_orchestrator`] directly, so the daemon can come up with sync already
//! running for the two-daemon smoke that has no browser.

use std::time::Duration;

use anyhow::anyhow;
use nodespace_sync::echo::EchoGuard;
use nodespace_sync::migration::{MigrationConfig, MigrationEvent, MigrationPhase, MigrationPlan};
use nodespace_sync::push::postgrest::{PostgrestConfig, PostgrestWriter};
use nodespace_sync::SyncStatus;
use std::collections::BTreeSet;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::sync::mpsc;
use tokio_stream::wrappers::WatchStream;
use tokio_stream::{Stream, StreamExt};
use tokio_util::sync::DropGuard;
use tonic::{Request, Response, Status};
use tracing::{debug, error, info, warn};

use crate::auth::{refresh_if_due, Pkce, RefreshConfig, RefreshOutcome, TokenEntry};
use crate::pb::cloud_sync_service_server::CloudSyncService as CloudSyncServiceGrpc;
use crate::pb::migration_progress_event::Phase as PbMigrationPhase;
use crate::pb::sync_status_event::State as PbState;
use crate::pb::{
    AcceptInviteRequest, ActivateDatabaseRequest, ActivateDatabaseResponse,
    ApproveAdmissionRequest, ApproveRequestRequest, BindTenantRequest, BindTenantResponse,
    CreateInviteRequest, CreateInviteResponse, EnableSyncRequest, EnableSyncResponse,
    GetIdentityRequest, GetIdentityResponse, InitiateAdmissionRequest, InitiateAdmissionResponse,
    InitiateOAuthRequest, InitiateOAuthResponse, Invite, JoinCollectionRequest, JoinRequest,
    JoinableCollection, LeaveCollectionRequest, ListInvitesRequest, ListInvitesResponse,
    ListJoinableCollectionsRequest, ListJoinableCollectionsResponse, ListMembersRequest,
    ListMembersResponse, ListRequestsRequest, ListRequestsResponse, ListTenantMembersRequest,
    ListTenantMembersResponse, ListTenantMembershipsRequest, ListTenantMembershipsResponse, Member,
    MembershipAck, MigrationProgressEvent, MigrationRequest, RemoveFromTenantRequest,
    RemoveMemberRequest, RequestJoinRequest, RequestJoinResponse, RevokeInviteRequest,
    SetMemberRequest, SetTenantRoleRequest, SignOutRequest, SignOutResponse, SyncStatusEvent,
    TenantMember, TenantMembershipInfo, TransferOwnershipRequest, TriggerSyncRequest,
    TriggerSyncResponse, WatchSyncStatusRequest,
};
use chrono::{Duration as ChronoDuration, Utc};
use nodespace_sync::pull::membership::{
    fetch_my_tenant_memberships, select_tenant, TenantMembership, TenantSelection,
};

use super::admission::resolve_invitee_uid;
use super::orchestrator::spawn_orchestrator;
use super::CloudSyncSvc;

/// Map sync-crate migration phases onto the proto enum at the gRPC boundary.
pub fn migration_event_to_pb(ev: &MigrationEvent) -> MigrationProgressEvent {
    let phase = match ev.phase {
        MigrationPhase::Scanning => PbMigrationPhase::Scanning,
        // NOTE: under the Supabase rewrite (T16) `Stamping` means **pushing nodes
        // to cloud** — the proto name is kept only to avoid a frontend break; there
        // is no more access_tags stamping.
        MigrationPhase::Stamping => PbMigrationPhase::Stamping,
        // The proto enum has no separate VERIFYING phase — surface as UPLOADING
        // (the post-push readiness step) so the UI shows a final phase before
        // DONE without inventing a new variant.
        MigrationPhase::Verifying => PbMigrationPhase::Uploading,
        MigrationPhase::Done => PbMigrationPhase::Done,
        MigrationPhase::Error => PbMigrationPhase::Error,
    };
    MigrationProgressEvent {
        phase: phase as i32,
        nodes_processed: ev.processed,
        nodes_total: ev.total,
        detail: ev.detail.clone(),
    }
}

/// A server-streaming response wrapper that cancels a [`CancellationToken`] when
/// the stream is dropped.
///
/// With tonic server streaming, a client disconnecting mid-stream drops the
/// response stream (and, with it, the channel `Receiver` it owns). Wrapping the
/// stream so it also owns a [`DropGuard`] over a per-RPC child token turns that
/// drop into a cancellation: the moment the client goes away, the child token
/// fires and the in-flight work observing it stops — without any task having to
/// notice the disconnect first. Used by `InitiateMigration` so a disconnect
/// halts the bulk cloud-write loop promptly instead of letting it run to
/// completion against a gone client.
struct CancelOnDrop<S> {
    inner: S,
    /// Cancels the RPC's child token in its own `Drop`; held only for that side
    /// effect, so its lifetime is tied to the streamed response.
    _guard: DropGuard,
}

impl<S> Stream for CancelOnDrop<S>
where
    S: Stream + Unpin,
{
    type Item = S::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.inner).poll_next(cx)
    }
}

pub fn sync_status_to_pb(s: &SyncStatus) -> SyncStatusEvent {
    let (state, detail) = match s {
        SyncStatus::Disconnected => (PbState::Disconnected, String::new()),
        SyncStatus::Connecting => (PbState::Connecting, String::new()),
        SyncStatus::Connected => (PbState::Connected, String::new()),
        SyncStatus::Degraded { reason } => (PbState::Error, reason.clone()),
        SyncStatus::AuthRequired => (
            PbState::AuthRequired,
            "orchestrator reports AuthRequired".into(),
        ),
    };
    SyncStatusEvent {
        state: state as i32,
        detail,
        ..Default::default()
    }
}

/// Shape a `TenantMembership` into its gRPC wire form (#409). Absent optional
/// fields (schema/role) serialize as empty strings, matching the proto's
/// no-null-scalars convention.
fn membership_to_info(m: &TenantMembership) -> TenantMembershipInfo {
    TenantMembershipInfo {
        tenant_id: m.tenant.clone(),
        schema: m.schema.clone().unwrap_or_default(),
        status: m.status.as_str().to_string(),
        role: m.role.clone().unwrap_or_default(),
    }
}

/// Map a `list_tenant_members` PostgREST row into a `TenantMember` (#284). Field
/// names mirror the per-collection roster (`person_node_id`) plus the tenant
/// role/status; absent fields default to "" via `str_field`.
fn tenant_member_from_row(m: &serde_json::Value) -> TenantMember {
    TenantMember {
        person_id: str_field(m, "person_node_id"),
        email: str_field(m, "email"),
        role: str_field(m, "role"),
        status: str_field(m, "status"),
    }
}

/// How long ListMembers waits for the advisory stakeholder gate before answering
/// without it: the roster must not stall behind a slow gate call.
const STAKEHOLDER_GATE_TIMEOUT: Duration = Duration::from_secs(3);

/// The outcome of `stakeholder_gate_allows_me` as `ListMembersResponse`'s
/// optional flag. Anything but a JSON boolean — the function absent on a tenant
/// that predates it (PostgREST `PGRST202`), a refusal, a transport failure, a
/// timeout, an unexpected body — is unknown (`None`), never `false`: a client
/// hides controls only on a definite `false`, so an unknown must not read as one.
fn stakeholder_gate_outcome(gate: Result<String, Status>) -> Option<bool> {
    match gate {
        Ok(body) => match serde_json::from_str::<bool>(&body) {
            Ok(flag) => Some(flag),
            Err(e) => {
                warn!("stakeholder_gate_allows_me: unexpected body {body:?}: {e}");
                None
            }
        },
        // A tenant schema not yet carrying the function: expected until rollout.
        Err(status) if status.message().contains("PGRST202") => {
            debug!("stakeholder_gate_allows_me not deployed on this tenant");
            None
        }
        Err(status) => {
            warn!(
                "stakeholder_gate_allows_me failed ({:?}): {}",
                status.code(),
                status.message()
            );
            None
        }
    }
}

/// Pull a string field from a PostgREST JSON row, defaulting to "" when the key
/// is absent or null (mirrors the inline pattern in `list_members`; shared by the
/// `list_invites` / `list_requests` row mappers, S2).
fn str_field(v: &serde_json::Value, key: &str) -> String {
    v.get(key)
        .and_then(|x| x.as_str())
        .unwrap_or_default()
        .to_string()
}

#[tonic::async_trait]
impl CloudSyncServiceGrpc for CloudSyncSvc {
    async fn initiate_o_auth(
        &self,
        req: Request<InitiateOAuthRequest>,
    ) -> Result<Response<InitiateOAuthResponse>, Status> {
        let req = req.into_inner();
        let worker_url = req.worker_url.clone();
        let user_hint = req.user_hint.clone();
        let provider = req.provider.clone();
        let attempt_id = uuid::Uuid::new_v4().to_string();
        info!(attempt = %attempt_id, worker = %worker_url, provider = %provider, "InitiateOAuth: starting");

        // Re-authentication targets the ACTIVE database (ADR-053 single-active
        // sync), not unconditionally the boot/default one: a switched database
        // whose session expired must resume on that SAME database, not silently
        // restart sync on the one the daemon booted on while every edit the user
        // makes in the switched database keeps not syncing. Resolved synchronously
        // (before opening a browser) so a stale/unresolvable target fails fast as
        // an RPC error instead of only surfacing later via the status stream.
        let (target_db_id, node_service, config, sync_state) =
            match self.interactive_signin_target().await {
                Ok(t) => t,
                Err(e) => {
                    error!(error = %e, "InitiateOAuth: could not resolve a sign-in target");
                    return Err(Status::failed_precondition(e.to_string()));
                }
            };

        let status_tx = self.status_tx.clone();
        // Register through the registrar so that a later switch can stop this
        // session (single-active sync).
        let registrar = self.session_registrar();
        let handles = self.handles_for(sync_state, config.schema.clone());

        tokio::spawn(async move {
            let detail = if provider.is_empty() {
                format!("opening browser to {worker_url}")
            } else {
                format!("opening browser to sign in with {provider}")
            };
            let _ = status_tx.send(SyncStatusEvent {
                state: PbState::Authenticating as i32,
                detail,
                ..Default::default()
            });

            let pkce = Pkce {
                worker_url: worker_url.clone(),
                user_hint,
                timeout: Duration::from_secs(300),
                provider,
                supabase_url: config.base_url.clone(),
                anon_key: config.anon_key.clone(),
            };
            let outcome = match pkce.run().await {
                Ok(o) => o,
                Err(e) => {
                    error!(error = %e, "PKCE failed");
                    let _ = status_tx.send(SyncStatusEvent {
                        state: PbState::Error as i32,
                        detail: format!("PKCE failed: {e}"),
                        ..Default::default()
                    });
                    return;
                }
            };

            let expires_in_secs = outcome.expires_in.unwrap_or(3600).max(60);
            handles
                .token_store
                .set(TokenEntry {
                    access_token: outcome.jwt,
                    refresh_token: outcome.refresh_token,
                    expires_at: Utc::now() + ChronoDuration::seconds(expires_in_secs),
                })
                .await;
            *handles.last_worker_url.lock().await = Some(worker_url.clone());
            // Record the session BEFORE persisting it. `begin` is what puts this
            // tenant within sign-out's reach, and `persist_session` is what writes the
            // credential — doing them the other way round would leave a window in
            // which a keychain item exists that nothing has named. `target_db_id`
            // may be a switched (non-boot) database, so this schema is not always
            // the boot config's — `begin`'s ledger record is what keeps that
            // tenant within sign-out's reach regardless of which database it is.
            let child = registrar.begin(target_db_id, config.schema.clone()).await;
            // Persist so a daemon restart resumes without re-signing-in.
            handles.persist_session(&config.user_id).await;
            let _ = handles
                .auth_state_tx
                .send(crate::auth::AuthState::Authenticated);

            let _ = status_tx.send(SyncStatusEvent {
                state: PbState::Connecting as i32,
                detail: "orchestrator: connecting to Supabase".into(),
                ..Default::default()
            });
            spawn_orchestrator(handles, node_service, config, status_tx, child);
        });

        Ok(Response::new(InitiateOAuthResponse { attempt_id }))
    }

    type InitiateMigrationStream = std::pin::Pin<
        Box<
            dyn tokio_stream::Stream<Item = Result<MigrationProgressEvent, Status>>
                + Send
                + 'static,
        >,
    >;

    async fn initiate_migration(
        &self,
        req: Request<MigrationRequest>,
    ) -> Result<Response<Self::InitiateMigrationStream>, Status> {
        let collection = req.into_inner().collection;
        if collection.is_empty() {
            return Err(Status::invalid_argument(
                "MigrationRequest.collection must be non-empty",
            ));
        }
        info!(collection = %collection, "InitiateMigration: starting bulk push");

        // The migration pushes as the signed-in user (RLS gates every write).
        let Some(token) = self.token_store.current().await else {
            return Err(Status::failed_precondition(
                "not signed in — cannot migrate",
            ));
        };
        // Consent gate: the migration is a whole-graph upload, so the same
        // `sync_enabled` consent that gates the live push consumer and the sweep
        // gates it too. Without this, any gRPC client could route a signed-in
        // but not-yet-consented database's entire graph into the shared tenant —
        // and strand it there, since the gated live path then withholds every
        // subsequent edit/delete of the uploaded rows.
        if !crate::sync_settings::get_sync_enabled(&self.node_service)
            .await
            .map_err(|e| Status::internal(format!("read sync_enabled: {e}")))?
        {
            return Err(Status::failed_precondition(
                "sync is disabled for this database — consent (EnableSync) is required before migrating",
            ));
        }
        let jwt = token.access_token;
        let writer = PostgrestWriter::new(
            PostgrestConfig::new(
                self.config.base_url.clone(),
                self.config.anon_key.clone(),
                self.config.schema.clone(),
            ),
            Arc::new(EchoGuard::new()),
        );
        let node_service = self.node_service.clone();
        // Per-RPC child of the daemon-shutdown token, NOT the daemon token itself.
        // A daemon shutdown still cancels it (parent → child), but it can also be
        // cancelled on its own — which is what lets a client disconnect stop this
        // one migration's cloud writes without touching any other work. The write
        // loop in `MigrationPlan::run` checks this token between node/edge batches
        // and bails when it fires. The clone below is observed by the plan task;
        // the original is consumed by the drop-guard wired to the response stream.
        let cancel = self.cancel.child_token();
        let plan_cancel = cancel.clone();

        let (tx, rx) = mpsc::channel::<MigrationEvent>(32);
        let plan = MigrationPlan::new(MigrationConfig { collection }, tx);
        // Cloned so the spawned task below owns a handle independent of `self`'s
        // borrow, which ends when this RPC method returns (the migration itself
        // keeps running in the background).
        let enable_sync_tx = self.enable_sync_tx.clone();

        let plan_handle = tokio::spawn(async move {
            match plan.run(&node_service, &writer, &jwt, &plan_cancel).await {
                Ok(r) if r.ok() => {
                    // `MigrationPlan::run` always pushes has_child edges with
                    // `retire_stale_parents: false` — a first-ever migration into
                    // a fresh tenant never has a pre-existing edge to retire. But
                    // an INTERRUPTED-then-resumed migration can: if a local move
                    // races the gap between the interrupted attempt (which may
                    // already have pushed the old edge) and the retry, the retry
                    // inserts the new edge without ever revisiting the old one,
                    // leaving a permanent duplicate. Migration also never touches
                    // `SyncStateManager`, so every migrated id reads as "never
                    // synced" here — kicking the same connect-heal push sweep
                    // `EnableSync` uses (a no-op if no orchestrator session is
                    // live) runs it with `retire_stale_parents: true` for the
                    // migrated nodes' parents, closing that gap instead of
                    // waiting for an unrelated future trigger.
                    enable_sync_tx.send_modify(|g| *g = g.wrapping_add(1));
                    Ok(())
                }
                Ok(r) => Err(anyhow!(
                    "migration incomplete: {} of {} migrated nodes present in cloud \
                     ({} RLS-rejected, {} ai-chats refused as unclassified, \
                     {} non-UUID skipped)",
                    r.verify.cloud_present,
                    r.verify.local_total,
                    r.rls_rejected,
                    r.classification_refused.len(),
                    r.non_migratable_skipped
                )),
                Err(e) => Err(e),
            }
        });

        let (out_tx, out_rx) = mpsc::channel::<Result<MigrationProgressEvent, Status>>(32);
        tokio::spawn(async move {
            let mut rx = rx;
            while let Some(ev) = rx.recv().await {
                if out_tx.send(Ok(migration_event_to_pb(&ev))).await.is_err() {
                    return;
                }
            }
            if let Ok(Err(e)) = plan_handle.await {
                warn!(error = %e, "migration: plan returned error after stream drained");
                let _ = out_tx
                    .send(Ok(MigrationProgressEvent {
                        phase: PbMigrationPhase::Error as i32,
                        nodes_processed: 0,
                        nodes_total: 0,
                        detail: format!("migration failed: {e}"),
                    }))
                    .await;
            }
        });

        // Tie the child token's cancellation to the response stream's lifetime:
        // when tonic drops this stream (client disconnect, or daemon shutdown
        // tearing the RPC down), the guard's `Drop` cancels `cancel`, and the
        // plan task stops at its next token check. Prompt and independent of the
        // task reaching its next `send`.
        let stream = CancelOnDrop {
            inner: tokio_stream::wrappers::ReceiverStream::new(out_rx),
            _guard: cancel.drop_guard(),
        };
        Ok(Response::new(Box::pin(stream)))
    }

    type WatchSyncStatusStream = std::pin::Pin<
        Box<dyn tokio_stream::Stream<Item = Result<SyncStatusEvent, Status>> + Send + 'static>,
    >;

    async fn watch_sync_status(
        &self,
        _req: Request<WatchSyncStatusRequest>,
    ) -> Result<Response<Self::WatchSyncStatusStream>, Status> {
        // Stamp the current signed-in email onto every event so the UI can show
        // "signed in as <email>" (S6) — the internal emitters leave it empty
        // (they don't know the identity); this read path injects the latest value,
        // which is set on connect and cleared on sign-out.
        let email_rx = self.user_email_tx.subscribe();
        let stream = WatchStream::new(self.status_rx.clone())
            .map(move |mut ev| {
                ev.user_email = email_rx.borrow().clone();
                ev
            })
            .map(Ok);
        Ok(Response::new(Box::pin(stream)))
    }

    /// Session-liveness check: refresh the token if due (Worker path), else a
    /// no-op success. The reconciliation force-sync surface is T10.
    async fn trigger_sync(
        &self,
        _req: Request<TriggerSyncRequest>,
    ) -> Result<Response<TriggerSyncResponse>, Status> {
        let Some(worker_url) = self.last_worker_url.lock().await.clone() else {
            // Password-grant / no-Worker path: nothing to refresh.
            return Ok(Response::new(TriggerSyncResponse {}));
        };
        let config = RefreshConfig::worker(worker_url);
        match refresh_if_due(
            &self.token_store,
            &self.refresh_lock,
            &self.auth_state_tx,
            &config,
        )
        .await
        {
            Ok(RefreshOutcome::Refreshed) => {
                info!("TriggerSync: refresh round-trip completed");
                Ok(Response::new(TriggerSyncResponse {}))
            }
            Ok(RefreshOutcome::Skipped) => Ok(Response::new(TriggerSyncResponse {})),
            Ok(RefreshOutcome::ReauthRequired) => Err(Status::unauthenticated(
                "TriggerSync: refresh failed — InitiateOAuth required",
            )),
            Err(e) => Err(Status::unavailable(format!(
                "TriggerSync: refresh transient failure: {e}"
            ))),
        }
    }

    // --- Team membership (M5) — thin adapters over the cloud RPCs. The
    // daemon forwards the signed-in JWT and adds no authorization of its own; the
    // server-side gate (admin / last-admin / open-vs-restricted) decides, surfacing
    // a 42501/403 as an RPC error mapped to a gRPC status. ---

    async fn set_member(
        &self,
        req: Request<SetMemberRequest>,
    ) -> Result<Response<MembershipAck>, Status> {
        let r = req.into_inner();
        self.membership_call(
            "set_member",
            serde_json::json!({"p_collection": r.collection_id, "p_person": r.person_id, "p_permission": r.permission}),
        )
        .await?;
        Ok(Response::new(MembershipAck {
            detail: "ok".into(),
        }))
    }

    async fn remove_member(
        &self,
        req: Request<RemoveMemberRequest>,
    ) -> Result<Response<MembershipAck>, Status> {
        let r = req.into_inner();
        self.membership_call(
            "remove_member",
            serde_json::json!({"p_collection": r.collection_id, "p_person": r.person_id}),
        )
        .await?;
        Ok(Response::new(MembershipAck {
            detail: "ok".into(),
        }))
    }

    async fn leave_collection(
        &self,
        req: Request<LeaveCollectionRequest>,
    ) -> Result<Response<MembershipAck>, Status> {
        let r = req.into_inner();
        self.membership_call(
            "leave_collection",
            serde_json::json!({"p_collection": r.collection_id}),
        )
        .await?;
        Ok(Response::new(MembershipAck {
            detail: "ok".into(),
        }))
    }

    async fn list_members(
        &self,
        req: Request<ListMembersRequest>,
    ) -> Result<Response<ListMembersResponse>, Status> {
        let r = req.into_inner();
        // Resolve the tenant once so the roster and the stakeholder gate are read
        // from the same tenant even if the active database switches in between.
        let schema = self.active_schema().await;
        let args = serde_json::json!({"p_collection": r.collection_id});
        let (roster, gate) = tokio::join!(
            self.membership_call_for_schema(&schema, "list_members", args.clone()),
            async {
                match tokio::time::timeout(
                    STAKEHOLDER_GATE_TIMEOUT,
                    self.membership_call_for_schema(&schema, "stakeholder_gate_allows_me", args),
                )
                .await
                {
                    Ok(gate) => gate,
                    Err(_) => Err(Status::deadline_exceeded("stakeholder gate timed out")),
                }
            },
        );
        let body = roster?;
        let rows: Vec<serde_json::Value> = serde_json::from_str(&body)
            .map_err(|e| Status::internal(format!("decode list_members: {e}")))?;
        let members = rows
            .iter()
            .map(|m| Member {
                person_id: m
                    .get("person_node_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default()
                    .to_string(),
                permission: m
                    .get("permission")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default()
                    .to_string(),
            })
            .collect();
        Ok(Response::new(ListMembersResponse {
            members,
            stakeholder_gate_allows_caller: stakeholder_gate_outcome(gate),
        }))
    }

    async fn list_tenant_members(
        &self,
        _req: Request<ListTenantMembersRequest>,
    ) -> Result<Response<ListTenantMembersResponse>, Status> {
        // Tenant-wide roster (#284): all users of the active tenant with their
        // tenant role + admission status. A thin pass-through over the cloud
        // `list_tenant_members` RPC — the cloud gates who may read it.
        let body = self
            .membership_call("list_tenant_members", serde_json::json!({}))
            .await?;
        let rows: Vec<serde_json::Value> = serde_json::from_str(&body)
            .map_err(|e| Status::internal(format!("decode list_tenant_members: {e}")))?;
        let members = rows.iter().map(tenant_member_from_row).collect();
        Ok(Response::new(ListTenantMembersResponse { members }))
    }

    async fn set_tenant_role(
        &self,
        req: Request<SetTenantRoleRequest>,
    ) -> Result<Response<MembershipAck>, Status> {
        // Assign a tenant-wide role (owner / tenant-admin / member) via the cloud
        // `set_tenant_role` RPC. The cloud enforces the owner/admin predicates and
        // the exactly-one-owner invariant; the daemon only forwards the JWT + args.
        let r = req.into_inner();
        self.membership_call(
            "set_tenant_role",
            serde_json::json!({"p_person": r.person_id, "p_role": r.role}),
        )
        .await?;
        Ok(Response::new(MembershipAck {
            detail: "ok".into(),
        }))
    }

    async fn transfer_ownership(
        &self,
        req: Request<TransferOwnershipRequest>,
    ) -> Result<Response<MembershipAck>, Status> {
        // Transfer sole ownership to another member via the cloud
        // `transfer_ownership` RPC (preserves the exactly-one-owner invariant
        // atomically). Cloud-gated; daemon forwards only.
        let r = req.into_inner();
        self.membership_call(
            "transfer_ownership",
            serde_json::json!({"p_person": r.person_id}),
        )
        .await?;
        Ok(Response::new(MembershipAck {
            detail: "ok".into(),
        }))
    }

    /// Tenant-admission "initiate" half: any ACTIVE
    /// tenant member invites a new person by email. Two calls, in order:
    /// 1. Resolve the invitee's email to their stable Supabase uid via the
    ///    cloud-worker's `/admission/resolve-invitee` endpoint (service-role
    ///    backed — no tenant-schema RPC can do this). The worker re-checks the
    ///    caller's own active membership before touching the Admin API, so a
    ///    non-member never even reaches step 2.
    /// 2. Call the cloud `initiate_admission` RPC with the resolved uid — this
    ///    is the call that actually creates the pending PersonNode + pending
    ///    admission; the daemon adds no authorization of its own here either.
    ///
    /// Requires a Worker-brokered session (the email resolution step needs a
    /// Worker URL to call): the dev/test `--auto-signin` password-grant path,
    /// which bypasses the Worker entirely, cannot use this RPC.
    ///
    /// The schema is resolved exactly ONCE, up front, and that same string is
    /// threaded into BOTH the worker call and the `initiate_admission` RPC call
    /// (via `membership_call_for_schema`, not `membership_call`) — not
    /// re-resolved independently for each. `self.active_schema()` reflects
    /// whatever `self.active` holds *right now*; if the RPC call re-resolved it
    /// after the worker round-trip, a concurrent `ActivateDatabase`/`BindTenant`
    /// landing in that window could switch it to a different tenant, and the
    /// uid the worker just verified as an active member of tenant A would end up
    /// creating a pending admission in tenant B instead — a cross-tenant leak,
    /// not just a stale read. See `initiate_admission_pins_the_schema_across_the_two_network_calls`.
    async fn initiate_admission(
        &self,
        req: Request<InitiateAdmissionRequest>,
    ) -> Result<Response<InitiateAdmissionResponse>, Status> {
        let r = req.into_inner();
        let email = r.email.trim().to_string();
        if email.is_empty() {
            return Err(Status::invalid_argument("email is required"));
        }

        let jwt = self
            .token_store
            .current()
            .await
            .map(|t| t.access_token)
            .ok_or_else(|| Status::unauthenticated("not signed in"))?;
        let Some(worker_url) = self.last_worker_url.lock().await.clone() else {
            return Err(Status::failed_precondition(
                "inviting by email requires a Worker-brokered session (OAuth sign-in) — \
                 not available for this session",
            ));
        };
        // Resolved ONCE — see the doc comment above. Every use of `schema` below
        // must reuse this exact value; never call `self.active_schema()` again
        // within this handler.
        let schema = self.active_schema().await;

        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| Status::internal(format!("http client: {e}")))?;

        let uid = resolve_invitee_uid(&http, &worker_url, &jwt, &schema, &email).await?;

        let body = self
            .membership_call_for_schema(
                &schema,
                "initiate_admission",
                serde_json::json!({"p_invitee_uid": uid, "p_email": email}),
            )
            .await?;
        let v: serde_json::Value = serde_json::from_str(&body)
            .map_err(|e| Status::internal(format!("decode initiate_admission: {e}")))?;
        Ok(Response::new(InitiateAdmissionResponse {
            outcome: str_field(&v, "outcome"),
            person_node_id: str_field(&v, "person_node_id"),
            status: str_field(&v, "status"),
        }))
    }

    /// Tenant-admission "approve" half: an active tenant admin flips a pending
    /// admission to active, via the cloud `approve_admission` RPC. Thin
    /// JWT-forwarding call — the cloud enforces the admin gate server-side.
    async fn approve_admission(
        &self,
        req: Request<ApproveAdmissionRequest>,
    ) -> Result<Response<MembershipAck>, Status> {
        let r = req.into_inner();
        self.membership_call(
            "approve_admission",
            serde_json::json!({"p_person": r.person_id}),
        )
        .await?;
        Ok(Response::new(MembershipAck {
            detail: "ok".into(),
        }))
    }

    /// Tenant removal: an active tenant admin declines a pending admission or
    /// removes a member, via the cloud `remove_from_tenant` RPC. Named for the
    /// cloud RPC (not "DeclineAdmission") because it is not pending-only. Thin
    /// JWT-forwarding call — the cloud enforces the admin gate, the
    /// owner-is-not-removable rule and target existence (`P0002` → NOT_FOUND).
    async fn remove_from_tenant(
        &self,
        req: Request<RemoveFromTenantRequest>,
    ) -> Result<Response<MembershipAck>, Status> {
        let r = req.into_inner();
        self.membership_call(
            "remove_from_tenant",
            serde_json::json!({"p_person": r.person_id}),
        )
        .await?;
        Ok(Response::new(MembershipAck {
            detail: "ok".into(),
        }))
    }

    async fn list_joinable_collections(
        &self,
        _req: Request<ListJoinableCollectionsRequest>,
    ) -> Result<Response<ListJoinableCollectionsResponse>, Status> {
        let body = self
            .membership_call("list_joinable_collections", serde_json::json!({}))
            .await?;
        let rows: Vec<serde_json::Value> = serde_json::from_str(&body)
            .map_err(|e| Status::internal(format!("decode list_joinable_collections: {e}")))?;
        let collections = rows
            .iter()
            .map(|c| JoinableCollection {
                id: str_field(c, "id"),
                name: str_field(c, "name"),
                // `restricted` is a real SQL boolean from the RPC; default to
                // the safe side (needs a request) if it is somehow absent.
                restricted: c
                    .get("restricted")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(true),
            })
            .collect();
        Ok(Response::new(ListJoinableCollectionsResponse {
            collections,
        }))
    }

    async fn create_invite(
        &self,
        req: Request<CreateInviteRequest>,
    ) -> Result<Response<CreateInviteResponse>, Status> {
        let r = req.into_inner();
        let mut args =
            serde_json::json!({"p_collection": r.collection_id, "p_permission": r.permission});
        if !r.email.is_empty() {
            args["p_email"] = serde_json::Value::String(r.email);
        }
        if r.ttl_secs > 0 {
            args["p_ttl_secs"] = serde_json::Value::from(r.ttl_secs);
        }
        let body = self.membership_call("create_invite", args).await?;
        let code: String = serde_json::from_str(&body)
            .map_err(|e| Status::internal(format!("decode create_invite: {e}")))?;
        Ok(Response::new(CreateInviteResponse { code }))
    }

    async fn accept_invite(
        &self,
        req: Request<AcceptInviteRequest>,
    ) -> Result<Response<MembershipAck>, Status> {
        let r = req.into_inner();
        let body = self
            .membership_call("accept_invite", serde_json::json!({"p_code": r.code}))
            .await?;
        let collection: String = serde_json::from_str(&body).unwrap_or_default();
        Ok(Response::new(MembershipAck { detail: collection }))
    }

    async fn request_join(
        &self,
        req: Request<RequestJoinRequest>,
    ) -> Result<Response<RequestJoinResponse>, Status> {
        let r = req.into_inner();
        let body = self
            .membership_call(
                "request_join",
                serde_json::json!({"p_collection": r.collection_id}),
            )
            .await?;
        let request_id: String = serde_json::from_str(&body).unwrap_or_default();
        Ok(Response::new(RequestJoinResponse { request_id }))
    }

    async fn join_collection(
        &self,
        req: Request<JoinCollectionRequest>,
    ) -> Result<Response<MembershipAck>, Status> {
        let r = req.into_inner();
        self.membership_call(
            "join_collection",
            serde_json::json!({"p_collection": r.collection_id}),
        )
        .await?;
        Ok(Response::new(MembershipAck {
            detail: "ok".into(),
        }))
    }

    async fn approve_request(
        &self,
        req: Request<ApproveRequestRequest>,
    ) -> Result<Response<MembershipAck>, Status> {
        let r = req.into_inner();
        let mut args = serde_json::json!({"p_request_id": r.request_id});
        if !r.permission.is_empty() {
            args["p_permission"] = serde_json::Value::String(r.permission);
        }
        self.membership_call("approve_request", args).await?;
        Ok(Response::new(MembershipAck {
            detail: "ok".into(),
        }))
    }

    async fn list_invites(
        &self,
        req: Request<ListInvitesRequest>,
    ) -> Result<Response<ListInvitesResponse>, Status> {
        let r = req.into_inner();
        let body = self
            .membership_call(
                "list_invites",
                serde_json::json!({"p_collection": r.collection_id}),
            )
            .await?;
        let rows: Vec<serde_json::Value> = serde_json::from_str(&body)
            .map_err(|e| Status::internal(format!("decode list_invites: {e}")))?;
        let invites = rows
            .iter()
            .map(|v| Invite {
                id: str_field(v, "id"),
                code: str_field(v, "code"),
                email: str_field(v, "email"),
                permission: str_field(v, "permission"),
                expires_at: str_field(v, "expires_at"),
            })
            .collect();
        Ok(Response::new(ListInvitesResponse { invites }))
    }

    async fn list_requests(
        &self,
        req: Request<ListRequestsRequest>,
    ) -> Result<Response<ListRequestsResponse>, Status> {
        let r = req.into_inner();
        let body = self
            .membership_call(
                "list_requests",
                serde_json::json!({"p_collection": r.collection_id}),
            )
            .await?;
        let rows: Vec<serde_json::Value> = serde_json::from_str(&body)
            .map_err(|e| Status::internal(format!("decode list_requests: {e}")))?;
        let requests = rows
            .iter()
            .map(|v| JoinRequest {
                id: str_field(v, "id"),
                requested_by: str_field(v, "requested_by"),
                created_at: str_field(v, "created_at"),
            })
            .collect();
        Ok(Response::new(ListRequestsResponse { requests }))
    }

    async fn revoke_invite(
        &self,
        req: Request<RevokeInviteRequest>,
    ) -> Result<Response<MembershipAck>, Status> {
        let r = req.into_inner();
        self.membership_call(
            "revoke_invite",
            serde_json::json!({"p_invite_id": r.invite_id}),
        )
        .await?;
        Ok(Response::new(MembershipAck {
            detail: "ok".into(),
        }))
    }

    async fn get_identity(
        &self,
        _req: Request<GetIdentityRequest>,
    ) -> Result<Response<GetIdentityResponse>, Status> {
        // Caller identity — both fields are best-effort and may be empty
        // (bind not yet landed / signed out). The UI treats an empty
        // person_node_id as "role unknown" and hides admin controls, so this never
        // errors on an un-bound device. person id is the LOCAL bound pointer for
        // the ACTIVE database (ADR-053) — a switched database binds its identity
        // in its OWN per-database sync-state, not `self.sync_state` (always the
        // boot database's), so this must follow the active database the same way
        // `active_schema`/`active_node_service` do. email mirrors what the
        // status stream surfaces (`user_email_tx`).
        let person_node_id = self.active_bound_person_id().await.unwrap_or_default();
        let email = self.user_email_tx.borrow().clone();
        Ok(Response::new(GetIdentityResponse {
            person_node_id,
            email,
        }))
    }

    async fn list_tenant_memberships(
        &self,
        _req: Request<ListTenantMembershipsRequest>,
    ) -> Result<Response<ListTenantMembershipsResponse>, Status> {
        // Discovery-driven sign-in (#409): enumerate the caller's tenants and return
        // the 0/1/N selection hint. Requires a live session token — the control-plane
        // RPC keys on auth.uid(). A fetch failure is UNAVAILABLE (transient / the RPC
        // isn't deployed on this deployment yet), never a crash.
        use crate::pb::list_tenant_memberships_response::Selection;
        let Some(token) = self.token_store.current().await else {
            return Err(Status::unauthenticated("no session token — sign in first"));
        };
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| Status::internal(format!("http client: {e}")))?;
        let memberships = fetch_my_tenant_memberships(
            &http,
            &self.config.base_url,
            &self.config.anon_key,
            &token.access_token,
        )
        .await
        .map_err(|e| Status::unavailable(format!("my_tenant_memberships: {e}")))?;

        let infos: Vec<TenantMembershipInfo> = memberships.iter().map(membership_to_info).collect();
        let (selection, auto_selected) = match select_tenant(&memberships) {
            TenantSelection::NoWorkspace => (Selection::NoWorkspace, None),
            TenantSelection::AutoSelect(t) => (Selection::AutoSelect, Some(membership_to_info(&t))),
            TenantSelection::Picker(_) => (Selection::Picker, None),
        };
        Ok(Response::new(ListTenantMembershipsResponse {
            memberships: infos,
            selection: selection as i32,
            auto_selected,
        }))
    }

    async fn sign_out(
        &self,
        _req: Request<SignOutRequest>,
    ) -> Result<Response<SignOutResponse>, Status> {
        // Wipe the persisted refresh token from EVERY tenant-scoped OS keychain this
        // daemon could have written one to, so neither a restart nor a database
        // switch can silently resume this session (S6).
        self.do_sign_out().await;
        Ok(Response::new(SignOutResponse {}))
    }

    async fn enable_sync(
        &self,
        _req: Request<EnableSyncRequest>,
    ) -> Result<Response<EnableSyncResponse>, Status> {
        // Opt-in to cloud sync for the active database: flip the DatabaseSettingsNode
        // `sync_enabled` flag to true — the writer the Sync UI's consent variant
        // needs. The first-sync consent modal calls this once the user opts in, after
        // they have already signed in. Targets the ACTIVE database (ADR-053), so
        // enabling sync after a switch opts the switched database in, not the boot
        // one. Idempotent.
        let active = self
            .active_node_service()
            .await
            .map_err(|e| Status::internal(format!("resolve active database: {e}")))?;
        crate::sync_settings::set_sync_enabled(&active, true)
            .await
            .map_err(|e| Status::internal(format!("set sync_enabled: {e}")))?;
        // Kick the push sweep: because sign-in now precedes consent, the connection
        // is already live and its connect-time heal ran while sync was still
        // disabled (a no-op). Signal the orchestrator to sweep now so the existing
        // local graph uploads immediately instead of waiting for the next local
        // node-create or reconnect. Dropped harmlessly if no orchestrator is live
        // (signed out) — the next sign-in's connect-time heal covers it.
        self.enable_sync_tx.send_modify(|g| *g = g.wrapping_add(1));
        info!("EnableSync: sync_enabled=true for the active database");
        Ok(Response::new(EnableSyncResponse {}))
    }

    async fn activate_database(
        &self,
        req: Request<ActivateDatabaseRequest>,
    ) -> Result<Response<ActivateDatabaseResponse>, Status> {
        // Switch the cloud-sync session to follow the named database (ADR-053
        // single-active sync): deactivate the outgoing tenant's session and, if the
        // target is bound to a tenant, start a fresh one against it. An unknown id
        // is the caller's error (NOT_FOUND); a transient open/read failure is
        // INTERNAL.
        let db_id = req.into_inner().database_id;
        match self.activate(db_id).await {
            Ok((synced, schema)) => Ok(Response::new(ActivateDatabaseResponse { synced, schema })),
            Err(e) => {
                let msg = e.to_string();
                if msg.contains("unknown database") {
                    Err(Status::not_found(msg))
                } else {
                    Err(Status::internal(format!("activate database: {msg}")))
                }
            }
        }
    }

    async fn bind_tenant(
        &self,
        req: Request<BindTenantRequest>,
    ) -> Result<Response<BindTenantResponse>, Status> {
        // Bind a local database to a cloud tenant and sync it (ADR-053). Unknown id
        // is the caller's error (NOT_FOUND); a write/open failure is INTERNAL.
        let BindTenantRequest {
            database_id,
            schema,
            collection,
        } = req.into_inner();
        match self.bind_tenant(database_id, schema, collection).await {
            Ok((synced, schema)) => Ok(Response::new(BindTenantResponse { synced, schema })),
            Err(e) => {
                let msg = e.to_string();
                // Check the invariant message first: it embeds the conflicting
                // database's user-chosen name, which could itself contain another
                // marker phrase (e.g. a database named "unknown database …").
                if msg.contains("already bound to database") {
                    Err(Status::failed_precondition(msg))
                } else if msg.contains("requires a non-empty collection") {
                    Err(Status::invalid_argument(msg))
                } else if msg.contains("unknown database") {
                    Err(Status::not_found(msg))
                } else {
                    Err(Status::internal(format!("bind tenant: {msg}")))
                }
            }
        }
    }
}

impl CloudSyncSvc {
    /// The tenant schemas whose keychain this daemon can still name as holding a
    /// persisted session (ADR-053 multi-database). Empty schemas (local-only
    /// databases) are dropped and the result is deduplicated.
    ///
    /// Sign-out has to clear all of them, not just the boot one. A session persists
    /// its rotating refresh token under the tenant of the database it syncs —
    /// `OrchestratorHandles::persist_session` keys the keychain service on the
    /// *session's* schema — and [`CloudSyncSvc::activate`] deliberately resumes from
    /// the target tenant's keychain when the token store is empty. A switched
    /// database's surviving item would therefore re-authenticate the account the
    /// user just signed out of, with no credential prompt.
    ///
    /// Sources, because no single one is sufficient:
    /// - the **tenant ledger** — every tenant this daemon has started a session for,
    ///   in this process and in every earlier one. It covers a database that was
    ///   switched away from (which the live session no longer names), a session from
    ///   an earlier run (which this process has no memory of), and — because it is
    ///   file-backed and pruned only on a successful wipe — a database that has since
    ///   been unbound or dropped from the registry, which nothing else can name at
    ///   all;
    /// - the boot config's tenant — the session an interactive sign-in or a boot
    ///   resume runs under, and the daemon's fallback when nothing is active;
    /// - every registered database's bound tenant — covers a database bound by an
    ///   earlier run whose session this daemon has never started, so no `begin` ever
    ///   recorded it;
    /// - the live session's tenant. Deliberately redundant: today its only writer
    ///   with a non-empty schema is `SessionRegistrar::begin`, which already records
    ///   into the ledger. It is read anyway so that a future path which sets the
    ///   active session without going through the registrar cannot quietly drop a
    ///   tenant out of sign-out's reach. One extra mutex acquisition on a rare RPC.
    ///
    /// The sources overlap heavily; the union is taken because each covers a case the
    /// others structurally cannot, and over-inclusion is free — deleting an absent
    /// keychain item is a documented no-op.
    ///
    /// Bindings come from the registry mirror rather than from opening each
    /// database: the mirror exists precisely so a database's bound tenant can be
    /// named *before* it is opened (ADR-053), and opening is not something sign-out
    /// may do — a registry entry whose file is missing would be materialized as a
    /// fresh empty database by the open.
    async fn persisted_session_schemas(&self) -> Vec<String> {
        let mut schemas: BTreeSet<String> = self.tenant_ledger.lock().await.schemas().clone();
        schemas.insert(self.config.schema.clone());
        if let Some(active) = self.active.lock().await.as_ref() {
            schemas.insert(active.schema.clone());
        }
        schemas.extend(
            self.manager
                .list()
                .await
                .databases
                .into_iter()
                .filter_map(|listing| {
                    crate::sync_settings::registry_bound_schema(&listing.entry.extensions)
                        .map(str::to_string)
                }),
        );
        schemas.into_iter().filter(|s| !s.is_empty()).collect()
    }

    /// Sign-out core (S6). Drops the in-memory token (→ the loop's Step 1 requires a
    /// fresh sign-in), clears the persisted refresh token of every tenant
    /// [`Self::persisted_session_schemas`] can name, clears the surfaced identity,
    /// signals the live connection to tear down, and reflects AUTH_REQUIRED
    /// immediately.
    ///
    /// Secret stores come from the service's injected factory, so a test drives the
    /// whole thing against in-memory stores instead of the real OS keychain.
    ///
    /// Acquires `CloudSyncSvc::transition_lock` (see its doc in `mod.rs`) for its
    /// entire body, so a concurrent `ActivateDatabase` can never read a tenant's
    /// persisted session while this is mid-wipe, and can never re-arm a session
    /// for a tenant this has already wiped and pruned. Whichever of `SignOut` and
    /// `ActivateDatabase` starts first runs to completion before the other is let
    /// past the lock.
    pub(super) async fn do_sign_out(&self) {
        let _transition = self.transition_lock.lock().await;
        self.do_sign_out_locked().await;
    }

    /// [`Self::do_sign_out`]'s body. Assumes the transition lock is already held
    /// by the caller.
    async fn do_sign_out_locked(&self) {
        // User-initiated revoke (S-06): BEFORE wiping local state, best-effort tell
        // the IdP to invalidate this session's refresh token so a token captured
        // before sign-out (keychain read, memory dump) can't keep minting access
        // JWTs afterward. This is distinct from the existing *server-driven* revoke
        // (a dead refresh token triggers the local wipe); this is the *user-initiated*
        // path the user's "I signed out, my token is dead" mental model expects.
        // Non-fatal by design — an offline sign-out (or an IdP outage) must still
        // clear local state below.
        if let Some(access_token) = self.token_store.current().await.map(|t| t.access_token) {
            self.revoke_session_at_idp(&access_token).await;
        }

        // Drop the in-memory token FIRST, then wipe the persisted copies. Order is
        // load-bearing: `persist_session` writes the keychain from whatever
        // `token_store.current()` holds, and the live session's in-session refresh
        // runs concurrently on its own task — so wiping the keychain while the store
        // is still populated leaves a window in which a refresh that lands mid-wipe
        // re-persists the very credential being destroyed. With the store emptied
        // first, `persist_session` finds no refresh token and writes nothing.
        self.token_store.clear().await;
        // Every tenant, not just the boot one: a database switched into under
        // ADR-053 persists its own tenant-scoped copy of the rotating refresh
        // token, and the switch path resumes from it. A failed delete is logged and
        // the sweep continues — one unreachable tenant must not strand the others,
        // but it must not pass silently either: it means a live credential survived.
        let mut destroyed: Vec<String> = Vec::new();
        for schema in self.persisted_session_schemas().await {
            let store = self.secrets.store_for(&schema);
            if let Err(e) = crate::auth::session::clear(&*store, &self.config.user_id) {
                error!(
                    error = %e,
                    tenant = %schema,
                    "SignOut: could not delete this tenant's persisted session — a refresh \
                     token may still be resumable for it"
                );
                continue;
            }
            // Confirm by reading back, rather than trusting that the delete returned
            // `Ok`. Only a store that reports the item ABSENT proves the credential is
            // gone; a read that errors, or that still finds the item, leaves the tenant
            // recorded so the next sign-out retries it. This is the difference between
            // "we asked" and "it is gone", and only the second may drop a name.
            match store.get(&self.config.user_id) {
                Ok(None) => destroyed.push(schema),
                Ok(Some(_)) => error!(
                    tenant = %schema,
                    "SignOut: this tenant's persisted session survived a delete that \
                     reported success — a refresh token may still be resumable for it"
                ),
                Err(e) => warn!(
                    error = %e,
                    tenant = %schema,
                    "SignOut: could not confirm this tenant's persisted session was \
                     destroyed; keeping it recorded so the next sign-out retries it"
                ),
            }
        }
        // Prune the ledger down to the tenants whose credential is provably gone. One
        // whose delete failed — or could not be confirmed — still holds a live
        // credential, so it stays recorded and the next sign-out retries it.
        //
        // Best-effort in both directions: a failed prune only costs a redundant delete
        // of an absent item later, and must never fail the sign-out.
        //
        // Safe against a concurrent `ActivateDatabase` now that sign-out and
        // activate are serialised against each other (the transition lock
        // `do_sign_out`'s caller holds for this whole function — see its doc):
        // no activation can read a tenant's item, seed the token bus, or start an
        // orchestrator while this loop is running, so nothing can re-persist a
        // credential after this loop has passed and pruned it.
        {
            let pruned = self.tenant_ledger.lock().await.forget(&destroyed);
            if let Err(e) = pruned {
                warn!(error = %e, "SignOut: pruning the persisted-tenant ledger failed");
            }
        }
        // Clear the local identity binding too (S1 invariant 3): a complete
        // sign-out returns the device to the un-provisioned state, so a *different*
        // user's next sign-in re-runs the bind/adopt path instead of being
        // short-circuited by `ensure_identity_bound`'s `bound_person_id` guard (which
        // would otherwise leave the device identified as the previous user — the
        // who-am-i split 1a fixed).
        {
            let mut st = self.sync_state.lock().await;
            st.clear_bound_person_id();
            if let Err(e) = st.save() {
                warn!(error = %e, "SignOut: persisting cleared bound_person_id failed");
            }
        }
        let _ = self.user_email_tx.send(String::new());
        self.signout_tx.send_modify(|g| *g = g.wrapping_add(1));
        let _ = self
            .auth_state_tx
            .send(crate::auth::AuthState::ReauthRequired {
                reason: crate::auth::ReauthReason::NeverAuthenticated,
            });
        let _ = self.status_tx.send(SyncStatusEvent {
            state: PbState::AuthRequired as i32,
            detail: "signed out".into(),
            ..Default::default()
        });
        // Reflect signed-out on the ACTIVE database's DatabaseSettingsNode so the
        // Sync UI variant leaves `connected`. `sync_enabled` stays true (the user
        // opted in; they're just signed out), so the variant becomes `sign-in`.
        //
        // It has to be the active database, not `self.node_service` (the boot one):
        // under ADR-053 single-active sync the orchestrator writes `connected` on the
        // database ITS session runs against, so after a switch the boot database was
        // never `connected` while the switched one is — reverting the boot one would
        // leave the switched database's Collaboration surface unlocked for a session
        // that no longer exists. `deactivate` already covers every database switched
        // AWAY from; the one active at this moment is the gap.
        //
        // A resolve failure is logged rather than propagated: sign-out has already
        // destroyed the credentials by this point and must report success, and the
        // stale flag is corrected by the next activate/deactivate.
        //
        // Note the asymmetry it introduces: where the old code always reverted the
        // boot database, this reverts nothing if the active database cannot be
        // resolved — reachable, since removing a database from the registry does not
        // clear the active-session slot. Falling back to the boot database would
        // contradict `active_node_service`'s contract (never silently mutate a
        // database other than the one asked for) and would buy nothing: a switch away
        // from the boot database already reverted it through `deactivate`.
        match self.active_node_service().await {
            Ok(ns) => {
                if let Err(e) = crate::sync_settings::set_auth_status(&ns, "local").await {
                    warn!(error = %e, "SignOut: reflecting auth_status=local failed");
                }
            }
            Err(e) => {
                warn!(error = %e, "SignOut: could not resolve the active database to reflect auth_status=local")
            }
        }
        // Clear the active-session slot too, now that the reflect-auth_status step
        // above has used it to find the right database: a signed-out daemon must
        // not keep advertising a live session. Cancelling the child token here is
        // immediate and redundant with `signout_tx` above (belt-and-suspenders,
        // not load-bearing on its own), but clearing the slot itself is — without
        // it, `activate`'s idempotent no-op check and every other reader of
        // `active` would keep seeing a database as "still syncing" for a session
        // sign-out has already destroyed the credential of, until the next
        // `activate`/`deactivate` happens to overwrite it. Taken directly rather
        // than through `deactivate_locked` (which would send its own Disconnected
        // status event, clobbering the AuthRequired one sent above/below it in a
        // `watch` channel's last-write-wins semantics) and rather than through
        // `SessionRegistrar::begin_local_only` (which would record the database as
        // still "active but local-only" — wrong; sign-out leaves no database
        // recorded active at all).
        if let Some(session) = self.active.lock().await.take() {
            if let Some(c) = session.cancel {
                c.cancel();
            }
        }
        info!("SignOut: cleared in-memory + persisted session; awaiting re-sign-in");
    }

    /// Best-effort POST to the IdP's `/auth/v1/logout?scope=global` to revoke the
    /// current session's refresh token (and its siblings) at the server. Never
    /// returns an error: sign-out must proceed whether the network is down, the
    /// IdP is unreachable, or the token is already expired — this only tightens
    /// the window, so any outcome other than success is logged and swallowed.
    async fn revoke_session_at_idp(&self, access_token: &str) {
        let base = self.config.base_url.trim_end_matches('/');
        let url = format!("{base}/auth/v1/logout?scope=global");
        let http = match reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
        {
            Ok(c) => c,
            Err(e) => {
                warn!(error = %e, "SignOut: building http client for IdP logout failed; continuing local wipe");
                return;
            }
        };
        match http
            .post(&url)
            .header("apikey", &self.config.anon_key)
            .header(
                reqwest::header::AUTHORIZATION,
                format!("Bearer {access_token}"),
            )
            .send()
            .await
        {
            Ok(resp) if resp.status().is_success() => {
                info!("SignOut: revoked session at IdP (/auth/v1/logout, scope=global)");
            }
            Ok(resp) => {
                warn!(status = %resp.status(), "SignOut: IdP /logout returned non-success; continuing local wipe");
            }
            Err(e) => {
                warn!(error = %e, "SignOut: IdP /logout request failed (offline?); continuing local wipe");
            }
        }
    }

    /// Forward a membership operation to its cloud `/rpc/<rpc>` as the signed-in
    /// user (M5), mapping the outcome to a precise gRPC status:
    /// UNAUTHENTICATED if not signed in; a transport failure → UNAVAILABLE
    /// (retryable); and a PostgREST error code →
    /// `42501`→PERMISSION_DENIED (gate rejection — NOT a retryable fault),
    /// `23514`→FAILED_PRECONDITION (last-admin protection),
    /// `22023`→INVALID_ARGUMENT (bad permission / invalid-or-expired code / no such
    /// request), `P0002`→NOT_FOUND (no such tenant identity); anything else →
    /// INTERNAL. On success returns the raw body.
    pub(super) async fn membership_call(
        &self,
        rpc: &str,
        args: serde_json::Value,
    ) -> Result<String, Status> {
        // Target the active tenant's schema (ADR-053): a membership operation after
        // a database switch must hit the switched tenant, not the boot one.
        let schema = self.active_schema().await;
        self.membership_call_for_schema(&schema, rpc, args).await
    }

    /// [`Self::membership_call`]'s body, taking the target schema as an explicit
    /// argument instead of resolving it internally. Every caller that ALSO makes
    /// another awaited network call using the same schema (`initiate_admission`'s
    /// worker round-trip, `list_members`' stakeholder gate) must resolve the schema ONCE, up
    /// front, and pass that same string to both calls — resolving it separately in
    /// each (the bug `membership_call` alone used to reproduce here) leaves a
    /// window in which a concurrent `ActivateDatabase`/`BindTenant` swaps
    /// `self.active` between the two calls, so the second call could silently
    /// target a DIFFERENT tenant than the one the first call was authorized
    /// against — a cross-tenant leak, not just a stale read. `self.active_schema()`
    /// re-resolves on every call and is NOT held across an await, so nothing else
    /// pins it; the caller is what has to.
    pub(super) async fn membership_call_for_schema(
        &self,
        schema: &str,
        rpc: &str,
        args: serde_json::Value,
    ) -> Result<String, Status> {
        let jwt = self
            .token_store
            .current()
            .await
            .map(|t| t.access_token)
            .ok_or_else(|| Status::unauthenticated("not signed in"))?;
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| Status::internal(format!("http client: {e}")))?;
        let (status, body) = nodespace_sync::pull::membership::call_membership_rpc(
            &http,
            &self.config.base_url,
            &self.config.anon_key,
            schema,
            &jwt,
            rpc,
            &args,
        )
        .await
        .map_err(|e| Status::unavailable(format!("{rpc}: {e}")))?;
        if (200..300).contains(&status) {
            return Ok(body);
        }
        // PostgREST error: { "code": "<SQLSTATE>", "message": "...", ... }.
        let err: serde_json::Value = serde_json::from_str(&body).unwrap_or_default();
        let code = err.get("code").and_then(|c| c.as_str()).unwrap_or_default();
        let msg = err
            .get("message")
            .and_then(|m| m.as_str())
            .map(str::to_string)
            .unwrap_or_else(|| format!("{rpc}: HTTP {status}"));
        Err(match code {
            "42501" => Status::permission_denied(msg),
            "23514" => Status::failed_precondition(msg),
            "22023" => Status::invalid_argument(msg),
            "P0002" => Status::not_found(msg),
            _ => Status::internal(format!("{rpc} (HTTP {status}, code {code}): {msg}")),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::TokenEntry;
    use chrono::Duration as ChronoDuration;
    use nodespace_core::NodeService;
    use nodespace_sync::state::{PersistedTenantLedger, SyncStateManager};
    use std::sync::Arc;
    use tokio::sync::Mutex;
    use tokio_util::sync::CancellationToken;

    // S2: the list_invites / list_requests handlers map PostgREST rows into
    // proto messages via `str_field`. Assert that mapping tolerates absent/null
    // fields (a bearer invite has no email; an invite may never expire) so a
    // sparse row never panics or drops the whole listing.
    #[test]
    fn str_field_reads_present_and_defaults_missing() {
        let row = serde_json::json!({
            "id": "11111111-1111-1111-1111-111111111111",
            "code": "abc",
            "email": null,          // bearer code — no bound email
            "permission": "modify",
        });
        let inv = Invite {
            id: str_field(&row, "id"),
            code: str_field(&row, "code"),
            email: str_field(&row, "email"),
            permission: str_field(&row, "permission"),
            expires_at: str_field(&row, "expires_at"), // key absent — never expires
        };
        assert_eq!(inv.id, "11111111-1111-1111-1111-111111111111");
        assert_eq!(inv.code, "abc");
        assert_eq!(inv.email, ""); // null → ""
        assert_eq!(inv.permission, "modify");
        assert_eq!(inv.expires_at, ""); // absent → ""
    }

    #[test]
    fn join_request_row_maps_fields() {
        let row = serde_json::json!({
            "id": "22222222-2222-2222-2222-222222222222",
            "requested_by": "person-alice",
            "created_at": "2026-07-02T00:00:00Z",
        });
        let jr = JoinRequest {
            id: str_field(&row, "id"),
            requested_by: str_field(&row, "requested_by"),
            created_at: str_field(&row, "created_at"),
        };
        assert_eq!(jr.requested_by, "person-alice");
        assert_eq!(jr.created_at, "2026-07-02T00:00:00Z");
    }

    // Collection discovery: the list_joinable_collections handler maps each
    // PostgREST row into a JoinableCollection. `restricted` is a real SQL
    // boolean (the cloud RPC COALESCEs the absent property to false), so an
    // open collection reads false and a restricted one reads true; a missing
    // flag defaults to the safe side (needs a request).
    #[test]
    fn joinable_collection_row_maps_fields() {
        let open = serde_json::json!({
            "id": "c-open",
            "name": "Marketing",
            "restricted": false,
        });
        let jc = JoinableCollection {
            id: str_field(&open, "id"),
            name: str_field(&open, "name"),
            restricted: open
                .get("restricted")
                .and_then(|v| v.as_bool())
                .unwrap_or(true),
        };
        assert_eq!(jc.id, "c-open");
        assert_eq!(jc.name, "Marketing");
        assert!(!jc.restricted);

        let restricted = serde_json::json!({ "id": "c-r", "name": "Legal", "restricted": true });
        assert!(restricted
            .get("restricted")
            .and_then(|v| v.as_bool())
            .unwrap_or(true));

        // Missing flag → defaults to restricted (safe side).
        let sparse = serde_json::json!({ "id": "c-x", "name": "?" });
        assert!(sparse
            .get("restricted")
            .and_then(|v| v.as_bool())
            .unwrap_or(true));
    }

    /// Regression guard (ADR-045: do not sync embeddings). The cloud `embeddings`
    /// table caused a cursorless full-table pull every 15s (~140 GB egress). We
    /// deleted the pull/push sweeps outright; embeddings are regenerated locally
    /// from synced node content. This pins the sync/subscription surface to
    /// nodes+relationships only so an embedding sweep can't silently return.
    #[test]
    fn sync_tables_exclude_embeddings() {
        assert_eq!(super::super::SYNC_TABLES, &["nodes", "relationships"]);
        assert!(
            !super::super::SYNC_TABLES.contains(&"embeddings"),
            "embeddings must never be a synced/subscribed table (ADR-045)"
        );
    }

    fn make_test_config() -> super::super::SyncConfig {
        super::super::SyncConfig {
            base_url: "https://127.0.0.1:1".into(),
            anon_key: "anon".into(),
            schema: "tenant_demo".into(),
            collection: "c0000000-0000-0000-0000-000000000001".into(),
            user_id: "alice".into(),
            #[cfg(debug_assertions)]
            email: "alice@example.com".into(),
            #[cfg(debug_assertions)]
            password: "pw".into(),
            #[cfg(debug_assertions)]
            access_token: String::new(),
        }
    }

    #[test]
    fn config_carries_supabase_fields() {
        let c = make_test_config();
        assert_eq!(c.schema, "tenant_demo");
        assert!(c.base_url.starts_with("https://"));
    }

    /// A `DatabaseManager` over an isolated temp registry with a throwaway
    /// default database registered. The model-less shared services skip all
    /// embedding wiring, so this is cheap. Returns the default id.
    async fn test_manager(
        dir: &std::path::Path,
    ) -> (Arc<nodespace_daemon::DatabaseManager>, String) {
        use nodespace_daemon::{build_shared_services, DatabaseManager};
        let (shared, _model_task) =
            build_shared_services(crate::sync_settings::daemon_extensions())
                .await
                .unwrap();
        let manager = Arc::new(
            DatabaseManager::load(dir.join("databases.toml"), shared.context)
                .await
                .unwrap(),
        );
        let default_id = manager
            .ensure_default_registered("Default".into(), dir.join("manager-default.db"))
            .await
            .unwrap();
        (manager, default_id.to_string())
    }

    /// Build a `CloudSyncSvc` over a fresh temp SQLite DB, with in-memory secret
    /// stores and a tenant ledger inside `dir` so nothing touches the real keychain
    /// or the real `~/.nodespace`. Returns the temp dir too so both outlive the
    /// service — and so a test can "restart" the daemon over the same state via
    /// [`restart_svc`].
    async fn make_test_svc() -> (CloudSyncSvc, tempfile::TempDir) {
        use crate::auth::keychain::InMemoryStoreFactory;
        use nodespace_core::SqliteStore;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let (manager, default_id) = test_manager(dir.path()).await;
        let sync_state = SyncStateManager::load(dir.path().join("state.json")).unwrap();
        let ledger = PersistedTenantLedger::load(dir.path().join("tenants.json"));
        let svc = CloudSyncSvc::new(
            make_test_config(),
            ns,
            manager,
            default_id,
            super::super::LocalState {
                sync_state: Arc::new(Mutex::new(sync_state)),
                tenant_ledger: Arc::new(Mutex::new(ledger)),
                state_root: dir.path().to_path_buf(),
            },
            CancellationToken::new(),
        )
        .with_secret_stores(Arc::new(InMemoryStoreFactory::default()));
        (svc, dir)
    }

    /// The next daemon run over the same machine state: the same registry, the same
    /// secret stores (an OS keychain survives a restart) and the same on-disk tenant
    /// ledger — but a brand-new service, so its in-memory ledger is whatever the file
    /// holds and its active-session slot starts empty.
    ///
    /// This is the state the reported failures are reached from, and the only way to
    /// exercise a durable record honestly: clearing an in-process set by hand would be
    /// asserting against a model of a restart rather than a restart.
    ///
    /// It does not stop `prev`'s orchestrators — they run on `prev`'s own cancel
    /// token, which a real restart would have taken down with the process. Every
    /// caller here reaches a quiesced `prev` first, by deactivating or by unbinding
    /// (which deactivates), and the assertion below holds them to it.
    async fn restart_svc(prev: &CloudSyncSvc, dir: &std::path::Path) -> CloudSyncSvc {
        assert!(
            prev.active
                .lock()
                .await
                .as_ref()
                .is_none_or(|s| s.cancel.is_none()),
            "restart_svc models a process restart: quiesce the previous service first, \
             or its orchestrator keeps running alongside the new one"
        );
        let sync_state = SyncStateManager::load(dir.join("state.json")).unwrap();
        let ledger = PersistedTenantLedger::load(dir.join("tenants.json"));
        CloudSyncSvc::new(
            prev.config.clone(),
            prev.node_service.clone(),
            prev.manager.clone(),
            prev.default_db_id.clone(),
            super::super::LocalState {
                sync_state: Arc::new(Mutex::new(sync_state)),
                tenant_ledger: Arc::new(Mutex::new(ledger)),
                state_root: dir.to_path_buf(),
            },
            CancellationToken::new(),
        )
        .with_secret_stores(prev.secrets.clone())
    }

    /// Sign-out wipes the keychain item. A live session persists the
    /// rotating refresh token in the tenant-scoped OS keychain; sign-out
    /// must delete that item (via the injected store) so no credential
    /// lingers for a restart to silently resume.
    #[tokio::test]
    async fn sign_out_wipes_persisted_keychain_item() {
        let (svc, _dir) = make_test_svc().await;

        let boot = svc.secrets.store_for(&svc.config.schema);
        crate::auth::session::save(&*boot, &svc.config.user_id, "rt", "http://w").unwrap();
        assert!(
            boot.get(&svc.config.user_id).unwrap().is_some(),
            "precondition: refresh token persisted"
        );

        svc.do_sign_out().await;

        assert!(
            boot.get(&svc.config.user_id).unwrap().is_none(),
            "sign-out deletes the keychain item → nothing to auto-resume"
        );
    }

    /// Security regression: sign-out must destroy the persisted session of EVERY
    /// registered database, not just the boot one.
    ///
    /// Under ADR-053 a switched database persists its rotating refresh token under
    /// its OWN tenant's keychain service, and `activate` resumes from that item
    /// whenever the in-memory token store is empty. Wiping only the boot tenant
    /// therefore leaves a live credential behind that a later switch (or a restart
    /// plus a switch) silently re-authenticates with — the signed-out account comes
    /// back with no prompt.
    ///
    /// Covers both halves of the failure: a database switched INTO and still active
    /// at sign-out, and one switched away from earlier in the run (which the live
    /// session no longer names, so only the registry enumeration can reach it).
    #[tokio::test]
    async fn sign_out_wipes_every_registered_databases_keychain_session() {
        let (svc, dir) = make_test_svc().await;

        // Two more databases, each bound to its own tenant. `bind_tenant` activates
        // on bind, so binding B then C leaves C active and B switched-away.
        for (name, schema) in [("B", "tenant_b"), ("C", "tenant_c")] {
            let entry = svc
                .manager
                .create(name.into(), Some(dir.path().join(format!("{name}.db"))))
                .await
                .unwrap();
            svc.bind_tenant(entry.id.to_string(), schema.into(), format!("c-{schema}"))
                .await
                .unwrap();
        }
        assert_eq!(
            svc.active_schema().await,
            "tenant_c",
            "precondition: a non-boot database owns the live session"
        );

        // All three tenants hold a persisted session: the boot one from the original
        // sign-in, B's and C's from the rotations their sessions persisted.
        let seeded: Vec<_> = [svc.config.schema.as_str(), "tenant_b", "tenant_c"]
            .into_iter()
            .map(|schema| {
                let store = svc.secrets.store_for(schema);
                crate::auth::session::save(&*store, &svc.config.user_id, "rt", "http://w").unwrap();
                (schema.to_string(), store)
            })
            .collect();

        svc.do_sign_out().await;

        for (schema, store) in &seeded {
            assert!(
                store.get(&svc.config.user_id).unwrap().is_none(),
                "sign-out left {schema}'s persisted refresh token behind — activate() \
                 would resume from it and silently re-authenticate the signed-out account"
            );
        }

        svc.deactivate_locked().await; // stop the parked orchestrator task
    }

    /// The registry-mirror leg carries the one case the tenant ledger cannot: a
    /// database that is *bound* but whose session no run of this daemon has ever
    /// started, so no `begin` ever recorded it. It is not the live session either,
    /// which leaves the registry as the only thing naming its tenant.
    ///
    /// Modelled by mirroring a binding WITHOUT activating it — what a fresh daemon
    /// sees on boot for a database bound elsewhere, or bound and then never switched
    /// into. A session started by an earlier *run* is a different case, and belongs
    /// to the ledger rather than here.
    #[tokio::test]
    async fn sign_out_wipes_a_tenant_only_the_registry_still_names() {
        let (svc, dir) = make_test_svc().await;
        let entry = svc
            .manager
            .create("Prior".into(), Some(dir.path().join("prior.db")))
            .await
            .unwrap();
        svc.manager
            .set_extensions(
                &entry.id,
                &crate::sync_settings::registry_binding_entries(
                    Some("tenant_prior".into()),
                    Some("c-prior".into()),
                ),
            )
            .await
            .unwrap();

        // No session was ever started for it by this daemon, and it is not active —
        // the registry mirror is the only thing that names its tenant.
        assert!(
            svc.tenant_ledger.lock().await.schemas().is_empty(),
            "precondition: no session recorded, this run or any earlier one"
        );
        assert!(
            svc.active.lock().await.is_none(),
            "precondition: no live session"
        );

        let prior = svc.secrets.store_for("tenant_prior");
        crate::auth::session::save(&*prior, &svc.config.user_id, "rt", "http://w").unwrap();

        svc.do_sign_out().await;

        assert!(
            prior.get(&svc.config.user_id).unwrap().is_none(),
            "a tenant named only by the registry — a session from an earlier daemon run — \
             must still be cleared, or a restart plus a switch resumes it"
        );
    }

    /// The registry mirror alone is not a complete list of the tenants a session
    /// could have been persisted under: a database whose node is bound but whose
    /// mirror was never written (a bind whose mirror write failed) still starts a
    /// session when activated, because `activate` reads the authoritative binding.
    /// Sign-out must reach that tenant too — so it also clears every tenant the
    /// ledger records a session for, including one this run has since switched away
    /// from. Pins the ledger leg within a single process; the restart tests below
    /// pin its durability.
    #[tokio::test]
    async fn sign_out_wipes_a_session_tenant_the_registry_mirror_never_recorded() {
        let (svc, dir) = make_test_svc().await;
        let entry = svc
            .manager
            .create("Unmirrored".into(), Some(dir.path().join("unmirrored.db")))
            .await
            .unwrap();

        // Bind on the node only — the registry mirror stays empty, so the tenant is
        // invisible to a registry-driven enumeration.
        let unmirrored_ns = svc
            .manager
            .get_or_open(&entry.id)
            .await
            .unwrap()
            .node_service_grpc
            .node_service();
        crate::sync_settings::set_bound_tenant(&unmirrored_ns, "tenant_unmirrored", "c-u")
            .await
            .unwrap();
        let (synced, schema) = svc.activate(entry.id.to_string()).await.unwrap();
        assert!(synced);
        assert_eq!(schema, "tenant_unmirrored");
        assert!(
            svc.manager.list().await.databases.iter().all(|l| {
                crate::sync_settings::registry_bound_schema(&l.entry.extensions).is_none()
            }),
            "precondition: no registry entry names this tenant"
        );

        // Switch away, so the live session no longer names it either.
        svc.deactivate_locked().await;

        let orphan = svc.secrets.store_for("tenant_unmirrored");
        crate::auth::session::save(&*orphan, &svc.config.user_id, "rt", "http://w").unwrap();

        svc.do_sign_out().await;

        assert!(
            orphan.get(&svc.config.user_id).unwrap().is_none(),
            "a tenant this daemon started a session for must be cleared even when no \
             registry entry and no live session names it"
        );
    }

    /// Security regression (UI state): sign-out must revert `auth_status` on the
    /// database whose session is actually live, not unconditionally on the boot one.
    ///
    /// Under ADR-053 single-active sync the orchestrator writes `connected` on the
    /// `DatabaseSettingsNode` of the database ITS session runs against. After a
    /// switch that is the switched database — so reverting the boot database (which
    /// was never `connected`) leaves the switched one advertising a session that no
    /// longer exists, and the Sync UI variant machine keeps its
    /// Collaboration/admin surface unlocked.
    #[tokio::test]
    async fn sign_out_reverts_auth_status_on_the_database_that_is_actually_active() {
        let (svc, dir) = make_test_svc().await;

        let entry = svc
            .manager
            .create("Switched".into(), Some(dir.path().join("switched.db")))
            .await
            .unwrap();
        svc.bind_tenant(entry.id.to_string(), "tenant_b".into(), "c-b".into())
            .await
            .unwrap();
        assert_eq!(
            svc.active_or_default_db_id().await,
            entry.id.to_string(),
            "precondition: the switched database owns the live session"
        );

        // What a connected session leaves behind on the database it syncs.
        let switched_ns = svc
            .manager
            .get_or_open(&entry.id)
            .await
            .unwrap()
            .node_service_grpc
            .node_service();
        crate::sync_settings::set_auth_status(&switched_ns, "connected")
            .await
            .unwrap();

        svc.do_sign_out().await;

        assert_eq!(
            crate::sync_settings::get_auth_status(&switched_ns)
                .await
                .unwrap(),
            "local",
            "sign-out left the ACTIVE database showing connected — the Sync UI keeps \
             the Collaboration surface unlocked for a session that no longer exists"
        );

        svc.deactivate_locked().await; // stop the parked orchestrator task
    }

    /// Implementation-notes regression (sync#464): sign-out must clear the
    /// active-session slot itself, not just the credentials it names. Before this
    /// fix, `do_sign_out` wiped every persisted keychain item but left
    /// `CloudSyncSvc::active` pointing at whatever database was switched to, cancel
    /// token and all — so a signed-out daemon kept advertising a live session to
    /// every later reader of `active` (`activate`'s idempotent no-op check among
    /// them) until the next `activate`/`deactivate` happened to overwrite it.
    #[tokio::test]
    async fn sign_out_clears_the_active_session_slot() {
        let (svc, dir) = make_test_svc().await;

        let entry = svc
            .manager
            .create("Switched".into(), Some(dir.path().join("switched.db")))
            .await
            .unwrap();
        svc.bind_tenant(entry.id.to_string(), "tenant_b".into(), "c-b".into())
            .await
            .unwrap();
        assert!(
            svc.active.lock().await.is_some(),
            "precondition: a database is recorded active"
        );

        svc.do_sign_out().await;

        assert!(
            svc.active.lock().await.is_none(),
            "a signed-out daemon must not keep advertising a live session — the active \
             slot must be cleared, not just the credential it named"
        );
    }

    /// SECURITY (durable record): unbinding a database erases the *last* name of its
    /// tenant. `bind_tenant` with an empty schema clears both the authoritative node
    /// binding and the registry mirror, and after a restart the in-process record of
    /// started sessions is empty too — so a live "enumerate what is nameable right
    /// now" sweep cannot reach that tenant's keychain item at all, and the credential
    /// survives sign-out.
    ///
    /// The record of tenants this daemon has started a session for is therefore
    /// file-backed: it is the one name that does not disappear when the database that
    /// carried it does.
    #[tokio::test]
    async fn sign_out_after_a_restart_wipes_a_tenant_whose_database_was_unbound() {
        let (svc, dir) = make_test_svc().await;

        let entry = svc
            .manager
            .create("B".into(), Some(dir.path().join("b.db")))
            .await
            .unwrap();
        svc.bind_tenant(entry.id.to_string(), "tenant_b".into(), "c-b".into())
            .await
            .unwrap();
        // Its session persisted a rotating refresh token under its own tenant.
        let b = svc.secrets.store_for("tenant_b");
        crate::auth::session::save(&*b, &svc.config.user_id, "rt", "http://w").unwrap();

        // The user unbinds it — nothing names tenant_b any more.
        svc.bind_tenant(entry.id.to_string(), String::new(), String::new())
            .await
            .unwrap();
        assert!(
            svc.manager.list().await.databases.iter().all(|l| {
                crate::sync_settings::registry_bound_schema(&l.entry.extensions).is_none()
            }),
            "precondition: the registry no longer names tenant_b"
        );

        // Daemon restart: the in-process session record is gone with the process.
        let next = restart_svc(&svc, dir.path()).await;
        assert!(
            next.active.lock().await.is_none(),
            "precondition: a fresh process has no live session"
        );

        next.do_sign_out().await;

        assert!(
            b.get(&svc.config.user_id).unwrap().is_none(),
            "sign-out left the unbound database's tenant credential behind — re-binding \
             that database resumes the signed-out account with no prompt (S6)"
        );
        assert!(
            next.tenant_ledger.lock().await.schemas().is_empty(),
            "a tenant whose credential is provably gone no longer needs a record"
        );
    }

    /// SECURITY (durable record), the other erasure route: dropping a database from
    /// the registry. `DatabaseManager::remove` deletes only the registry entry — the
    /// database file, and the binding on its settings node, stay on disk — so the
    /// registry mirror stops naming the tenant while a re-add would still activate it.
    #[tokio::test]
    async fn sign_out_after_a_restart_wipes_a_tenant_whose_database_left_the_registry() {
        let (svc, dir) = make_test_svc().await;

        let db_file = dir.path().join("b.db");
        let entry = svc
            .manager
            .create("B".into(), Some(db_file.clone()))
            .await
            .unwrap();
        svc.bind_tenant(entry.id.to_string(), "tenant_b".into(), "c-b".into())
            .await
            .unwrap();
        let b = svc.secrets.store_for("tenant_b");
        crate::auth::session::save(&*b, &svc.config.user_id, "rt", "http://w").unwrap();

        svc.deactivate_locked().await; // the UI switches away before unregistering
        svc.manager.remove(&entry.id).await.unwrap();
        assert!(
            db_file.exists(),
            "precondition: removing from the registry leaves the file — and its binding — \
             on disk, which is why the tenant is still reachable by a re-add"
        );

        let next = restart_svc(&svc, dir.path()).await;
        next.do_sign_out().await;

        assert!(
            b.get(&svc.config.user_id).unwrap().is_none(),
            "sign-out left the unregistered database's tenant credential behind — re-adding \
             that database resumes the signed-out account with no prompt (S6)"
        );
    }

    /// The end-to-end shape of the failure, not just the deletion: after a sign-out,
    /// re-binding the database must NOT bring the account back.
    ///
    /// `activate` resumes from the target tenant's persisted session whenever the
    /// in-memory token store is empty, so a surviving keychain item is silently
    /// re-authenticated with no credential prompt. This asserts the token store stays
    /// empty across the re-bind, which is the S6 guarantee itself rather than a proxy
    /// for it.
    #[tokio::test]
    async fn re_binding_after_a_signed_out_restart_does_not_resume_the_session() {
        let (svc, dir) = make_test_svc().await;

        let entry = svc
            .manager
            .create("B".into(), Some(dir.path().join("b.db")))
            .await
            .unwrap();
        svc.bind_tenant(entry.id.to_string(), "tenant_b".into(), "c-b".into())
            .await
            .unwrap();
        crate::auth::session::save(
            &*svc.secrets.store_for("tenant_b"),
            &svc.config.user_id,
            "rt",
            "http://w",
        )
        .unwrap();
        svc.bind_tenant(entry.id.to_string(), String::new(), String::new())
            .await
            .unwrap();

        let next = restart_svc(&svc, dir.path()).await;
        next.do_sign_out().await;
        assert!(
            next.token_store.current().await.is_none(),
            "precondition: signed out, no in-memory token"
        );

        // The user re-binds the same database to the same tenant.
        next.bind_tenant(entry.id.to_string(), "tenant_b".into(), "c-b".into())
            .await
            .unwrap();

        assert!(
            next.token_store.current().await.is_none(),
            "re-binding resumed the signed-out session from a surviving keychain item — the \
             account is back with no credential prompt, violating S6"
        );

        next.deactivate_locked().await;
    }

    /// FAIL-OPEN: a damaged tenant ledger must block nothing. It is bookkeeping that
    /// only ever ADDS tenants to a sign-out which still runs its live enumeration, so
    /// treating a corrupt file as a reason to refuse a sign-out or a bind would trade
    /// a credential-cleanup gap for a user who can neither sign out nor sync.
    #[tokio::test]
    async fn a_corrupt_tenant_ledger_blocks_neither_a_bind_nor_a_sign_out() {
        let (svc, dir) = make_test_svc().await;
        std::fs::write(dir.path().join("tenants.json"), b"}{ not json").unwrap();

        let next = restart_svc(&svc, dir.path()).await;
        assert!(
            next.tenant_ledger.lock().await.schemas().is_empty(),
            "a corrupt ledger reads as empty rather than failing the load"
        );

        // Binding still succeeds and still starts a session.
        let entry = next
            .manager
            .create("B".into(), Some(dir.path().join("b.db")))
            .await
            .unwrap();
        let (synced, schema) = next
            .bind_tenant(entry.id.to_string(), "tenant_b".into(), "c-b".into())
            .await
            .expect("a damaged ledger must not fail a bind");
        assert!(synced);
        assert_eq!(schema, "tenant_b");

        // And sign-out still clears every tenant the live enumeration names.
        let b = next.secrets.store_for("tenant_b");
        crate::auth::session::save(&*b, &next.config.user_id, "rt", "http://w").unwrap();
        next.do_sign_out().await;
        assert!(
            b.get(&next.config.user_id).unwrap().is_none(),
            "a damaged ledger must not stop the tenants that ARE nameable from being wiped"
        );

        next.deactivate_locked().await;
    }

    /// A tenant whose keychain delete FAILED still holds a live credential. Sign-out
    /// must (a) keep going so one unreachable tenant does not strand the rest, and
    /// (b) keep that tenant recorded, because dropping it would leave the surviving
    /// credential with no name for the next attempt to find — the exact bug the
    /// durable record exists to prevent, reintroduced through the cleanup path.
    #[tokio::test]
    async fn a_tenant_whose_wipe_failed_stays_recorded_while_the_rest_are_cleared() {
        use crate::auth::keychain::{InMemoryStoreFactory, SecretStore};

        let stores = Arc::new(InMemoryStoreFactory::default());
        let (svc, dir) = make_test_svc().await;
        let svc = svc.with_secret_stores(stores.clone());

        for (name, schema) in [("B", "tenant_b"), ("C", "tenant_c")] {
            let entry = svc
                .manager
                .create(name.into(), Some(dir.path().join(format!("{name}.db"))))
                .await
                .unwrap();
            svc.bind_tenant(entry.id.to_string(), schema.into(), format!("c-{schema}"))
                .await
                .unwrap();
            crate::auth::session::save(
                &*stores.store(schema),
                &svc.config.user_id,
                "rt",
                "http://w",
            )
            .unwrap();
        }
        // tenant_b's keychain refuses the delete (a locked keychain, a revoked ACL).
        stores.store("tenant_b").fail_deletes();

        svc.do_sign_out().await;

        assert!(
            stores
                .store("tenant_c")
                .get(&svc.config.user_id)
                .unwrap()
                .is_none(),
            "one tenant that could not be cleared must not strand the others"
        );
        assert!(
            stores
                .store("tenant_b")
                .get(&svc.config.user_id)
                .unwrap()
                .is_some(),
            "precondition: the refused delete really did leave the credential in place"
        );
        assert_eq!(
            svc.tenant_ledger
                .lock()
                .await
                .schemas()
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["tenant_b"],
            "the surviving credential must stay named for the next sign-out to retry, and \
             the cleared one must not"
        );

        svc.deactivate_locked().await;
    }

    /// A delete that reports success but leaves the item readable is the worst case
    /// for the prune: there is no error to react to, so a sign-out that trusted the
    /// return value would drop the tenant's name while its credential is still live —
    /// re-creating the very gap the durable record exists to close, through the
    /// cleanup path. Sign-out must confirm destruction by reading back.
    #[tokio::test]
    async fn a_tenant_whose_delete_silently_did_not_take_stays_recorded() {
        use crate::auth::keychain::{InMemoryStoreFactory, SecretStore};

        let stores = Arc::new(InMemoryStoreFactory::default());
        let (svc, dir) = make_test_svc().await;
        let svc = svc.with_secret_stores(stores.clone());

        let entry = svc
            .manager
            .create("B".into(), Some(dir.path().join("b.db")))
            .await
            .unwrap();
        svc.bind_tenant(entry.id.to_string(), "tenant_b".into(), "c-b".into())
            .await
            .unwrap();
        crate::auth::session::save(
            &*stores.store("tenant_b"),
            &svc.config.user_id,
            "rt",
            "http://w",
        )
        .unwrap();
        stores.store("tenant_b").lie_about_deletes();

        svc.do_sign_out().await;

        assert!(
            stores
                .store("tenant_b")
                .get(&svc.config.user_id)
                .unwrap()
                .is_some(),
            "precondition: the delete really did leave the credential readable"
        );
        assert_eq!(
            svc.tenant_ledger
                .lock()
                .await
                .schemas()
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["tenant_b"],
            "a credential that survived a 'successful' delete must keep its name, or \
             nothing can find it once its database is unbound"
        );

        svc.deactivate_locked().await;
    }

    /// S-06 (user-initiated revoke): sign-out must POST the IdP's
    /// `/auth/v1/logout` with the current access token BEFORE wiping local state,
    /// so a captured refresh token is killed server-side. (The server-driven
    /// revoke path — dead refresh token triggers a wipe — is separate and makes
    /// no such call.)
    #[tokio::test]
    async fn sign_out_revokes_session_at_idp() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        // Minimal mock IdP: accept one connection, capture the request, 204.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (req_tx, req_rx) = tokio::sync::oneshot::channel::<String>();
        tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = vec![0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let _ = sock
                    .write_all(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n")
                    .await;
                let _ = req_tx.send(String::from_utf8_lossy(&buf[..n]).into_owned());
            }
        });

        let (mut svc, _dir) = make_test_svc().await;
        svc.config.base_url = format!("http://{addr}");
        svc.token_store
            .set(TokenEntry {
                access_token: "jwt-abc".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;

        svc.do_sign_out().await;

        let req = tokio::time::timeout(Duration::from_secs(5), req_rx)
            .await
            .expect("IdP /logout was never called")
            .expect("mock server dropped the request");
        let line = req.lines().next().unwrap_or("");
        assert!(
            line.starts_with("POST /auth/v1/logout"),
            "expected POST to /auth/v1/logout, got request line: {line:?}"
        );
        assert!(
            req.to_ascii_lowercase()
                .contains("authorization: bearer jwt-abc"),
            "logout must carry the access token as a Bearer credential; got:\n{req}"
        );
        // Non-fatal contract: local state is still wiped regardless.
        assert!(
            svc.token_store.current().await.is_none(),
            "local token still cleared after the revoke attempt"
        );
    }

    /// #409: enumeration is a control-plane RPC keyed on the caller — no session
    /// token, no answer (UNAUTHENTICATED rather than a bogus empty list).
    #[tokio::test]
    async fn list_tenant_memberships_requires_a_session_token() {
        let (svc, _dir) = make_test_svc().await;
        let err = svc
            .list_tenant_memberships(Request::new(ListTenantMembershipsRequest {}))
            .await
            .expect_err("no session token must be rejected");
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
    }

    /// #409: the handler enumerates every tenant the caller belongs to and derives
    /// the 0/1/N selection hint — one active tenant (a sibling `pending` is not
    /// selectable) auto-selects, carrying the tenant's schema + role.
    #[tokio::test]
    async fn list_tenant_memberships_enumerates_and_auto_selects_single_active() {
        use crate::pb::list_tenant_memberships_response::Selection;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let body = r#"[{"tenant_id":"t1","tenant_schema":"tenant_t1","status":"active","role":"owner"},{"tenant_id":"t2","status":"pending"}]"#;
        let http_resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body
        );
        tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = vec![0u8; 4096];
                let _ = sock.read(&mut buf).await;
                let _ = sock.write_all(http_resp.as_bytes()).await;
            }
        });

        let (mut svc, _dir) = make_test_svc().await;
        svc.config.base_url = format!("http://{addr}");
        svc.token_store
            .set(TokenEntry {
                access_token: "jwt-abc".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;

        let resp = svc
            .list_tenant_memberships(Request::new(ListTenantMembershipsRequest {}))
            .await
            .expect("enumeration succeeds")
            .into_inner();
        assert_eq!(
            resp.memberships.len(),
            2,
            "every tenant enumerated, including the pending one"
        );
        assert_eq!(
            resp.selection,
            Selection::AutoSelect as i32,
            "exactly one ACTIVE tenant → auto-select (pending is not selectable)"
        );
        let auto = resp.auto_selected.expect("auto-selected tenant present");
        assert_eq!(auto.tenant_id, "t1");
        assert_eq!(auto.schema, "tenant_t1");
        assert_eq!(auto.status, "active");
        assert_eq!(auto.role, "owner");
    }

    /// #284: the tenant roster maps each PostgREST row into a TenantMember,
    /// tolerating an absent email (a member who never surfaced one).
    #[test]
    fn tenant_member_from_row_maps_roster() {
        let owner = serde_json::json!({
            "person_node_id": "person-1",
            "email": "owner@ex.com",
            "role": "owner",
            "status": "active",
        });
        let m = tenant_member_from_row(&owner);
        assert_eq!(m.person_id, "person-1");
        assert_eq!(m.email, "owner@ex.com");
        assert_eq!(m.role, "owner");
        assert_eq!(m.status, "active");
        // A pending member with no email → empty string, not a panic.
        let pending = serde_json::json!({"person_node_id": "person-2", "role": "member", "status": "pending"});
        let m = tenant_member_from_row(&pending);
        assert_eq!(m.person_id, "person-2");
        assert_eq!(m.email, "");
        assert_eq!(m.status, "pending");
    }

    /// #284: SetTenantRole forwards to the cloud `set_tenant_role` RPC with the
    /// person + role args. Captures the outbound request to lock the RPC path +
    /// arg names (the cloud is the authority; this pins the daemon side).
    #[tokio::test]
    async fn set_tenant_role_forwards_person_and_role() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (req_tx, req_rx) = tokio::sync::oneshot::channel::<String>();
        tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = vec![0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let _ = sock
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nnull")
                    .await;
                let _ = req_tx.send(String::from_utf8_lossy(&buf[..n]).into_owned());
            }
        });

        let (mut svc, _dir) = make_test_svc().await;
        svc.config.base_url = format!("http://{addr}");
        svc.token_store
            .set(TokenEntry {
                access_token: "jwt-abc".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;

        svc.set_tenant_role(Request::new(SetTenantRoleRequest {
            person_id: "person-9".into(),
            role: "tenant-admin".into(),
        }))
        .await
        .expect("set_tenant_role succeeds against the mock");

        let req = tokio::time::timeout(Duration::from_secs(5), req_rx)
            .await
            .expect("set_tenant_role never called out")
            .expect("mock dropped the request");
        let line = req.lines().next().unwrap_or("");
        assert!(
            line.starts_with("POST /rest/v1/rpc/set_tenant_role"),
            "expected the set_tenant_role RPC, got: {line:?}"
        );
        assert!(
            req.contains("\"p_person\":\"person-9\""),
            "forwards p_person; got:\n{req}"
        );
        assert!(
            req.contains("\"p_role\":\"tenant-admin\""),
            "forwards p_role; got:\n{req}"
        );
        assert!(
            req.to_ascii_lowercase()
                .contains("authorization: bearer jwt-abc"),
            "forwards the caller JWT so the cloud can gate; got:\n{req}"
        );
    }

    /// One-shot HTTP mock: accepts a single connection, captures the request,
    /// replies with the given status/body. Shared by the tenant-admission
    /// initiate/approve tests below — same raw-TCP-listener shape
    /// `set_tenant_role_forwards_person_and_role`
    /// uses, generalized so a test can stand up TWO independent mocks (worker +
    /// PostgREST) at once.
    async fn mock_http_once(
        status_line: &'static str,
        body: String,
    ) -> (String, tokio::sync::oneshot::Receiver<String>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (req_tx, req_rx) = tokio::sync::oneshot::channel::<String>();
        tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = vec![0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let resp = format!(
                    "HTTP/1.1 {status_line}\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = req_tx.send(String::from_utf8_lossy(&buf[..n]).into_owned());
            }
        });
        (format!("http://{addr}"), req_rx)
    }

    /// InitiateAdmission is a two-call flow — resolve the invitee's
    /// email to a uid via the cloud-worker, THEN call `initiate_admission` with
    /// that uid. This pins both legs: the worker request carries the active
    /// schema + email + caller JWT, and the PostgREST RPC carries the
    /// worker-resolved uid (not the email) as `p_invitee_uid`, plus the email
    /// as the display-only `p_email`.
    #[tokio::test]
    async fn initiate_admission_resolves_uid_then_calls_the_cloud_rpc() {
        let (worker_base, worker_rx) = mock_http_once(
            "200 OK",
            r#"{"uid":"22222222-3333-4444-5555-666666666666"}"#.to_string(),
        )
        .await;
        let (supabase_base, rpc_rx) = mock_http_once(
            "200 OK",
            serde_json::json!({
                "outcome": "initiated",
                "person_node_id": "person-new",
                "status": "pending",
            })
            .to_string(),
        )
        .await;

        let (mut svc, _dir) = make_test_svc().await;
        svc.config.base_url = supabase_base;
        *svc.last_worker_url.lock().await = Some(worker_base);
        svc.token_store
            .set(TokenEntry {
                access_token: "jwt-abc".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;

        let resp = svc
            .initiate_admission(Request::new(InitiateAdmissionRequest {
                email: "invitee@example.com".into(),
            }))
            .await
            .expect("initiate_admission succeeds against the mocks")
            .into_inner();
        assert_eq!(resp.outcome, "initiated");
        assert_eq!(resp.person_node_id, "person-new");
        assert_eq!(resp.status, "pending");

        let worker_req = tokio::time::timeout(Duration::from_secs(5), worker_rx)
            .await
            .expect("resolve-invitee never called")
            .expect("worker mock dropped the request");
        assert!(
            worker_req.starts_with("POST /admission/resolve-invitee"),
            "{worker_req}"
        );
        assert!(
            worker_req.contains("\"schema\":\"tenant_demo\""),
            "{worker_req}"
        );
        assert!(
            worker_req.contains("\"email\":\"invitee@example.com\""),
            "{worker_req}"
        );
        assert!(
            worker_req
                .to_ascii_lowercase()
                .contains("authorization: bearer jwt-abc"),
            "forwards the caller JWT to the worker; got:\n{worker_req}"
        );

        let rpc_req = tokio::time::timeout(Duration::from_secs(5), rpc_rx)
            .await
            .expect("initiate_admission RPC never called")
            .expect("rpc mock dropped the request");
        assert!(
            rpc_req.starts_with("POST /rest/v1/rpc/initiate_admission"),
            "{rpc_req}"
        );
        assert!(
            rpc_req.contains("\"p_invitee_uid\":\"22222222-3333-4444-5555-666666666666\""),
            "forwards the WORKER-RESOLVED uid, not the email, as p_invitee_uid; got:\n{rpc_req}"
        );
        assert!(
            rpc_req.contains("\"p_email\":\"invitee@example.com\""),
            "carries the email through as the display-only p_email; got:\n{rpc_req}"
        );
    }

    /// Regression test for a schema TOCTOU: `initiate_admission` makes TWO
    /// awaited network calls (the worker resolve-invitee round-trip, then the
    /// `initiate_admission` PostgREST RPC). If each independently called
    /// `self.active_schema()`, a concurrent `ActivateDatabase`/`BindTenant`
    /// landing in the gap between them could swap the daemon's active tenant
    /// mid-flight — the worker verifies the caller as an active member of
    /// tenant A and resolves the invitee's uid, but the RPC call would then
    /// target tenant B instead, creating a pending admission there with NO
    /// re-check that the caller is even a member of B. This drives exactly that
    /// interleaving (swap `svc.active` while the worker call is still in
    /// flight, via a mock that blocks its response until told to proceed) and
    /// asserts the RPC call still targets the ORIGINAL schema — proving it was
    /// resolved once, up front, and threaded through
    /// (`membership_call_for_schema`), not re-derived after the swap.
    #[tokio::test]
    async fn initiate_admission_pins_the_schema_across_the_two_network_calls() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        // Worker mock: accept, signal the driver it's about to respond, then
        // BLOCK until the driver says go — this opens the race window.
        let worker_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let worker_addr = worker_listener.local_addr().unwrap();
        let (accepted_tx, accepted_rx) = tokio::sync::oneshot::channel::<()>();
        let (go_tx, go_rx) = tokio::sync::oneshot::channel::<()>();
        tokio::spawn(async move {
            if let Ok((mut sock, _)) = worker_listener.accept().await {
                let mut buf = vec![0u8; 4096];
                let _ = sock.read(&mut buf).await;
                let _ = accepted_tx.send(());
                let _ = go_rx.await;
                let body = r#"{"uid":"22222222-3333-4444-5555-666666666666"}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });

        let (rpc_base, rpc_rx) = mock_http_once(
            "200 OK",
            serde_json::json!({
                "outcome": "initiated",
                "person_node_id": "person-new",
                "status": "pending",
            })
            .to_string(),
        )
        .await;

        let (mut svc, _dir) = make_test_svc().await;
        svc.config.base_url = rpc_base;
        *svc.last_worker_url.lock().await = Some(format!("http://{worker_addr}"));
        *svc.active.lock().await = Some(super::super::ActiveSession {
            db_id: "db-original".into(),
            schema: "tenant_original".into(),
            cancel: None,
        });
        svc.token_store
            .set(TokenEntry {
                access_token: "jwt-abc".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;

        let init_fut = svc.initiate_admission(Request::new(InitiateAdmissionRequest {
            email: "invitee@example.com".into(),
        }));
        let swap_fut = async {
            accepted_rx.await.expect("worker mock accepted the request");
            // A concurrent ActivateDatabase/BindTenant races into the window
            // between the worker call and the RPC call — simulate its effect
            // directly (activate() itself needs a fully registered database;
            // this exercises the schema-read gap specifically).
            *svc.active.lock().await = Some(super::super::ActiveSession {
                db_id: "db-other".into(),
                schema: "tenant_other".into(),
                cancel: None,
            });
            let _ = go_tx.send(());
        };
        let (resp, ()) = tokio::join!(init_fut, swap_fut);
        let resp = resp
            .expect("initiate_admission succeeds despite the concurrent swap")
            .into_inner();
        assert_eq!(resp.outcome, "initiated");

        let rpc_req = tokio::time::timeout(Duration::from_secs(5), rpc_rx)
            .await
            .expect("initiate_admission RPC never called")
            .expect("rpc mock dropped the request");
        let rpc_req_lower = rpc_req.to_ascii_lowercase();
        assert!(
            rpc_req_lower.contains("tenant_original"),
            "the RPC must target the schema resolved BEFORE the concurrent swap; got:\n{rpc_req}"
        );
        assert!(
            !rpc_req_lower.contains("tenant_other"),
            "the RPC must NEVER pick up a tenant swapped in after the schema was resolved \
             for this call; got:\n{rpc_req}"
        );
    }

    /// InitiateAdmission requires a Worker-brokered session: the dev/test
    /// `--auto-signin` password-grant path (no Worker URL recorded) cannot
    /// resolve an email, so the RPC must fail fast with a clear precondition
    /// error rather than attempt a network call to an unknown host.
    #[tokio::test]
    async fn initiate_admission_without_a_worker_url_fails_precondition() {
        let (svc, _dir) = make_test_svc().await;
        svc.token_store
            .set(TokenEntry {
                access_token: "jwt-abc".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;
        // last_worker_url starts None for a freshly constructed test service.

        let err = svc
            .initiate_admission(Request::new(InitiateAdmissionRequest {
                email: "invitee@example.com".into(),
            }))
            .await
            .expect_err("no worker URL known — must fail, not hang or panic");
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    }

    /// A blank/whitespace-only email is rejected before any network call —
    /// mirrors the length/emptiness guards the cloud-worker itself applies.
    #[tokio::test]
    async fn initiate_admission_rejects_an_empty_email() {
        let (svc, _dir) = make_test_svc().await;
        *svc.last_worker_url.lock().await = Some("http://127.0.0.1:1".into());
        svc.token_store
            .set(TokenEntry {
                access_token: "jwt-abc".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;

        let err = svc
            .initiate_admission(Request::new(InitiateAdmissionRequest {
                email: "   ".into(),
            }))
            .await
            .expect_err("blank email must be rejected");
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }

    /// ApproveAdmission forwards to the cloud `approve_admission` RPC with the
    /// target person id — the cloud enforces the admin gate; the daemon only
    /// forwards.
    #[tokio::test]
    async fn approve_admission_forwards_person_id() {
        let (base, req_rx) = mock_http_once("200 OK", "null".to_string()).await;
        let (mut svc, _dir) = make_test_svc().await;
        svc.config.base_url = base;
        svc.token_store
            .set(TokenEntry {
                access_token: "jwt-abc".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;

        svc.approve_admission(Request::new(ApproveAdmissionRequest {
            person_id: "person-pending".into(),
        }))
        .await
        .expect("approve_admission succeeds against the mock");

        let req = tokio::time::timeout(Duration::from_secs(5), req_rx)
            .await
            .expect("approve_admission never called out")
            .expect("mock dropped the request");
        assert!(
            req.starts_with("POST /rest/v1/rpc/approve_admission"),
            "{req}"
        );
        assert!(
            req.contains("\"p_person\":\"person-pending\""),
            "forwards p_person; got:\n{req}"
        );
    }

    /// The cloud RPC's 42501 (insufficient privilege — not an active admin)
    /// must surface as gRPC PermissionDenied, same mapping `membership_call`
    /// already gives every other admin-gated mutation.
    #[tokio::test]
    async fn approve_admission_maps_permission_denied() {
        let (base, _rx) = mock_http_once(
            "403 Forbidden",
            serde_json::json!({
                "code": "42501",
                "message": "only an active tenant admin may approve admission",
            })
            .to_string(),
        )
        .await;
        let (mut svc, _dir) = make_test_svc().await;
        svc.config.base_url = base;
        svc.token_store
            .set(TokenEntry {
                access_token: "jwt-abc".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;

        let err = svc
            .approve_admission(Request::new(ApproveAdmissionRequest {
                person_id: "person-pending".into(),
            }))
            .await
            .expect_err("a non-admin caller must be refused");
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
    }

    /// RemoveFromTenant forwards to the cloud `remove_from_tenant` RPC with the
    /// target person id — the cloud enforces the admin gate; the daemon only
    /// forwards.
    #[tokio::test]
    async fn remove_from_tenant_forwards_person_id() {
        let (base, req_rx) = mock_http_once("200 OK", "null".to_string()).await;
        let (mut svc, _dir) = make_test_svc().await;
        svc.config.base_url = base;
        svc.token_store
            .set(TokenEntry {
                access_token: "jwt-abc".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;

        svc.remove_from_tenant(Request::new(RemoveFromTenantRequest {
            person_id: "person-pending".into(),
        }))
        .await
        .expect("remove_from_tenant succeeds against the mock");

        let req = tokio::time::timeout(Duration::from_secs(5), req_rx)
            .await
            .expect("remove_from_tenant never called out")
            .expect("mock dropped the request");
        assert!(
            req.starts_with("POST /rest/v1/rpc/remove_from_tenant"),
            "{req}"
        );
        assert!(
            req.contains("\"p_person\":\"person-pending\""),
            "forwards p_person; got:\n{req}"
        );
    }

    /// Drive `remove_from_tenant` against a mock PostgREST error and return the
    /// resulting gRPC code.
    async fn remove_from_tenant_error_code(
        http_status: &'static str,
        sqlstate: &str,
    ) -> tonic::Code {
        let (base, _rx) = mock_http_once(
            http_status,
            serde_json::json!({"code": sqlstate, "message": "cloud said no"}).to_string(),
        )
        .await;
        let (mut svc, _dir) = make_test_svc().await;
        svc.config.base_url = base;
        svc.token_store
            .set(TokenEntry {
                access_token: "jwt-abc".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;
        svc.remove_from_tenant(Request::new(RemoveFromTenantRequest {
            person_id: "person-x".into(),
        }))
        .await
        .expect_err("cloud error must surface")
        .code()
    }

    /// 42501 covers both a non-admin caller and an attempt to remove the owner
    /// — either way a gate rejection, PermissionDenied.
    #[tokio::test]
    async fn remove_from_tenant_maps_permission_denied() {
        assert_eq!(
            remove_from_tenant_error_code("403 Forbidden", "42501").await,
            tonic::Code::PermissionDenied
        );
    }

    /// P0002 (no tenant identity for that person) is NotFound, not Internal —
    /// e.g. a stale card row for someone already purged.
    #[tokio::test]
    async fn remove_from_tenant_maps_missing_identity_to_not_found() {
        assert_eq!(
            remove_from_tenant_error_code("404 Not Found", "P0002").await,
            tonic::Code::NotFound
        );
    }

    /// Not signed in must fail Unauthenticated before any network call.
    #[tokio::test]
    async fn remove_from_tenant_requires_sign_in() {
        let (svc, _dir) = make_test_svc().await;
        let err = svc
            .remove_from_tenant(Request::new(RemoveFromTenantRequest {
                person_id: "person-x".into(),
            }))
            .await
            .expect_err("no session");
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
    }

    /// S6: SignOut drops the in-memory token, wipes the persisted refresh
    /// token from the keychain (so a restart won't auto-resume), clears the
    /// surfaced identity, signals the live connection to tear down, and reflects
    /// AUTH_REQUIRED immediately.
    #[tokio::test]
    async fn sign_out_clears_session_and_signals_teardown() {
        let (svc, _dir) = make_test_svc().await;

        // Simulate a live session: in-memory token + surfaced identity + a persisted
        // refresh token in the (in-memory) keychain.
        svc.token_store
            .set(TokenEntry {
                access_token: "jwt".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;
        let _ = svc.user_email_tx.send("mayank@nodespace.dev".into());
        svc.sync_state
            .lock()
            .await
            .set_bound_person_id("person-mayank", "uid-mayank");
        let boot = svc.secrets.store_for(&svc.config.schema);
        crate::auth::session::save(&*boot, &svc.config.user_id, "rt", "http://w").unwrap();
        assert!(
            boot.get(&svc.config.user_id).unwrap().is_some(),
            "precondition: session persisted"
        );

        // A connected session has advanced the DatabaseSettingsNode auth_status; sign-out
        // must revert it so the Sync UI drops back to the sign-in variant.
        crate::sync_settings::set_auth_status(&svc.node_service, "connected")
            .await
            .unwrap();
        assert_eq!(
            crate::sync_settings::get_auth_status(&svc.node_service)
                .await
                .unwrap(),
            "connected"
        );

        // A teardown subscriber mirrors the orchestrator loop's select.
        let mut signout_rx = svc.signout_tx.subscribe();
        signout_rx.borrow_and_update();

        svc.do_sign_out().await;

        assert!(
            svc.token_store.current().await.is_none(),
            "in-memory token cleared → next Step 1 requires re-auth"
        );
        assert!(
            boot.get(&svc.config.user_id).unwrap().is_none(),
            "persisted refresh token wiped → a restart won't auto-resume"
        );
        assert!(
            svc.sync_state.lock().await.bound_person_id().is_none(),
            "bound_person_id cleared → a different user's next sign-in re-binds (S1 invariant 3)"
        );
        assert!(
            svc.user_email_tx.subscribe().borrow().is_empty(),
            "surfaced email cleared → UI drops 'signed in as …'"
        );
        assert!(
            signout_rx.has_changed().unwrap(),
            "live connection signalled to tear down"
        );
        assert_eq!(svc.status_rx.borrow().state, PbState::AuthRequired as i32);
        assert_eq!(svc.status_rx.borrow().detail, "signed out");
        assert_eq!(
            crate::sync_settings::get_auth_status(&svc.node_service)
                .await
                .unwrap(),
            "local",
            "auth_status reverted → Sync UI returns to the sign-in variant"
        );
    }

    /// The first-sync consent modal calls EnableSync before it starts OAuth; the daemon
    /// flips the active database's `sync_enabled` flag so the Sync UI's enable-prompt
    /// variant can advance. Verifies the RPC writes that flag and is idempotent.
    #[tokio::test]
    async fn enable_sync_opts_the_active_database_into_cloud_sync() {
        use nodespace_core::SqliteStore;

        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );
        let ns = Arc::new(
            NodeService::new(&mut store)
                .await
                .map_err(|e| e.to_string())
                .unwrap(),
        );

        // Fresh install: sync is off until the user opts in.
        assert!(!crate::sync_settings::get_sync_enabled(&ns).await.unwrap());

        let (manager, default_id) = test_manager(dir.path()).await;
        let sync_state = SyncStateManager::load(dir.path().join("state.json")).unwrap();
        let ledger = PersistedTenantLedger::load(dir.path().join("tenants.json"));
        let svc = CloudSyncSvc::new(
            make_test_config(),
            ns.clone(),
            manager,
            default_id,
            super::super::LocalState {
                sync_state: Arc::new(Mutex::new(sync_state)),
                tenant_ledger: Arc::new(Mutex::new(ledger)),
                state_root: dir.path().to_path_buf(),
            },
            CancellationToken::new(),
        );

        svc.enable_sync(Request::new(EnableSyncRequest {}))
            .await
            .unwrap();
        assert!(
            crate::sync_settings::get_sync_enabled(&ns).await.unwrap(),
            "EnableSync persists the opt-in the Sync UI gates on"
        );

        // Idempotent: a second call is a no-op that leaves sync enabled.
        svc.enable_sync(Request::new(EnableSyncRequest {}))
            .await
            .unwrap();
        assert!(crate::sync_settings::get_sync_enabled(&ns).await.unwrap());
    }

    /// Stand-in cloud that accepts every write and reports every node already
    /// present, generically enough for a real `MigrationPlan::run` pass over
    /// `make_test_svc`'s default scaffolding graph to reach `Done` — so
    /// `migration_success_kicks_the_push_sweep` below can drive the actual
    /// `initiate_migration` RPC end-to-end instead of asserting against a stub.
    /// Unlike `orchestrator::tests::spawn_scripted_cloud`, this doesn't need to
    /// record or discriminate individual requests: the migration's specific
    /// writes are already covered by `push_children_edges`'s own tests and by
    /// `push_sweep_retires_a_migration_retry_duplicate_edge_after_a_racing_local_move`
    /// in `orchestrator.rs`; this test only needs migration to succeed so it can
    /// isolate the assertion to the bump `initiate_migration` fires on success.
    async fn spawn_success_cloud() -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        const DUPLICATE_PK: &str = r#"{"code":"23505","message":"duplicate key value violates unique constraint \"nodes_pkey\""}"#;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut tmp = [0u8; 1024];
                    let head_end = loop {
                        match sock.read(&mut tmp).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&tmp[..n]),
                        }
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break pos + 4;
                        }
                    };
                    let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
                    let content_length = head
                        .lines()
                        .find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            k.eq_ignore_ascii_case("content-length")
                                .then(|| v.trim().parse::<usize>().ok())?
                        })
                        .unwrap_or(0);
                    while buf.len() < head_end + content_length {
                        match sock.read(&mut tmp).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => buf.extend_from_slice(&tmp[..n]),
                        }
                    }
                    let mut request_line = head.lines().next().unwrap_or("").split_whitespace();
                    let method = request_line.next().unwrap_or("").to_string();
                    let path = request_line.next().unwrap_or("").to_string();
                    // Every node insert reports AlreadyPresent (never RLS-rejected,
                    // so the migration report stays `.ok()`); every relationship
                    // write and the final `count_present` probe report success —
                    // with a huge count so `cloud_present >= local_total` holds
                    // regardless of how many scaffolding nodes this test's fresh
                    // database happens to carry.
                    let (status, body) = if method == "GET" && path.starts_with("/rest/v1/nodes") {
                        (200, r#"[{"count":999999}]"#.to_string())
                    } else if method == "POST"
                        && path.starts_with("/rest/v1/rpc/insert_node_with_member_of")
                    {
                        (409, DUPLICATE_PK.to_string())
                    } else {
                        (201, String::new())
                    };
                    let resp = format!(
                        "HTTP/1.1 {status} Scripted\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len(),
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        format!("http://{addr}")
    }

    /// A completed migration kicks the same connect-heal push sweep `EnableSync`
    /// uses (`enable_sync_tx`) — closing the gap an interrupted-then-resumed
    /// migration can leave: `MigrationPlan::run` always pushes has_child edges
    /// with `retire_stale_parents: false` (a first-ever migration into a fresh
    /// tenant never has a pre-existing edge to retire) and never records
    /// anything in `SyncStateManager`, so if a local move races the gap between
    /// an interrupted attempt and its retry, nothing else ever revisits the
    /// stale edge the interrupted attempt may have left behind.
    /// `push_sweep_retires_a_migration_retry_duplicate_edge_after_a_racing_local_move`
    /// in `orchestrator.rs` proves the sweep this bump kicks actually retires
    /// the duplicate; this test proves the migration path fires the bump at all.
    #[tokio::test]
    async fn migration_success_kicks_the_push_sweep() {
        let (mut svc, _dir) = make_test_svc().await;
        svc.config.base_url = spawn_success_cloud().await;
        crate::sync_settings::set_sync_enabled(&svc.node_service, true)
            .await
            .unwrap();
        svc.token_store
            .set(TokenEntry {
                access_token: "jwt".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;

        // Mirrors the live orchestrator loop's own subscription to this sender;
        // `orchestrator::tests::enable_sync_bump_kicks_the_push_sweep` proves a
        // bump on it wakes a live sweep immediately, so this test only needs to
        // prove the migration path fires the bump.
        let mut enable_sync_rx = svc.enable_sync_tx.subscribe();
        enable_sync_rx.borrow_and_update();

        let mut stream = svc
            .initiate_migration(Request::new(MigrationRequest {
                collection: "c0000000-0000-0000-0000-000000000001".into(),
            }))
            .await
            .unwrap()
            .into_inner();
        // Drain to completion: the spawned plan task (which fires the bump on
        // success) has finished by the time the stream ends.
        let mut events = Vec::new();
        while let Some(ev) = stream.next().await {
            events.push(ev);
        }

        assert!(
            events
                .iter()
                .any(|ev| matches!(ev, Ok(e) if e.phase == PbMigrationPhase::Done as i32)),
            "precondition: the migration itself must complete cleanly against the \
             stand-in cloud, or the bump this test asserts on is unreachable: {events:?}"
        );
        assert!(
            enable_sync_rx.has_changed().unwrap(),
            "a successful migration kicks the push sweep so a duplicate has_child \
             edge left by a retried migration racing a local move gets the same \
             retire_stale_parents backstop as the rest of the app"
        );
    }

    /// ActivateDatabase with an empty id deactivates: no session started, no
    /// active database recorded (the daemon goes local-only).
    #[tokio::test]
    async fn activate_empty_id_deactivates() {
        let (svc, _dir) = make_test_svc().await;
        let (synced, schema) = svc.activate(String::new()).await.unwrap();
        assert!(!synced);
        assert!(schema.is_empty());
        assert!(
            svc.active.lock().await.is_none(),
            "empty id leaves no active session"
        );
    }

    /// An unknown database id is the caller's error: `activate` fails and the
    /// handler maps it to NOT_FOUND (not a retryable INTERNAL), while the live
    /// session — there is none here — is left untouched.
    #[tokio::test]
    async fn activate_unknown_database_maps_to_not_found() {
        let (svc, _dir) = make_test_svc().await;
        let err = svc.activate("no-such-db".into()).await.unwrap_err();
        assert!(
            err.to_string().contains("unknown database"),
            "unexpected error: {err}"
        );
        let status = svc
            .activate_database(Request::new(ActivateDatabaseRequest {
                database_id: "no-such-db".into(),
            }))
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::NotFound);
    }

    /// Activating a registered-but-unbound database makes it the active target
    /// but starts NO cloud session (it is local-only until bound) — the ADR-053
    /// "local-only stays private until bound" guarantee.
    #[tokio::test]
    async fn activate_unbound_database_is_local_only_without_a_session() {
        let (svc, dir) = make_test_svc().await;
        let entry = svc
            .manager
            .create("Local".into(), Some(dir.path().join("local.db")))
            .await
            .unwrap();
        let db_id = entry.id.to_string();

        let (synced, schema) = svc.activate(db_id.clone()).await.unwrap();
        assert!(
            !synced,
            "an unbound database is local-only — no cloud session"
        );
        assert!(schema.is_empty());

        let active = svc.active.lock().await;
        let active = active.as_ref().expect("database recorded active");
        assert_eq!(active.db_id, db_id);
        assert!(
            active.cancel.is_none(),
            "local-only: recorded active with no orchestrator to cancel"
        );
    }

    /// BindTenant writes the binding to the settings node AND the registry mirror,
    /// then activate-on-bind starts a session (the database is now bound).
    #[tokio::test]
    async fn bind_tenant_writes_binding_and_activates() {
        let (svc, dir) = make_test_svc().await;
        let entry = svc
            .manager
            .create("ToBind".into(), Some(dir.path().join("bind.db")))
            .await
            .unwrap();
        let db_id = entry.id.to_string();
        let ns = svc
            .manager
            .get_or_open(&entry.id)
            .await
            .unwrap()
            .node_service_grpc
            .node_service();
        assert!(
            crate::sync_settings::get_bound_tenant(&ns)
                .await
                .unwrap()
                .is_none(),
            "precondition: freshly-created database is unbound"
        );

        let (synced, schema) = svc
            .bind_tenant(db_id.clone(), "tenant_demo".into(), "c-demo".into())
            .await
            .unwrap();
        assert!(synced, "binding a tenant starts a sync session");
        assert_eq!(schema, "tenant_demo");

        // Authoritative binding on the settings node.
        assert_eq!(
            crate::sync_settings::get_bound_tenant(&ns).await.unwrap(),
            Some(("tenant_demo".to_string(), "c-demo".to_string()))
        );
        // An explicit bind opts the database into push (consent), so its local graph
        // uploads instead of being held by the per-database sync gate.
        assert!(
            crate::sync_settings::get_sync_enabled(&ns).await.unwrap(),
            "binding a tenant enables sync for the database"
        );
        // Registry display mirror (what `database list` shows).
        let snap = svc.manager.list().await;
        let listing = snap
            .databases
            .iter()
            .find(|l| l.entry.id == entry.id)
            .unwrap();
        assert_eq!(
            crate::sync_settings::registry_bound_schema(&listing.entry.extensions),
            Some("tenant_demo")
        );
        // Recorded as the active syncing database.
        {
            let active = svc.active.lock().await;
            let active = active.as_ref().expect("bound database recorded active");
            assert_eq!(active.db_id, db_id);
            assert_eq!(active.schema, "tenant_demo");
            assert!(
                active.cancel.is_some(),
                "a bound database has a live session"
            );
        }
        svc.deactivate_locked().await; // stop the parked orchestrator task
    }

    /// Binding a tenant with an empty collection is rejected (INVALID_ARGUMENT):
    /// core treats an empty-collection binding as unbound, so accepting it would
    /// diverge the registry mirror (bound) from the authoritative node (unbound).
    #[tokio::test]
    async fn bind_tenant_rejects_schema_without_collection() {
        let (svc, dir) = make_test_svc().await;
        let entry = svc
            .manager
            .create("NoColl".into(), Some(dir.path().join("nocoll.db")))
            .await
            .unwrap();
        let entry_id = entry.id.clone();
        let db_id = entry.id.to_string();

        // Disambiguate the gRPC handler from the inherent `bind_tenant` method
        // (same name) via UFCS so we exercise the status mapping.
        let status = CloudSyncServiceGrpc::bind_tenant(
            &svc,
            Request::new(BindTenantRequest {
                database_id: db_id,
                schema: "tenant_demo".into(),
                collection: String::new(),
            }),
        )
        .await
        .unwrap_err();
        assert_eq!(status.code(), tonic::Code::InvalidArgument);

        // Neither the node nor the registry mirror was touched.
        let ns = svc
            .manager
            .get_or_open(&entry_id)
            .await
            .unwrap()
            .node_service_grpc
            .node_service();
        assert!(crate::sync_settings::get_bound_tenant(&ns)
            .await
            .unwrap()
            .is_none());
        let snap = svc.manager.list().await;
        let listing = snap
            .databases
            .iter()
            .find(|l| l.entry.id == entry_id)
            .unwrap();
        assert!(crate::sync_settings::registry_bound_schema(&listing.entry.extensions).is_none());
    }

    /// ADR-053 §4: a tenant schema binds to at most one local database. Binding a
    /// second database to a tenant already bound elsewhere is rejected
    /// (FAILED_PRECONDITION); rebinding the same database and binding a different
    /// tenant are allowed.
    #[tokio::test]
    async fn bind_tenant_enforces_one_tenant_per_database() {
        let (svc, dir) = make_test_svc().await;
        let a = svc
            .manager
            .create("A".into(), Some(dir.path().join("a.db")))
            .await
            .unwrap();
        let b = svc
            .manager
            .create("B".into(), Some(dir.path().join("b.db")))
            .await
            .unwrap();

        // Bind A to tenant_demo (writes the registry mirror the invariant reads).
        svc.bind_tenant(a.id.to_string(), "tenant_demo".into(), "c-demo".into())
            .await
            .unwrap();

        // Binding B to the SAME tenant is rejected.
        let status = CloudSyncServiceGrpc::bind_tenant(
            &svc,
            Request::new(BindTenantRequest {
                database_id: b.id.to_string(),
                schema: "tenant_demo".into(),
                collection: "c-demo".into(),
            }),
        )
        .await
        .unwrap_err();
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        let b_ns = svc
            .manager
            .get_or_open(&b.id)
            .await
            .unwrap()
            .node_service_grpc
            .node_service();
        assert!(
            crate::sync_settings::get_bound_tenant(&b_ns)
                .await
                .unwrap()
                .is_none(),
            "a rejected bind leaves B unbound"
        );

        // Rebinding A to the same tenant is allowed (same database).
        svc.bind_tenant(a.id.to_string(), "tenant_demo".into(), "c-demo".into())
            .await
            .unwrap();
        // Binding B to a DIFFERENT tenant is allowed.
        let (synced, schema) = svc
            .bind_tenant(b.id.to_string(), "tenant_other".into(), "c-other".into())
            .await
            .unwrap();
        assert!(synced);
        assert_eq!(schema, "tenant_other");

        svc.deactivate_locked().await;
    }

    /// sync#464 acceptance criterion: `bind_tenant` calls `activate` internally
    /// (activate-on-bind) — since both now acquire `CloudSyncSvc::transition_lock`
    /// on entry, a naive "hold the lock, then call activate" shape would deadlock
    /// a bind against itself. `bind_tenant` is deliberately written to NOT
    /// pre-acquire the lock (it calls the public `activate`, which takes it fresh
    /// for just that call), so this must complete promptly rather than hang. A
    /// bounded timeout turns a regression into a fast, readable failure instead of
    /// the whole test binary hanging until the harness's own timeout.
    #[tokio::test]
    async fn bind_tenant_does_not_deadlock_against_its_own_internal_activate_call() {
        let (svc, dir) = make_test_svc().await;
        let entry = svc
            .manager
            .create("NoDeadlock".into(), Some(dir.path().join("nodeadlock.db")))
            .await
            .unwrap();

        let (synced, schema) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            svc.bind_tenant(
                entry.id.to_string(),
                "tenant_nodeadlock".into(),
                "c-x".into(),
            ),
        )
        .await
        .expect("bind_tenant deadlocked against its own internal activate call")
        .unwrap();
        assert!(synced);
        assert_eq!(schema, "tenant_nodeadlock");

        svc.deactivate_locked().await;
    }

    /// A [`SecretStoreFactory`] that blocks the *first* `get()` call against one
    /// specific tenant schema's store on a channel, so a test can park a caller
    /// deterministically inside that read and release it on demand — the "force
    /// the interleaving instead of racing for it" shape this repo's tests use
    /// (see the concurrency-test lesson in `CLAUDE.md`). `get()` is a synchronous
    /// trait method (the real `KeychainStore` does blocking I/O directly inside
    /// it too, with no `spawn_blocking`), so the block is a plain `std::sync::mpsc`
    /// wait — safe under a multi-thread runtime, where the parked caller occupies
    /// one worker thread while the others keep running. `set`/`delete`, and `get`
    /// for every other schema, pass straight through to the wrapped real factory.
    struct BlockGetOnceFactory {
        inner: Arc<dyn crate::auth::keychain::SecretStoreFactory>,
        target_schema: String,
        blocked: Arc<BlockedStore>,
    }

    struct BlockedStore {
        inner: Arc<dyn crate::auth::keychain::SecretStore>,
        armed: std::sync::atomic::AtomicBool,
        // `mpsc::Sender`/`Receiver` are `Send` but not `Sync`, and `SecretStore:
        // Send + Sync` needs `&self` access from any thread — wrap in a
        // `std::sync::Mutex` (uncontended in practice: `get` is called from one
        // caller at a time) purely to satisfy that bound.
        reached_tx: std::sync::Mutex<std::sync::mpsc::Sender<()>>,
        release_rx: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
    }

    impl crate::auth::keychain::SecretStore for BlockedStore {
        fn set(&self, account: &str, secret: &str) -> anyhow::Result<()> {
            self.inner.set(account, secret)
        }
        fn get(&self, account: &str) -> anyhow::Result<Option<String>> {
            if self.armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
                let _ = self.reached_tx.lock().unwrap().send(());
                let _ = self.release_rx.lock().unwrap().recv();
            }
            self.inner.get(account)
        }
        fn delete(&self, account: &str) -> anyhow::Result<()> {
            self.inner.delete(account)
        }
    }

    impl crate::auth::keychain::SecretStoreFactory for BlockGetOnceFactory {
        fn store_for(&self, tenant_schema: &str) -> Arc<dyn crate::auth::keychain::SecretStore> {
            if tenant_schema == self.target_schema {
                self.blocked.clone() as Arc<dyn crate::auth::keychain::SecretStore>
            } else {
                self.inner.store_for(tenant_schema)
            }
        }
    }

    /// Builds a [`BlockGetOnceFactory`] wrapping `inner`, blocking the first
    /// `get()` call against `target_schema`'s store. Returns the wrapped factory,
    /// a receiver that fires the instant that `get()` is entered (the caller's
    /// deterministic "now parked" signal), and a sender that releases it.
    fn block_get_once(
        inner: Arc<dyn crate::auth::keychain::SecretStoreFactory>,
        target_schema: &str,
    ) -> (
        Arc<dyn crate::auth::keychain::SecretStoreFactory>,
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::Sender<()>,
    ) {
        let (reached_tx, reached_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let blocked = Arc::new(BlockedStore {
            inner: inner.store_for(target_schema),
            armed: std::sync::atomic::AtomicBool::new(true),
            reached_tx: std::sync::Mutex::new(reached_tx),
            release_rx: std::sync::Mutex::new(release_rx),
        });
        let factory = Arc::new(BlockGetOnceFactory {
            inner,
            target_schema: target_schema.to_string(),
            blocked,
        });
        (factory, reached_rx, release_tx)
    }

    /// The core sync#464 regression: `SignOut` and `ActivateDatabase` must never
    /// interleave, so a switch racing a sign-out can never resume the just-signed-
    /// out account. Forces the exact window the issue describes — sign-out has
    /// cleared the token store and is mid-way through wiping persisted tenant
    /// sessions when a switch's resume read would, pre-fix, race in — deterministically:
    ///
    /// 1. A second database is bound to `tenant_target` (sorts after the boot
    ///    tenant `tenant_demo`, so `do_sign_out`'s `BTreeSet`-ordered wipe loop
    ///    reaches it SECOND), and a persisted session is seeded into its store —
    ///    as if this daemon had signed in to it on an earlier run/switch.
    /// 2. `SignOut` is spawned. Its wipe loop reaches `tenant_demo` first and
    ///    parks there, inside `get()`'s confirm-read, the instant it's entered —
    ///    deterministically "mid-sign-out" and strictly before it has touched
    ///    `tenant_target` at all.
    /// 3. Once sign-out is confirmed parked, `ActivateDatabase` for the second
    ///    database is raced in. Because the transition lock is strictly
    ///    outermost and sign-out is still holding it (parked inside `get()`), the
    ///    activation must be unable to complete — asserted via a bounded wait
    ///    (this repo's own lesson: assert the invariant the design guarantees,
    ///    not one scheduling order; a generous 300ms margin against
    ///    microsecond-scale in-memory work is not a race).
    /// 4. Sign-out is released, finishes its wipe (now reaching and deleting
    ///    `tenant_target`'s persisted session too), and only THEN does the
    ///    activation proceed — its resume read finds nothing, because sign-out
    ///    already wiped it.
    ///
    /// Mutation-tested: reverting the transition-lock acquisition in `activate`/
    /// `do_sign_out` makes step 3's "must still be pending" assertion fail (the
    /// unserialised activation completes within the 300ms window instead of
    /// blocking), confirming this test is load-bearing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn sign_out_and_activate_never_interleave_so_a_switch_cannot_resume_a_wiped_tenant() {
        let (svc, dir) = make_test_svc().await;
        let base = svc.secret_stores();
        let (wrapped, reached_rx, release_tx) = block_get_once(base, "tenant_demo");
        let svc = svc.with_secret_stores(wrapped);

        // Register + bind a second database to a tenant that sorts AFTER the boot
        // tenant, so `do_sign_out`'s wipe loop reaches it second.
        let entry = svc
            .manager
            .create("TargetB".into(), Some(dir.path().join("target-b.db")))
            .await
            .unwrap();
        let db_b_id = entry.id.to_string();
        svc.bind_tenant(db_b_id.clone(), "tenant_target".into(), "c-target".into())
            .await
            .unwrap();
        svc.deactivate_locked().await; // stop the orchestrator bind_tenant's activate started

        // Seed a persisted session for tenant_target, as if this daemon had signed
        // in to it on an earlier run/switch and its refresh token is still in the
        // keychain — the exact precondition `activate`'s resume read exploits.
        crate::auth::session::save(
            &*svc.secret_stores().store_for("tenant_target"),
            &svc.config.user_id,
            "rt-target-resumed",
            "https://worker.example",
        )
        .unwrap();

        let svc = Arc::new(svc);

        // Kick off SignOut. Its wipe loop parks inside tenant_demo's confirm-read
        // the instant it's reached — before tenant_target has been touched.
        let sign_out_svc = svc.clone();
        let sign_out_handle = tokio::spawn(async move { sign_out_svc.do_sign_out().await });

        // Deterministic "sign-out is now parked" signal — not a sleep.
        tokio::task::spawn_blocking(move || reached_rx.recv())
            .await
            .expect("join")
            .expect("do_sign_out reached the blocked confirm-read");

        // Race an ActivateDatabase for the tenant sign-out hasn't reached yet.
        let activate_svc = svc.clone();
        let db_b_id_for_assert = db_b_id.clone();
        let activate_handle = tokio::spawn(async move { activate_svc.activate(db_b_id).await });

        // The transition lock is strictly outermost and sign-out is still holding
        // it (parked inside `get()`), so the concurrent activation must NOT be
        // able to complete yet.
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert!(
            !activate_handle.is_finished(),
            "ActivateDatabase must be blocked behind the session-transition lock \
             while SignOut is still mid-wipe — without the lock this returns \
             almost immediately with a resumed session"
        );

        // Let sign-out finish its wipe (it now reaches and deletes tenant_target's
        // persisted session too).
        release_tx.send(()).expect("release sign-out");
        sign_out_handle.await.expect("sign_out task panicked");

        // Only now does the parked activation proceed.
        let (synced, schema) = activate_handle
            .await
            .expect("activate task panicked")
            .expect("activate returned Err");
        assert!(synced, "a bound tenant still starts a session");
        assert_eq!(schema, "tenant_target");

        // The invariant this issue exists to guarantee: sign-out ran to
        // completion — wiping tenant_target's persisted session — before the
        // activation's resume read could observe it, so nothing was seeded onto
        // the token bus. A sign-out is never silently undone by an in-flight
        // switch.
        assert!(
            svc.token_store.current().await.is_none(),
            "no token may be in the store once both operations have completed — a \
             sign-out must never be silently undone by an in-flight switch"
        );
        {
            let active = svc.active.lock().await;
            let active = active.as_ref().expect("the activation is recorded active");
            assert_eq!(active.db_id, db_b_id_for_assert);
            assert_eq!(active.schema, "tenant_target");
        }

        svc.deactivate_locked().await;
    }

    /// Tenant-scoped control-plane RPCs (membership, enable-sync) follow the
    /// active database (ADR-053): `active_schema`/`active_node_service` resolve the
    /// switched tenant, and fall back to the boot config when no session is active.
    #[tokio::test]
    async fn control_plane_helpers_follow_the_active_database() {
        let (svc, dir) = make_test_svc().await;
        // No active session → boot fallback (make_test_config schema = tenant_demo).
        assert_eq!(svc.active_schema().await, "tenant_demo");

        // Bind + activate a database to a DIFFERENT tenant.
        let entry = svc
            .manager
            .create("Ws".into(), Some(dir.path().join("ws.db")))
            .await
            .unwrap();
        svc.bind_tenant(entry.id.to_string(), "tenant_other".into(), "c-o".into())
            .await
            .unwrap();

        assert_eq!(
            svc.active_schema().await,
            "tenant_other",
            "control plane follows the switched tenant"
        );
        // The active node service is the switched database's (its bound tenant is
        // tenant_other), not the boot one (which is unbound).
        assert_eq!(
            crate::sync_settings::get_bound_tenant(&svc.active_node_service().await.unwrap())
                .await
                .unwrap(),
            Some(("tenant_other".to_string(), "c-o".to_string()))
        );

        // Deactivate → back to the boot schema.
        svc.deactivate_locked().await;
        assert_eq!(svc.active_schema().await, "tenant_demo");
    }

    /// Regression: `activate` keys its idempotent no-op on the target's ACTUAL
    /// bound tenant, so a runtime rebind (local-only → bound) starts a session
    /// instead of being swallowed by "already active on this db".
    #[tokio::test]
    async fn activate_re_reads_binding_after_a_rebind() {
        let (svc, dir) = make_test_svc().await;
        let entry = svc
            .manager
            .create("Rebind".into(), Some(dir.path().join("rebind.db")))
            .await
            .unwrap();
        let db_id = entry.id.to_string();

        // Active while unbound → local-only, recorded active with no session.
        let (synced, _) = svc.activate(db_id.clone()).await.unwrap();
        assert!(!synced);

        // Bind it, then activate the SAME id again → must start a session.
        let ns = svc
            .manager
            .get_or_open(&entry.id)
            .await
            .unwrap()
            .node_service_grpc
            .node_service();
        crate::sync_settings::set_bound_tenant(&ns, "tenant_demo", "c-demo")
            .await
            .unwrap();
        let (synced, schema) = svc.activate(db_id.clone()).await.unwrap();
        assert!(
            synced,
            "a rebind must re-activate, not be swallowed by the no-op check"
        );
        assert_eq!(schema, "tenant_demo");
        svc.deactivate_locked().await;
    }

    /// Regression: `interactive_signin_target` (what `InitiateOAuth` now resolves
    /// against instead of unconditionally the boot database) must follow a
    /// switched database's OWN tenant, not fall back to the boot config's
    /// `tenant_demo`. Before the fix, a re-authentication after switching to a
    /// different tenant would silently restart sync on the boot database while the
    /// switched one kept not syncing.
    #[tokio::test]
    async fn interactive_signin_target_follows_a_switched_database() {
        let (svc, dir) = make_test_svc().await;
        // No session active yet → falls back to the boot database, unchanged from
        // the original behavior (first-ever sign-in has nothing to follow).
        let (db_id, _ns, config, _state) = svc.interactive_signin_target().await.unwrap();
        assert_eq!(db_id, svc.default_db_id);
        assert_eq!(config.schema, "tenant_demo");

        // Switch to a DIFFERENT tenant.
        let entry = svc
            .manager
            .create("Ws".into(), Some(dir.path().join("ws.db")))
            .await
            .unwrap();
        let switched_id = entry.id.to_string();
        svc.bind_tenant(switched_id.clone(), "tenant_other".into(), "c-o".into())
            .await
            .unwrap();

        let (db_id, ns, config, _state) = svc.interactive_signin_target().await.unwrap();
        assert_eq!(
            db_id, switched_id,
            "must target the switched database, not the boot one"
        );
        assert_eq!(
            config.schema, "tenant_other",
            "must use the switched database's own tenant schema, not the boot config's"
        );
        assert_eq!(
            crate::sync_settings::get_bound_tenant(&ns).await.unwrap(),
            Some(("tenant_other".to_string(), "c-o".to_string())),
            "the resolved NodeService must be the switched database's own"
        );

        svc.deactivate_locked().await;
    }

    /// Edge case: an active database with NO tenant bound (local-only) has
    /// nothing to sign in against. Falling back to the boot database here would
    /// silently reintroduce the same mistargeting bug for a different reason, so
    /// this must be reported as an error instead.
    #[tokio::test]
    async fn interactive_signin_target_errors_on_a_local_only_active_database() {
        let (svc, dir) = make_test_svc().await;
        let entry = svc
            .manager
            .create("Local".into(), Some(dir.path().join("local.db")))
            .await
            .unwrap();
        let db_id = entry.id.to_string();
        svc.activate(db_id).await.unwrap();

        // `unwrap_err` needs the whole tuple to be `Debug`, which `NodeService`
        // isn't — match instead.
        let err = match svc.interactive_signin_target().await {
            Ok(_) => panic!("expected a local-only target to error"),
            Err(e) => e,
        };
        assert!(
            err.to_string().contains("local-only"),
            "unexpected error: {err}"
        );
    }

    /// End-to-end at the RPC boundary: `InitiateOAuth` against a local-only
    /// active database must fail the RPC itself (FAILED_PRECONDITION) rather than
    /// silently spawning a session against the boot database.
    #[tokio::test]
    async fn initiate_o_auth_fails_precondition_for_a_local_only_active_database() {
        let (svc, dir) = make_test_svc().await;
        let entry = svc
            .manager
            .create("Local".into(), Some(dir.path().join("local.db")))
            .await
            .unwrap();
        let db_id = entry.id.to_string();
        svc.activate(db_id).await.unwrap();

        let status = svc
            .initiate_o_auth(Request::new(InitiateOAuthRequest {
                worker_url: "http://127.0.0.1:1".into(),
                user_hint: String::new(),
                provider: String::new(),
            }))
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
    }

    /// Regression, wired through a real `CloudSyncSvc`: a database bound and
    /// activated (a live orchestrator session, matching `bind_tenant_writes_binding_and_activates`)
    /// must have its session cancelled if a DIFFERENT `activate()` call's unbound
    /// branch lands after it — the concurrent-activate race, exercised through the
    /// same `session_registrar()` handle `activate` itself uses (proving the fix's
    /// wiring, not just the bare `SessionRegistrar` unit in `cloud_sync::tests`).
    #[tokio::test]
    async fn concurrent_unbound_activation_cancels_a_racing_bound_session() {
        let (svc, dir) = make_test_svc().await;
        let bound = svc
            .manager
            .create("Bound".into(), Some(dir.path().join("bound.db")))
            .await
            .unwrap();
        let (synced, _) = svc
            .bind_tenant(bound.id.to_string(), "tenant_bound".into(), "c-b".into())
            .await
            .unwrap();
        assert!(
            synced,
            "precondition: the bound database is actively syncing"
        );
        let bound_cancel = svc
            .active
            .lock()
            .await
            .as_ref()
            .unwrap()
            .cancel
            .clone()
            .expect("the bound database has a live orchestrator token");
        assert!(!bound_cancel.is_cancelled());

        // Simulate the reported race's interleaving: an unbound `activate()`
        // call's write lands AFTER the bound one already won the slot (rather than
        // before it, which `deactivate()` already handles correctly in the
        // sequential case).
        svc.session_registrar()
            .begin_local_only("db-unbound".into())
            .await;

        assert!(
            bound_cancel.is_cancelled(),
            "the unbound write must cancel the bound session it replaces, or its \
             orchestrator keeps running forever with nothing able to cancel it \
             (double-sync)"
        );
        let active = svc.active.lock().await;
        let active = active.as_ref().unwrap();
        assert_eq!(active.db_id, "db-unbound");
        assert!(active.cancel.is_none());
    }

    /// Regression: `GetIdentity` must return the ACTIVE database's own bound
    /// person id, not the boot database's `sync_state` field. A switched
    /// database's identity bind is recorded in its OWN per-database sync-state
    /// file (`identity::ensure_identity_bound` writes through the session's own
    /// handle, not the boot one) — before the fix, `GetIdentity` always read
    /// `self.sync_state`, so a switched-to database's admin controls stayed
    /// hidden because the returned id matched no row in that tenant's roster.
    #[tokio::test]
    async fn get_identity_follows_the_active_database_not_the_boot_one() {
        let (svc, dir) = make_test_svc().await;

        // The boot database is bound to a DIFFERENT person than the switched-to
        // one — the pre-fix bug returns this value even after the switch.
        {
            let mut st = svc.sync_state.lock().await;
            st.set_bound_person_id("person-boot", "uid-boot");
            st.save().unwrap();
        }

        let entry = svc
            .manager
            .create("Ws".into(), Some(dir.path().join("ws.db")))
            .await
            .unwrap();
        let db_id = entry.id.to_string();
        svc.bind_tenant(db_id.clone(), "tenant_other".into(), "c-o".into())
            .await
            .unwrap();

        // Record the switched database's OWN identity bind directly in its own
        // per-database sync-state file — what a real reconnect's
        // `ensure_identity_bound` does.
        let db_file = svc.database_path(&db_id).await.unwrap();
        let switched_state = super::super::load_sync_state_for_db(
            &svc.state_root,
            &svc.config.user_id,
            &db_id,
            &db_file,
        )
        .await
        .unwrap();
        {
            let mut st = switched_state.lock().await;
            st.set_bound_person_id("person-switched", "uid-switched");
            st.save().unwrap();
        }

        let resp = svc
            .get_identity(Request::new(GetIdentityRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            resp.person_node_id, "person-switched",
            "GetIdentity must follow the active database, not the boot one"
        );

        svc.deactivate_locked().await;
    }

    /// With no active session, `GetIdentity` keeps its original behavior —
    /// the boot database's own bound person.
    #[tokio::test]
    async fn get_identity_falls_back_to_the_boot_database_when_nothing_is_active() {
        let (svc, _dir) = make_test_svc().await;
        {
            let mut st = svc.sync_state.lock().await;
            st.set_bound_person_id("person-boot", "uid-boot");
            st.save().unwrap();
        }
        let resp = svc
            .get_identity(Request::new(GetIdentityRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(resp.person_node_id, "person-boot");
    }

    /// Structural proof of the disconnect→cancel wiring: dropping the
    /// `CancelOnDrop` response wrapper — which is exactly what tonic does when a
    /// client disconnects mid-stream — cancels the token its `DropGuard` owns.
    /// `InitiateMigration` hands this wrapper the per-RPC child token, so this
    /// drop is what stops the in-flight cloud writes without waiting for the task
    /// to reach its next send.
    #[tokio::test]
    async fn cancel_on_drop_cancels_token_when_stream_dropped() {
        let token = CancellationToken::new();
        let (_tx, rx) = mpsc::channel::<Result<MigrationProgressEvent, Status>>(1);
        let stream = CancelOnDrop {
            inner: tokio_stream::wrappers::ReceiverStream::new(rx),
            _guard: token.clone().drop_guard(),
        };
        assert!(
            !token.is_cancelled(),
            "token stays live while the response stream is held"
        );
        drop(stream);
        assert!(
            token.is_cancelled(),
            "dropping the response stream (client disconnect) must cancel the child token"
        );
    }

    /// The migration derives its cancel token via `self.cancel.child_token()`, so
    /// a daemon shutdown (cancelling the daemon token) still cancels an in-flight
    /// migration — the child inherits the parent's cancellation.
    #[test]
    fn migration_child_token_is_cancelled_by_daemon_shutdown() {
        let daemon = CancellationToken::new();
        let child = daemon.child_token();
        assert!(!child.is_cancelled());
        daemon.cancel();
        assert!(
            child.is_cancelled(),
            "cancelling the daemon token must cancel the per-RPC child"
        );
    }

    /// Per-RPC scoping: cancelling the child (a client disconnect) must NOT
    /// cancel the daemon token — only this one migration stops; the daemon and
    /// every other session keep running. This is the whole point of scoping to a
    /// child instead of reusing the global token.
    #[test]
    fn migration_child_cancel_does_not_cancel_daemon() {
        let daemon = CancellationToken::new();
        let child = daemon.child_token();
        child.cancel();
        assert!(child.is_cancelled());
        assert!(
            !daemon.is_cancelled(),
            "a per-RPC cancel must not tear down the daemon token"
        );
    }

    /// The per-database gate factory must mint a SEPARATE gate for each database.
    ///
    /// This is the failure mode worth pinning: `set_subtree_access_gate` ignores a second
    /// call, so if the factory ever returned one shared instance, the first database's
    /// `guarded_db_id` would stick and every other database would be answered against the
    /// wrong tenant — a confident wrong answer rather than a missing one. Pointer identity
    /// is the check because the factory's return type is erased to `dyn SubtreeAccessGate`.
    #[tokio::test]
    async fn subtree_gate_factory_builds_a_distinct_gate_per_database() {
        let (svc, _dir) = make_test_svc().await;
        let factory = svc.subtree_gate_factory();

        let a = factory("db-alpha");
        let b = factory("db-beta");
        assert!(
            !Arc::ptr_eq(&a, &b),
            "each database must get its own gate instance, not a shared one"
        );

        // Two calls for the SAME id are still separate instances — the factory holds no
        // cache whose entry could be handed to a second database after an evict/reopen.
        let a_again = factory("db-alpha");
        assert!(!Arc::ptr_eq(&a, &a_again));
    }

    /// A mock PostgREST serving one canned response per `/rpc/<name>` path, for
    /// handlers that make several calls. Each connection gets one response and is
    /// closed; every request received is forwarded on the returned channel. A
    /// status line of `"hang"` accepts the request and never answers. Request
    /// bodies are read up to Content-Length (reqwest's `.json()` always sets it;
    /// a chunked body would be cut short).
    async fn mock_postgrest_routes(
        routes: Vec<(&'static str, &'static str, String)>,
    ) -> (String, mpsc::UnboundedReceiver<String>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (req_tx, req_rx) = mpsc::unbounded_channel::<String>();
        let routes = Arc::new(routes);
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let routes = Arc::clone(&routes);
                let req_tx = req_tx.clone();
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 4096];
                    // Read the head, then the body up to Content-Length.
                    loop {
                        let n = sock.read(&mut chunk).await.unwrap_or(0);
                        if n == 0 {
                            break;
                        }
                        buf.extend_from_slice(&chunk[..n]);
                        let text = String::from_utf8_lossy(&buf).to_string();
                        if let Some(head_end) = text.find("\r\n\r\n") {
                            let len = text[..head_end]
                                .lines()
                                .find_map(|l| {
                                    let (k, v) = l.split_once(':')?;
                                    k.eq_ignore_ascii_case("content-length")
                                        .then(|| v.trim().parse::<usize>().ok())?
                                })
                                .unwrap_or(0);
                            if buf.len() >= head_end + 4 + len {
                                break;
                            }
                        }
                    }
                    let req = String::from_utf8_lossy(&buf).into_owned();
                    let _ = req_tx.send(req.clone());
                    let (status_line, body) = routes
                        .iter()
                        .find(|(rpc, _, _)| req.starts_with(&format!("POST /rest/v1/rpc/{rpc} ")))
                        .map(|(_, st, b)| (*st, b.clone()))
                        .unwrap_or(("500 Internal Server Error", "{}".to_string()));
                    if status_line == "hang" {
                        std::future::pending::<()>().await;
                    }
                    let resp = format!(
                        "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });
        (format!("http://{addr}"), req_rx)
    }

    /// Run ListMembers for `coll-1` against a mock serving `list_members` (a
    /// one-admin roster) and the given `stakeholder_gate_allows_me` response.
    async fn list_members_with_gate(
        gate_status: &'static str,
        gate_body: &str,
    ) -> (
        Result<ListMembersResponse, Status>,
        mpsc::UnboundedReceiver<String>,
    ) {
        let roster = serde_json::json!([
            {"person_node_id": "person-a", "permission": "admin"}
        ])
        .to_string();
        let (base, rx) = mock_postgrest_routes(vec![
            ("list_members", "200 OK", roster),
            (
                "stakeholder_gate_allows_me",
                gate_status,
                gate_body.to_string(),
            ),
        ])
        .await;
        let (mut svc, _dir) = make_test_svc().await;
        svc.config.base_url = base;
        svc.token_store
            .set(TokenEntry {
                access_token: "jwt-abc".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;
        let res = svc
            .list_members(Request::new(ListMembersRequest {
                collection_id: "coll-1".into(),
            }))
            .await
            .map(Response::into_inner);
        (res, rx)
    }

    #[tokio::test]
    async fn list_members_reports_stakeholder_gate_allows() {
        let (res, mut rx) = list_members_with_gate("200 OK", "true").await;
        let res = res.expect("list_members succeeds");
        assert_eq!(res.stakeholder_gate_allows_caller, Some(true));
        assert_eq!(res.members.len(), 1);
        assert_eq!(res.members[0].person_id, "person-a");
        assert_eq!(res.members[0].permission, "admin");

        // Both RPCs were called, for the same collection and the same tenant.
        let mut reqs = vec![rx.recv().await.unwrap(), rx.recv().await.unwrap()];
        reqs.sort();
        assert!(
            reqs[0].starts_with("POST /rest/v1/rpc/list_members "),
            "{}",
            reqs[0]
        );
        assert!(
            reqs[1].starts_with("POST /rest/v1/rpc/stakeholder_gate_allows_me "),
            "{}",
            reqs[1]
        );
        for req in &reqs {
            assert!(req.contains("\"p_collection\":\"coll-1\""), "{req}");
            assert!(
                req.to_ascii_lowercase()
                    .contains("accept-profile: tenant_demo"),
                "{req}"
            );
            assert!(req.contains("Bearer jwt-abc"), "{req}");
        }
    }

    #[tokio::test]
    async fn list_members_reports_stakeholder_gate_refuses() {
        let (res, _rx) = list_members_with_gate("200 OK", "false").await;
        assert_eq!(res.unwrap().stakeholder_gate_allows_caller, Some(false));
    }

    /// A tenant whose schema predates the gate function: PostgREST answers PGRST202
    /// (function not found). The roster still comes back and the flag is unknown,
    /// not false, so a client doesn't hide controls the caller may still use.
    #[tokio::test]
    async fn list_members_gate_absent_is_unknown_not_false() {
        let body = serde_json::json!({
            "code": "PGRST202",
            "message": "Could not find the function tenant_demo.stakeholder_gate_allows_me(p_collection) in the schema cache",
            "details": null,
            "hint": null
        })
        .to_string();
        let (res, _rx) = list_members_with_gate("404 Not Found", &body).await;
        let res = res.expect("roster survives a missing gate function");
        assert_eq!(res.stakeholder_gate_allows_caller, None);
        assert_eq!(res.members.len(), 1);
    }

    #[tokio::test]
    async fn list_members_gate_error_or_odd_body_is_unknown() {
        let (res, _rx) = list_members_with_gate("500 Internal Server Error", "{}").await;
        assert_eq!(res.unwrap().stakeholder_gate_allows_caller, None);
        let (res, _rx) = list_members_with_gate(
            "403 Forbidden",
            &serde_json::json!({"code": "42501", "message": "permission denied"}).to_string(),
        )
        .await;
        assert_eq!(res.unwrap().stakeholder_gate_allows_caller, None);
        let (res, _rx) = list_members_with_gate("200 OK", "null").await;
        assert_eq!(res.unwrap().stakeholder_gate_allows_caller, None);
    }

    /// A gate call that never answers must not hold the roster: past the gate
    /// timeout ListMembers answers with the roster and an unknown flag.
    #[tokio::test]
    async fn list_members_hanging_gate_times_out_to_unknown() {
        let started = std::time::Instant::now();
        let (res, _rx) = list_members_with_gate("hang", "").await;
        let res = res.expect("roster survives a hanging gate");
        assert_eq!(res.stakeholder_gate_allows_caller, None);
        assert_eq!(res.members.len(), 1);
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "waited for the HTTP timeout"
        );
    }

    /// The roster's own failure still fails the call, whatever the gate says.
    #[tokio::test]
    async fn list_members_roster_refusal_still_errors() {
        let (base, _rx) = mock_postgrest_routes(vec![
            (
                "list_members",
                "403 Forbidden",
                serde_json::json!({"code": "42501", "message": "nope"}).to_string(),
            ),
            ("stakeholder_gate_allows_me", "200 OK", "true".to_string()),
        ])
        .await;
        let (mut svc, _dir) = make_test_svc().await;
        svc.config.base_url = base;
        svc.token_store
            .set(TokenEntry {
                access_token: "jwt-abc".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;
        let err = svc
            .list_members(Request::new(ListMembersRequest {
                collection_id: "coll-1".into(),
            }))
            .await
            .expect_err("roster refusal surfaces");
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
    }
}
