//! `CloudSyncService` gRPC adapter: the tonic trait impl on [`CloudSyncSvc`],
//! plus the small status/proto mapping helpers it uses.
//!
//! Owns the `watch::Sender<SyncStatusEvent>` driving the `WatchSyncStatus`
//! stream. `InitiateOAuth` starts a sign-in task: it runs the PKCE flow in the
//! browser (the token is brokered by the cloud Worker), stores the resulting JWT
//! and binds the workspace. Which local database it binds is the person's choice
//! (ADR-106, `bind_choice.rs`): every bind except the owner's first creates a new empty
//! database after `ConfirmBind`, and the owner's first bind of the database they have
//! waits in the first-sync gate until `ConfirmFirstSync`; nothing of local content syncs
//! before that. Once the first sync is confirmed, the gate hands off to [`spawn_orchestrator`], which builds a
//! [`nodespace_sync::SupabaseSyncService`] on that JWT and bridges its status
//! into the gRPC-facing watch channel.
//!
//! The dev/test boot path (`--auto-signin`, debug builds only) starts on a
//! pre-acquired access token (no password grant exists) and calls
//! [`spawn_orchestrator`] directly, so the daemon can come up with sync already
//! running for the two-daemon smoke that has no browser.

use std::time::Duration;

use anyhow::anyhow;
use nodespace_sync::SyncStatus;
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use tokio_stream::wrappers::WatchStream;
use tokio_stream::StreamExt;
use tonic::{Request, Response, Status};
use tracing::{debug, error, info, warn};

use crate::auth::pkce::{RefusalReason, SigninRefused};
use crate::auth::{Pkce, RefreshOutcome, TokenEntry};
use crate::pb::cloud_sync_service_server::CloudSyncService as CloudSyncServiceGrpc;
use crate::pb::sync_status_event::Reason as PbReason;
use crate::pb::sync_status_event::State as PbState;
use crate::pb::{
    ActivateDatabaseRequest, ActivateDatabaseResponse, AddPersonRequest, AddPersonResponse,
    BindChoicePrompt, BindTenantRequest, BindTenantResponse, CancelSignInRequest,
    CancelSignInResponse, ChatSyncInfo, ClearSavedCopiesRequest, ClearSavedCopiesResponse,
    CollectionAdminState, ConfirmBindRequest, ConfirmBindResponse, ConfirmFirstSyncRequest,
    ConfirmFirstSyncResponse, ConflictNotification, DeleteSavedCopyRequest,
    DeleteSavedCopyResponse, DismissAllRefusedRelationshipsRequest,
    DismissAllRefusedRelationshipsResponse, DismissRefusedRelationshipRequest,
    DismissRefusedRelationshipResponse, GetCachedPeopleRequest, GetCachedPeopleResponse,
    GetChatSyncRequest, GetCollectionAdminStateRequest, GetIdentityRequest, GetIdentityResponse,
    InitiateOAuthRequest, InitiateOAuthResponse, IntentInfo, IntentRef, LeaveCollectionRequest,
    LeaveWorkspaceRequest, ListIntentsRequest, ListIntentsResponse, ListMembersRequest,
    ListMembersResponse, ListPeopleRequest, ListPeopleResponse, ListRefusedRelationshipsRequest,
    ListRefusedRelationshipsResponse, ListSavedCopiesRequest, ListSavedCopiesResponse,
    ListTenantMembersRequest, ListTenantMembersResponse, ListWorkspacesRequest,
    ListWorkspacesResponse, Member, MembershipAck, OpenCollectionToEveryoneRequest, PersonEntry,
    PrepareForUpdateRequest, PrepareForUpdateResponse, RefusedRelationship,
    ReleaseUpdateHoldRequest, ReleaseUpdateHoldResponse, RemoveFromWorkspaceRequest,
    RemoveMemberRequest, RemovePersonRequest, RemovePersonResponse, SavedCopy, SetChatSyncRequest,
    SetMemberRequest, SetPersonRoleRequest, SignOutRequest, SignOutResponse, SyncStatusEvent,
    TenantMember, TriggerSyncRequest, TriggerSyncResponse, WatchConflictsRequest,
    WatchIntentsRequest, WatchSyncStatusRequest, WorkspaceInfo,
};
use chrono::{Duration as ChronoDuration, Utc};
use nodespace_sync::membership_read_cache::{self, PersonRow, RosterRow};
use nodespace_sync::pull::membership::{
    fetch_my_tenant_memberships, select_tenant, TenantMembership, TenantSelection,
};

use super::bind::{bind_workspace, discover_workspace_kind, BindContext, BindResult};
use super::bind_choice::{
    decide, restore_prior, BindChoice, BindChoiceGate, Pending, SigninTarget, Step,
};
use super::first_sync::{ConfirmError, FirstSyncGate, Launch};
use super::membership_rpc::{ack, add_response, refusal_of, remove_response, ChangeRequest};
use super::CloudSyncSvc;
#[cfg(test)]
use super::SyncConfig;
use nodespace_sync::membership_intents::IntentKind;

/// What the daemon says when a Saved copy is still the only copy of an unfinished delete.
/// The app shows it as is.
const STILL_NEEDED_MESSAGE: &str =
    "This copy is still needed for an unfinished delete; try again later.";

/// The wire form of a conflict notice (`WatchConflicts`).
pub fn conflict_notice_to_pb(
    n: &nodespace_sync::conflict_journal::ConflictNotice,
) -> ConflictNotification {
    use crate::pb::conflict_notification::Cause as PbCause;
    use nodespace_sync::conflict_journal::ConflictCause;
    let cause = match n.cause {
        ConflictCause::Occ => PbCause::Occ,
        ConflictCause::DeleteWins => PbCause::DeleteWins,
        ConflictCause::Rls => PbCause::Rls,
        ConflictCause::UnsyncedAtRemoval => PbCause::UnsyncedAtRemoval,
        ConflictCause::PushedEditLost => PbCause::PushedEditLost,
    };
    ConflictNotification {
        node_id: n.node_id.clone(),
        cause: cause as i32,
        detected_at: n.detected_at.to_rfc3339(),
    }
}

/// Is `copy` a superseded edit whose text the note still holds, unchanged? Such a copy
/// keeps nothing the note lacks, and showing it only buries the ones that do. Only a
/// whole text that was not cut for the list counts, and only a note that exists: a
/// deleted note's text is exactly what the copy is for.
///
/// A built-in root yielded to the workspace's row at first contact is the exception: the
/// note still holds the person's text, but the workspace does not, so the copy is the
/// only sign that the text is not shared, and it stays in the list while the root is held
/// back (`sync_state` says so; without one nothing is known and the copy is hidden).
async fn copy_matches_current_note(
    ns: &Arc<nodespace_core::NodeService>,
    sync_state: Option<&Arc<tokio::sync::Mutex<nodespace_sync::state::SyncStateManager>>>,
    copy: &nodespace_sync::conflict_journal::SavedCopy,
) -> bool {
    use nodespace_sync::conflict_journal::KIND_SUPERSEDED_EDIT;
    if copy.kind != KIND_SUPERSEDED_EDIT || copy.cause != "occ" || copy.text_truncated {
        return false;
    }
    if !matches!(
        ns.get_node(&copy.node_id).await,
        Ok(Some(node)) if node.content == copy.text
    ) {
        return false;
    }
    match sync_state {
        Some(st) => !st.lock().await.first_contact_text_held_back(&copy.node_id),
        None => true,
    }
}

/// The most refused relationships one `ListRefusedRelationships` answer carries.
const MAX_LISTED_REFUSALS: usize = 200;
/// The most characters of a node's first line a refused relationship's row shows.
const REFUSED_END_TITLE_CHARS: usize = 80;

/// The first non-empty line of node `id`'s text on this device, cut short; empty when the
/// node is not here or no node service could be opened.
async fn refused_end_title(ns: Option<&Arc<nodespace_core::NodeService>>, id: &str) -> String {
    let Some(ns) = ns else {
        return String::new();
    };
    let Ok(Some(node)) = ns.get_node(id).await else {
        return String::new();
    };
    let line = node
        .content
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or_default();
    if line.chars().count() > REFUSED_END_TITLE_CHARS {
        let cut: String = line.chars().take(REFUSED_END_TITLE_CHARS).collect();
        format!("{cut}…")
    } else {
        line.to_string()
    }
}

/// The wire form of a journal record in the saved-copies list.
fn saved_copy_to_pb(c: nodespace_sync::conflict_journal::SavedCopy) -> SavedCopy {
    SavedCopy {
        kind: c.kind.to_string(),
        when: c.when.to_rfc3339(),
        node_id: c.node_id,
        title: c.title,
        text: c.text,
        text_truncated: c.text_truncated,
        cause: c.cause.to_string(),
        reason: c.reason.to_string(),
        workspace: c.workspace,
        entry_id: c.entry_id,
    }
}

pub fn sync_status_to_pb(s: &SyncStatus) -> SyncStatusEvent {
    let (state, detail) = match s {
        SyncStatus::Disconnected => (PbState::Disconnected, String::new()),
        SyncStatus::Connecting => (PbState::Connecting, String::new()),
        SyncStatus::Connected => (PbState::Connected, String::new()),
        SyncStatus::Degraded { reason } => (PbState::Error, reason.clone()),
    };
    SyncStatusEvent {
        state: state as i32,
        detail,
        ..Default::default()
    }
}

/// Shape a discovery row into its gRPC wire form. Absent optional fields
/// serialize as empty strings, matching the proto's no-null-scalars convention.
fn workspace_to_info(m: &TenantMembership) -> WorkspaceInfo {
    WorkspaceInfo {
        tenant_schema: m.schema_name().to_string(),
        display_name: m.display_name.clone().unwrap_or_default(),
        person_node_id: m.person_node_id.clone().unwrap_or_default(),
        role: m.role.clone().unwrap_or_default(),
        status: m.status.as_str().to_string(),
        source: m.source.clone().unwrap_or_default(),
        database_id: String::new(),
        active: false,
    }
}

/// Map a `list_tenant_members` PostgREST row into a `TenantMember`. Field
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

/// Total time the best-effort IdP logout may take. It runs after the local wipe, so it only
/// bounds how long a sign-out call stays open, well under the app's own deadline.
const IDP_LOGOUT_TIMEOUT: Duration = Duration::from_secs(2);

/// Total time all IdP revokes of one sign-out (the live session and any other
/// workspace's) may take together, run concurrently. Under the app's own SignOut
/// deadline, so a slow IdP never makes a completed sign-out look timed out.
const IDP_REVOKE_TOTAL: Duration = Duration::from_secs(3);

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
/// membership and roster row mappers).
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
        let attempt_id = uuid::Uuid::new_v4().to_string();
        info!(attempt = %attempt_id, "InitiateOAuth: starting");

        // Resolved synchronously (before opening a browser) so an unavailable
        // configuration or a stale target fails fast as an RPC error instead of
        // only surfacing later via the status stream.
        self.start_signin(
            attempt_id.clone(),
            req.user_hint,
            crate::auth::pkce::open_system_browser,
        )
        .await?;
        Ok(Response::new(InitiateOAuthResponse { attempt_id }))
    }

    async fn cancel_sign_in(
        &self,
        _req: Request<CancelSignInRequest>,
    ) -> Result<Response<CancelSignInResponse>, Status> {
        let mut was_in_progress = self.signin.cancel(&self.status_tx).await;
        // A sign-in waiting for the person's choice of database ends here too: nothing
        // was created or bound, so only the status goes back to signed out.
        if let Some(prior) = self.bind_choice.clear().await {
            restore_prior(&self.status_tx, prior);
            was_in_progress = true;
        }
        info!(was_in_progress, "CancelSignIn");
        Ok(Response::new(CancelSignInResponse { was_in_progress }))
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
        let email_rx = self.user_email_rx.clone();
        let workspace_rx = self.workspace_rx.clone();
        let stream = WatchStream::new(self.status_rx.clone())
            .map(move |mut ev| {
                ev.user_email = email_rx.borrow().clone();
                ev.workspace = workspace_rx.borrow().clone();
                ev
            })
            .map(Ok);
        // Ends when the daemon stops serving: the sender lives in this service, which
        // tonic holds until the drain finishes, so it would otherwise hold the drain.
        let stream = futures::stream::StreamExt::take_until(
            stream,
            self.serving_ended.clone().cancelled_owned(),
        );
        Ok(Response::new(Box::pin(stream)))
    }

    type WatchConflictsStream = std::pin::Pin<
        Box<dyn tokio_stream::Stream<Item = Result<ConflictNotification, Status>> + Send + 'static>,
    >;

    /// One event per superseded local edit, from the daemon-lifetime channel the
    /// conflict journal reports on. A subscriber that falls behind skips the notices
    /// it missed (the journal still holds every record) rather than failing the
    /// stream.
    async fn watch_conflicts(
        &self,
        _req: Request<WatchConflictsRequest>,
    ) -> Result<Response<Self::WatchConflictsStream>, Status> {
        let stream = tokio_stream::wrappers::BroadcastStream::new(self.conflict_tx.subscribe())
            .filter_map(Result::ok)
            .map(|n| conflict_notice_to_pb(&n))
            .map(Ok);
        // Ends when the daemon stops serving (see `watch_sync_status`).
        let stream = futures::stream::StreamExt::take_until(
            stream,
            self.serving_ended.clone().cancelled_owned(),
        );
        Ok(Response::new(Box::pin(stream)))
    }

    /// The copies in the local conflict journal, newest first. Reads the journal file for
    /// this user directly (no session, no workspace): it answers signed out and after a
    /// removal wipe, which is when the person needs the text back.
    async fn list_saved_copies(
        &self,
        req: Request<ListSavedCopiesRequest>,
    ) -> Result<Response<ListSavedCopiesResponse>, Status> {
        use nodespace_sync::conflict_journal::{read_all_saved_copies, window_saved_copies};
        let want = req.into_inner().limit as usize;
        let state_root = self.state_root.clone();
        let user_id = self.config.user_id.clone();
        // The active database's notes, to leave out copies of text the note still has.
        // Best effort: the list also answers signed out and after a removal wipe, when
        // there may be no database to ask, and then nothing is left out.
        let node_service = self.active_node_service_best_effort().await;
        // That database's sync state, to keep a copy of text the workspace does not hold.
        let sync_state = match &node_service {
            Some(_) => self
                .sync_state_of(&self.active_or_default_db_id().await)
                .await
                .ok(),
            None => None,
        };
        // Records already on disk from before a copy of unchanged text stopped being
        // made are left out here, not deleted: they hold nothing the note lacks, and the
        // journal itself stays append-only. The filter runs over the whole journal before
        // the list caps, so hidden copies neither use up the window nor the byte budget,
        // and the hidden count is exact.
        let all = tokio::task::spawn_blocking(move || read_all_saved_copies(&state_root, &user_id))
            .await
            .map_err(|e| Status::internal(format!("could not read the saved copies: {e}")))?;
        let mut shown = Vec::with_capacity(all.copies.len());
        let mut hidden = 0usize;
        for copy in all.copies {
            if let Some(ns) = &node_service {
                if copy_matches_current_note(ns, sync_state.as_ref(), &copy).await {
                    hidden += 1;
                    continue;
                }
            }
            shown.push(copy);
        }
        let copies = window_saved_copies(shown, want);
        Ok(Response::new(ListSavedCopiesResponse {
            copies: copies.into_iter().map(saved_copy_to_pb).collect(),
            total: u32::try_from(all.total.saturating_sub(hidden)).unwrap_or(u32::MAX),
        }))
    }

    /// Remove one Saved copy from the local journal. Works signed out, like the list. The
    /// person's own deletion: the daemon never removes a copy by itself.
    async fn delete_saved_copy(
        &self,
        req: Request<DeleteSavedCopyRequest>,
    ) -> Result<Response<DeleteSavedCopyResponse>, Status> {
        let entry_id = req.into_inner().entry_id;
        if entry_id.is_empty() {
            return Err(Status::invalid_argument("entry_id is required"));
        }
        let journal = super::apply::journal_for_user(
            &self.state_root,
            &self.config.user_id,
            &self.conflict_tx,
        );
        let removal = tokio::task::spawn_blocking(move || journal.delete_entry(&entry_id))
            .await
            .map_err(|e| Status::internal(format!("could not delete the saved copy: {e}")))?
            .map_err(|e| Status::internal(format!("could not delete the saved copy: {e}")))?;
        match removal {
            nodespace_sync::conflict_journal::EntryRemoval::Removed(removed) => {
                Ok(Response::new(DeleteSavedCopyResponse {
                    removed: u32::try_from(removed).unwrap_or(u32::MAX),
                }))
            }
            nodespace_sync::conflict_journal::EntryRemoval::StillNeeded => {
                Err(Status::failed_precondition(STILL_NEEDED_MESSAGE))
            }
        }
    }

    /// Remove every Saved copy from the local journal. Works signed out.
    async fn clear_saved_copies(
        &self,
        _req: Request<ClearSavedCopiesRequest>,
    ) -> Result<Response<ClearSavedCopiesResponse>, Status> {
        let journal = super::apply::journal_for_user(
            &self.state_root,
            &self.config.user_id,
            &self.conflict_tx,
        );
        let removed = tokio::task::spawn_blocking(move || journal.clear_all())
            .await
            .map_err(|e| Status::internal(format!("could not clear the saved copies: {e}")))?
            .map_err(|e| Status::internal(format!("could not clear the saved copies: {e}")))?;
        Ok(Response::new(ClearSavedCopiesResponse {
            removed: u32::try_from(removed).unwrap_or(u32::MAX),
        }))
    }

    /// The active database's refused relationships the person has not dismissed, with the
    /// first line of each end's text when the node is on this device. Reads this device's
    /// sync state only, so it answers signed out too.
    async fn list_refused_relationships(
        &self,
        _req: Request<ListRefusedRelationshipsRequest>,
    ) -> Result<Response<ListRefusedRelationshipsResponse>, Status> {
        let state = self
            .sync_state_of(&self.active_or_default_db_id().await)
            .await
            .map_err(|e| Status::internal(format!("could not read the sync state: {e}")))?;
        let listed = state.lock().await.listed_refused_edges();
        let total = listed.len();
        let ns = self.active_node_service_best_effort().await;
        let mut relationships = Vec::with_capacity(total.min(MAX_LISTED_REFUSALS));
        for edge in listed.into_iter().take(MAX_LISTED_REFUSALS) {
            relationships.push(RefusedRelationship {
                edge_id: edge.id(),
                from_title: refused_end_title(ns.as_ref(), &edge.in_node).await,
                to_title: refused_end_title(ns.as_ref(), &edge.out_node).await,
                rel_type: edge.rel_type,
                from_id: edge.in_node,
                to_id: edge.out_node,
                reason: edge.reason,
            });
        }
        Ok(Response::new(ListRefusedRelationshipsResponse {
            relationships,
            total: u32::try_from(total).unwrap_or(u32::MAX),
        }))
    }

    /// The person dismissed one refused relationship in the sync settings. Writes only this
    /// device's sync state: no node, no relationship and nothing in the workspace changes.
    async fn dismiss_refused_relationship(
        &self,
        req: Request<DismissRefusedRelationshipRequest>,
    ) -> Result<Response<DismissRefusedRelationshipResponse>, Status> {
        let edge_id = req.into_inner().edge_id;
        if edge_id.is_empty() {
            return Err(Status::invalid_argument("edge_id is required"));
        }
        let state = self
            .sync_state_of(&self.active_or_default_db_id().await)
            .await
            .map_err(|e| Status::internal(format!("could not read the sync state: {e}")))?;
        let dismissed = state.lock().await.dismiss_refused_edge(&edge_id);
        if dismissed {
            info!(edge_id = %edge_id, "a refused relationship was dismissed");
            self.recheck_status_notice();
        }
        Ok(Response::new(DismissRefusedRelationshipResponse {
            dismissed,
        }))
    }

    /// "Dismiss all" in the sync settings: every listed refused relationship at once.
    async fn dismiss_all_refused_relationships(
        &self,
        _req: Request<DismissAllRefusedRelationshipsRequest>,
    ) -> Result<Response<DismissAllRefusedRelationshipsResponse>, Status> {
        let state = self
            .sync_state_of(&self.active_or_default_db_id().await)
            .await
            .map_err(|e| Status::internal(format!("could not read the sync state: {e}")))?;
        let dismissed = state.lock().await.dismiss_all_refused_edges();
        if dismissed > 0 {
            info!(
                count = dismissed,
                "the refused relationships were dismissed"
            );
            self.recheck_status_notice();
        }
        Ok(Response::new(DismissAllRefusedRelationshipsResponse {
            dismissed: u32::try_from(dismissed).unwrap_or(u32::MAX),
        }))
    }

    /// Session-liveness check: refresh the token if due, else a no-op success.
    /// It never forces a sync.
    async fn trigger_sync(
        &self,
        _req: Request<TriggerSyncRequest>,
    ) -> Result<Response<TriggerSyncResponse>, Status> {
        // The rotated token is saved under the ACTIVE workspace's keychain item,
        // not the boot one: after a database switch they differ.
        let handles = self.handles_for(self.sync_state.clone(), self.active_schema().await);
        let Some(result) = handles.refresh_if_due(&self.config.user_id).await else {
            // No Supabase URL or anon key configured (sync unavailable): nothing to refresh.
            return Ok(Response::new(TriggerSyncResponse {}));
        };
        match result {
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
            ..Default::default()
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
            ..Default::default()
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
            ..Default::default()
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

    /// Remove every member grant of a collection at once (the cloud's
    /// `open_collection_to_everyone`). The cloud decides who may: a collection admin,
    /// a stakeholder of an open one, the workspace owner as the backstop of one with no
    /// active admin; never a private collection. Its refusal reaches the caller as
    /// PERMISSION_DENIED with the cloud's own text.
    async fn open_collection_to_everyone(
        &self,
        req: Request<OpenCollectionToEveryoneRequest>,
    ) -> Result<Response<MembershipAck>, Status> {
        let r = req.into_inner();
        require_non_empty("collection_id", &r.collection_id)?;
        self.membership_call(
            "open_collection_to_everyone",
            serde_json::json!({"p_collection": r.collection_id}),
        )
        .await
        .map_err(collection_admin_status)?;
        Ok(Response::new(MembershipAck {
            detail: "ok".into(),
            ..Default::default()
        }))
    }

    /// What the caller may do on a collection (the cloud's `collection_admin_state`
    /// probe), so a client shows controls instead of offering them and being refused.
    async fn get_collection_admin_state(
        &self,
        req: Request<GetCollectionAdminStateRequest>,
    ) -> Result<Response<CollectionAdminState>, Status> {
        let r = req.into_inner();
        require_non_empty("collection_id", &r.collection_id)?;
        let body = self
            .membership_call(
                "collection_admin_state",
                serde_json::json!({"p_collection": r.collection_id}),
            )
            .await
            .map_err(collection_admin_status)?;
        Ok(Response::new(collection_admin_state(&body)?))
    }

    async fn list_tenant_members(
        &self,
        _req: Request<ListTenantMembersRequest>,
    ) -> Result<Response<ListTenantMembersResponse>, Status> {
        // Tenant-wide roster: all users of the active tenant with their
        // tenant role + status. A thin pass-through over the cloud
        // `list_tenant_members` RPC — the cloud gates who may read it.
        let schema = self.active_schema().await;
        let db_id = self.active_or_default_db_id().await;
        let (body, account) = self
            .membership_call_as(&schema, "list_tenant_members", serde_json::json!({}))
            .await?;
        let rows: Vec<serde_json::Value> = serde_json::from_str(&body)
            .map_err(|e| Status::internal(format!("decode list_tenant_members: {e}")))?;
        let members: Vec<TenantMember> = rows.iter().map(tenant_member_from_row).collect();
        // Keep the last good read (best effort; the answer does not depend on it).
        let cached: Vec<RosterRow> = members
            .iter()
            .map(|m| RosterRow {
                person_id: m.person_id.clone(),
                email: m.email.clone(),
                role: m.role.clone(),
                status: m.status.clone(),
            })
            .collect();
        self.cache_read(
            account.as_deref(),
            &db_id,
            &schema,
            move |root, user, db, schema, who| {
                membership_read_cache::record_roster(
                    root,
                    user,
                    db,
                    schema,
                    who,
                    cached,
                    Utc::now(),
                )
            },
        )
        .await;
        Ok(Response::new(ListTenantMembersResponse { members }))
    }

    async fn set_person_role(
        &self,
        req: Request<SetPersonRoleRequest>,
    ) -> Result<Response<MembershipAck>, Status> {
        // Owner only: wraps the tenant `set_tenant_role(p_person, p_role)`, keyed by
        // the person NODE id (an unclaimed `list_people` entry has no identity row, so
        // the database answers P0002 for it). The database enforces the owner-only
        // rule (42501 for anyone else) and the member|tenant_admin set (22023).
        let r = req.into_inner();
        require_non_empty("person_id", &r.person_id)?;
        require_non_empty("role", &r.role)?;
        let recorded = self
            .record_membership_change(ChangeRequest {
                kind: IntentKind::SetTenantRole,
                address: None,
                person_id: Some(r.person_id),
                role: Some(r.role),
                intent_id: r.intent_id,
            })
            .await?;
        if let Some(status) = refusal_of("set_tenant_role", &recorded) {
            return Err(status);
        }
        Ok(Response::new(ack(&recorded)))
    }

    /// Admin removal (deactivation) of a bound person by person node id, via the
    /// cloud `remove_from_tenant` RPC. Thin JWT-forwarding call: the cloud enforces
    /// the admin gate, the owner-is-not-removable rule and target existence
    /// (`P0002` → NOT_FOUND). The email-keyed People flow is `remove_person`.
    async fn remove_from_workspace(
        &self,
        req: Request<RemoveFromWorkspaceRequest>,
    ) -> Result<Response<MembershipAck>, Status> {
        let r = req.into_inner();
        require_non_empty("person_id", &r.person_id)?;
        let recorded = self
            .record_membership_change(ChangeRequest {
                kind: IntentKind::RemoveFromTenant,
                address: None,
                person_id: Some(r.person_id),
                role: None,
                intent_id: r.intent_id,
            })
            .await?;
        if let Some(status) = refusal_of("remove_from_tenant", &recorded) {
            return Err(status);
        }
        Ok(Response::new(ack(&recorded)))
    }

    /// Self-leave via the cloud `leave_tenant()` (no arguments: the caller is the
    /// JWT subject). The owner cannot leave (42501 → PERMISSION_DENIED).
    async fn leave_workspace(
        &self,
        req: Request<LeaveWorkspaceRequest>,
    ) -> Result<Response<MembershipAck>, Status> {
        let recorded = self
            .record_membership_change(ChangeRequest {
                kind: IntentKind::LeaveTenant,
                address: None,
                person_id: None,
                role: None,
                intent_id: req.into_inner().intent_id,
            })
            .await?;
        if let Some(status) = refusal_of("leave_tenant", &recorded) {
            return Err(status);
        }
        Ok(Response::new(ack(&recorded)))
    }

    async fn get_chat_sync(
        &self,
        _req: Request<GetChatSyncRequest>,
    ) -> Result<Response<ChatSyncInfo>, Status> {
        let snapshot = self.chat_policy.get().await.map_err(chat_sync_status)?;
        Ok(Response::new(chat_sync_info(&snapshot)))
    }

    async fn set_chat_sync(
        &self,
        req: Request<SetChatSyncRequest>,
    ) -> Result<Response<ChatSyncInfo>, Status> {
        let r = req.into_inner();
        // The live session on a confirmed workspace is the only place the setting can be
        // changed: a pending first sync has not agreed to share anything yet.
        if self.first_sync.is_pending().await {
            return Err(Status::failed_precondition(
                "confirm the first sync before changing the AI chat setting",
            ));
        }
        let snapshot = self
            .chat_policy
            .set(r.enabled, r.confirmed_upload_count)
            .await
            .map_err(chat_sync_status)?;
        info!(
            enabled = r.enabled,
            "SetChatSync: the Sync AI chats setting was written"
        );
        Ok(Response::new(chat_sync_info(&snapshot)))
    }

    async fn prepare_for_update(
        &self,
        req: Request<PrepareForUpdateRequest>,
    ) -> Result<Response<PrepareForUpdateResponse>, Status> {
        let r = req.into_inner();
        let limit = super::update_gate::prepare_limit(r.timeout_secs);
        let hold = super::update_gate::hold_limit(r.hold_secs);
        let started = std::time::Instant::now();
        let (drained, saved) = self.stop_for_update(limit, hold).await;
        let waited_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        info!(
            drained,
            saved,
            waited_ms,
            hold_secs = hold.as_secs(),
            "PrepareForUpdate: sync paused for an update"
        );
        Ok(Response::new(PrepareForUpdateResponse {
            drained,
            saved,
            waited_ms,
        }))
    }

    async fn release_update_hold(
        &self,
        _req: Request<ReleaseUpdateHoldRequest>,
    ) -> Result<Response<ReleaseUpdateHoldResponse>, Status> {
        let released = self.resume_after_update(None).await;
        info!(released, "ReleaseUpdateHold: the update pause ended");
        Ok(Response::new(ReleaseUpdateHoldResponse { released }))
    }

    async fn add_person(
        &self,
        req: Request<AddPersonRequest>,
    ) -> Result<Response<AddPersonResponse>, Status> {
        // `add_person(email, role)`: the database normalises and validates the email,
        // checks the role and the caller (owner / tenant admin; only the owner may add
        // a tenant_admin). The daemon only refuses an obviously empty argument.
        let r = req.into_inner();
        require_non_empty("email", &r.email)?;
        require_non_empty("role", &r.role)?;
        let recorded = self
            .record_membership_change(ChangeRequest {
                kind: IntentKind::AddPerson,
                address: Some(r.email),
                person_id: None,
                role: Some(r.role),
                intent_id: r.intent_id,
            })
            .await?;
        if let Some(status) = refusal_of("add_person", &recorded) {
            return Err(status);
        }
        Ok(Response::new(add_response(&recorded)))
    }

    async fn remove_person(
        &self,
        req: Request<RemovePersonRequest>,
    ) -> Result<Response<RemovePersonResponse>, Status> {
        let r = req.into_inner();
        require_non_empty("email", &r.email)?;
        let recorded = self
            .record_membership_change(ChangeRequest {
                kind: IntentKind::RemovePerson,
                address: Some(r.email),
                person_id: None,
                role: None,
                intent_id: r.intent_id,
            })
            .await?;
        if let Some(status) = refusal_of("remove_person", &recorded) {
            return Err(status);
        }
        Ok(Response::new(remove_response(&recorded)))
    }

    async fn list_intents(
        &self,
        _req: Request<ListIntentsRequest>,
    ) -> Result<Response<ListIntentsResponse>, Status> {
        Ok(Response::new(self.intents_snapshot().await?))
    }

    async fn cancel_intent(&self, req: Request<IntentRef>) -> Result<Response<IntentInfo>, Status> {
        Ok(Response::new(
            self.intent_cancel(&req.into_inner().intent_id).await?,
        ))
    }

    async fn confirm_intent(
        &self,
        req: Request<IntentRef>,
    ) -> Result<Response<IntentInfo>, Status> {
        Ok(Response::new(
            self.intent_confirm(&req.into_inner().intent_id).await?,
        ))
    }

    async fn discard_intent(
        &self,
        req: Request<IntentRef>,
    ) -> Result<Response<IntentInfo>, Status> {
        Ok(Response::new(
            self.intent_discard(&req.into_inner().intent_id).await?,
        ))
    }

    type WatchIntentsStream = std::pin::Pin<
        Box<dyn tokio_stream::Stream<Item = Result<ListIntentsResponse, Status>> + Send + 'static>,
    >;

    /// The queue as it is now, and again after every change.
    async fn watch_intents(
        &self,
        _req: Request<WatchIntentsRequest>,
    ) -> Result<Response<Self::WatchIntentsStream>, Status> {
        let svc = self.clone();
        let changes = tokio_stream::wrappers::WatchStream::new(self.membership_queue.subscribe());
        let stream = changes.then(move |_| {
            let svc = svc.clone();
            async move { svc.intents_snapshot().await }
        });
        let stream = futures::stream::StreamExt::take_until(
            stream,
            self.serving_ended.clone().cancelled_owned(),
        );
        Ok(Response::new(Box::pin(stream)))
    }

    async fn get_cached_people(
        &self,
        _req: Request<GetCachedPeopleRequest>,
    ) -> Result<Response<GetCachedPeopleResponse>, Status> {
        Ok(Response::new(self.cached_people_response().await?))
    }

    async fn list_people(
        &self,
        _req: Request<ListPeopleRequest>,
    ) -> Result<Response<ListPeopleResponse>, Status> {
        let schema = self.active_schema().await;
        let db_id = self.active_or_default_db_id().await;
        let (body, account) = self
            .membership_call_as(&schema, "list_people", serde_json::json!({}))
            .await?;
        let rows: Vec<serde_json::Value> = serde_json::from_str(&body)
            .map_err(|e| Status::internal(format!("decode list_people: {e}")))?;
        let people: Vec<PersonEntry> = rows
            .iter()
            .map(|p| PersonEntry {
                email: json_str(p, "email"),
                role: json_str(p, "role"),
                status: json_str(p, "status"),
                claimed: p.get("claimed").and_then(|v| v.as_bool()).unwrap_or(false),
                // Absent (a cloud that predates the column) or null decodes as empty.
                person_node_id: json_str(p, "person_node_id"),
            })
            .collect();
        // Keep the last good read (best effort; the answer does not depend on it).
        let cached: Vec<PersonRow> = people
            .iter()
            .map(|p| PersonRow {
                email: p.email.clone(),
                role: p.role.clone(),
                status: p.status.clone(),
                claimed: p.claimed,
                person_node_id: p.person_node_id.clone(),
            })
            .collect();
        self.cache_read(
            account.as_deref(),
            &db_id,
            &schema,
            move |root, user, db, schema, who| {
                membership_read_cache::record_people(
                    root,
                    user,
                    db,
                    schema,
                    who,
                    cached,
                    Utc::now(),
                )
            },
        )
        .await;
        Ok(Response::new(ListPeopleResponse { people }))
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

    async fn list_workspaces(
        &self,
        _req: Request<ListWorkspacesRequest>,
    ) -> Result<Response<ListWorkspacesResponse>, Status> {
        // Discovery-driven sign-in: enumerate the caller's workspaces and return the
        // 0/1/N selection hint. Requires a live session token: the discovery
        // function keys on auth.uid(). A fetch failure is UNAVAILABLE (transient, or
        // the function is not deployed on this deployment yet), never a crash.
        use crate::pb::list_workspaces_response::Selection;
        let Some(token) = self.token_store.current().await else {
            return Err(Status::unauthenticated("no session token — sign in first"));
        };
        let http = nodespace_sync::device_registry::workspace_client_builder()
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

        // Which local database carries each workspace (the registry mirror of the
        // binding) and which of them is the active one: the account card switches to
        // a workspace by activating its database.
        let active_db = self.active_or_default_db_id().await;
        let local: std::collections::HashMap<String, String> = self
            .manager
            .list()
            .await
            .databases
            .into_iter()
            .filter_map(|l| {
                crate::sync_settings::registry_bound_schema(&l.entry.extensions)
                    .map(|schema| (schema.to_string(), l.entry.id.to_string()))
            })
            .collect();
        let with_local = |m: &TenantMembership| {
            let mut info = workspace_to_info(m);
            if let Some(db) = local.get(&info.tenant_schema) {
                info.active = *db == active_db;
                info.database_id = db.clone();
            }
            info
        };
        let infos: Vec<WorkspaceInfo> = memberships.iter().map(with_local).collect();
        let (selection, auto_selected) = match select_tenant(&memberships) {
            TenantSelection::NoWorkspace => (Selection::NoWorkspace, None),
            TenantSelection::AutoSelect(t) => (Selection::AutoSelect, Some(with_local(&t))),
            TenantSelection::Picker(_) => (Selection::Picker, None),
        };
        Ok(Response::new(ListWorkspacesResponse {
            workspaces: infos,
            selection: selection as i32,
            auto_selected,
        }))
    }

    async fn confirm_bind(
        &self,
        req: Request<ConfirmBindRequest>,
    ) -> Result<Response<ConfirmBindResponse>, Status> {
        let choice = match crate::pb::BindChoice::try_from(req.into_inner().choice) {
            Ok(crate::pb::BindChoice::UseCurrent) => BindChoice::UseCurrent,
            Ok(crate::pb::BindChoice::StartFresh) => BindChoice::StartFresh,
            _ => {
                return Err(Status::invalid_argument(
                    "choice must be USE_CURRENT or START_FRESH",
                ))
            }
        };
        let Some(pending) = self.bind_choice.take().await else {
            return Err(Status::failed_precondition(
                "no sign-in is waiting for a choice of database",
            ));
        };
        let status_tx = self.status_tx.clone();
        let gate = self.bind_choice.clone();
        let again = pending.duplicate();
        // The bind runs in its own task: the app abandons a call at its deadline, which
        // drops this handler, and a bind must not stop half way.
        let done = tokio::spawn(async move {
            let result = pending
                .task
                .complete_with(pending.outcome, Some(choice))
                .await;
            // An answer refused before anything changed puts the sign-in back, so the
            // person can answer again.
            if let Err(e) = &result {
                if e.downcast_ref::<NothingChanged>().is_some() {
                    gate.park(again, status_tx).await;
                }
            }
            result
        })
        .await
        .map_err(|e| Status::internal(format!("bind task ended: {e}")))?;
        match done {
            Ok(Completion::Bound(_)) => {
                info!(?choice, "ConfirmBind: the workspace is bound");
                Ok(Response::new(ConfirmBindResponse {}))
            }
            Ok(Completion::NeedsChoice { .. }) => Err(Status::internal(
                "the bind asked again after the choice was given",
            )),
            Err(e) => Err(Status::failed_precondition(format!("{e:#}"))),
        }
    }

    async fn confirm_first_sync(
        &self,
        req: Request<ConfirmFirstSyncRequest>,
    ) -> Result<Response<ConfirmFirstSyncResponse>, Status> {
        // Serialises with `activate` / `SignOut`, like every other session start.
        let _transition = self.transition_lock.lock().await;
        let details = req.into_inner().owner_details;
        match self.first_sync.confirm(details.as_ref()).await {
            Ok(()) => {
                info!("ConfirmFirstSync: the first sync was confirmed, sync is starting");
                Ok(Response::new(ConfirmFirstSyncResponse {}))
            }
            Err(ConfirmError::NothingPending) => Err(Status::failed_precondition(
                "no first sync is waiting for confirmation",
            )),
            Err(ConfirmError::SessionEnded) => Err(Status::failed_precondition(
                "the session ended before the first sync was confirmed; sign in again",
            )),
            Err(ConfirmError::DetailsRequired(why)) => Err(Status::invalid_argument(why)),
            Err(ConfirmError::Failed(e)) => {
                Err(Status::internal(format!("confirm first sync: {e}")))
            }
        }
    }

    async fn sign_out(
        &self,
        _req: Request<SignOutRequest>,
    ) -> Result<Response<SignOutResponse>, Status> {
        // Wipe the persisted refresh token from EVERY tenant-scoped OS keychain this
        // daemon could have written one to, so neither a restart nor a database
        // switch can silently resume this session (S6).
        //
        // The wipe runs in its own task: the app abandons the call at its deadline,
        // which drops this handler future, and a long wait on the transition lock
        // (a sign-in finishing) must not take the local wipe down with it.
        let svc = self.clone();
        let wipe = tokio::spawn(async move { svc.do_sign_out().await });
        if let Err(e) = wipe.await {
            error!(error = %e, "SignOut: the sign-out task failed");
            return Err(Status::internal("sign-out did not complete"));
        }
        Ok(Response::new(SignOutResponse {}))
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
            Err(e) => Err(activate_error_status(&e)),
        }
    }

    async fn bind_tenant(
        &self,
        req: Request<BindTenantRequest>,
    ) -> Result<Response<BindTenantResponse>, Status> {
        let BindTenantRequest {
            tenant_schema,
            person_node_id,
        } = req.into_inner();
        self.bind_workspace_rpc(tenant_schema, person_node_id).await
    }
}

impl CloudSyncSvc {
    /// `BindTenant`: unbind the ACTIVE database (an empty schema). Binding a workspace
    /// happens only through the sign-in (ADR-106): a bind here would take a database the
    /// person already has, with its content, into the workspace.
    async fn bind_workspace_rpc(
        &self,
        tenant_schema: String,
        _person_node_id: String,
    ) -> Result<Response<BindTenantResponse>, Status> {
        if !tenant_schema.is_empty() {
            return Err(Status::failed_precondition(
                "A workspace is bound through sign-in. Nothing was changed.",
            ));
        }
        let _transition = self.transition_lock.lock().await;
        // A sign-in waiting for the person's choice ends with the unbind.
        self.bind_choice.clear().await;
        let db_id = self.active_or_default_db_id().await;
        self.unbind_locked(&db_id).await.map_err(|e| {
            let msg = format!("{e:#}");
            if msg.contains("removal wipe incomplete") {
                Status::failed_precondition(msg)
            } else {
                Status::internal(format!("unbind: {msg}"))
            }
        })?;
        Ok(Response::new(BindTenantResponse::default()))
    }

    /// Test-only: bind the ACTIVE database to `tenant_schema` in place, as `BindTenant`
    /// did before ADR-106, so the tests of the bind mechanics (seeds, consent,
    /// readmission, the first-sync gate) can start from a bound database.
    #[cfg(test)]
    async fn bind_in_place_for_tests(
        &self,
        tenant_schema: String,
        person_node_id: String,
    ) -> Result<Response<BindTenantResponse>, Status> {
        let _transition = self.transition_lock.lock().await;
        let db_id = self.active_or_default_db_id().await;
        if tenant_schema.is_empty() {
            self.unbind_locked(&db_id).await.map_err(|e| {
                let msg = format!("{e:#}");
                if msg.contains("removal wipe incomplete") {
                    Status::failed_precondition(msg)
                } else {
                    Status::internal(format!("unbind: {msg}"))
                }
            })?;
            return Ok(Response::new(BindTenantResponse::default()));
        }
        let Some(token) = self.token_store.current().await else {
            return Err(Status::unauthenticated("no session token — sign in first"));
        };
        let id = self
            .manager
            .resolve_database_id(Some(db_id.as_str()))
            .await
            .map_err(|e| Status::not_found(format!("unknown database {db_id}: {e:#}")))?;
        let ns = self
            .manager
            .get_or_open(&id)
            .await
            .map_err(|e| Status::internal(format!("open database {db_id}: {e:#}")))?
            .node_service_grpc
            .node_service();
        let sync_state = self
            .sync_state_for(&db_id)
            .await
            .map_err(|e| Status::internal(format!("sync state: {e:#}")))?;
        let (bound_schema, _) = crate::sync_settings::get_bound_tenant(&ns)
            .await
            .map_err(|e| Status::internal(format!("read binding: {e}")))?
            .unwrap_or_default();
        if !bound_schema.is_empty() && bound_schema != tenant_schema {
            return Err(Status::failed_precondition(format!(
                "This database is bound to workspace {bound_schema}, not {tenant_schema}. \
                 Nothing was changed."
            )));
        }
        let journal = super::apply::journal_for_user(
            &self.state_root,
            &self.config.user_id,
            &self.conflict_tx,
        );
        let ctx = BindContext {
            manager: &self.manager,
            db_id: &db_id,
            ns: &ns,
            sync_state: &sync_state,
            journal: &journal,
            base_url: &self.config.base_url,
            anon_key: &self.config.anon_key,
            fresh_database: false,
        };
        let hint = (!person_node_id.is_empty()).then_some(person_node_id.as_str());
        let result = match bind_workspace(&ctx, &token.access_token, &tenant_schema, hint).await {
            Ok(r) => r,
            Err(e) => {
                self.first_sync.clear().await;
                self.session_registrar()
                    .begin_local_only(db_id.clone())
                    .await;
                return Err(Status::failed_precondition(format!(
                    "bind {tenant_schema}: {e:#}"
                )));
            }
        };
        match result {
            BindResult::Failed { outcome, text } => {
                self.first_sync.clear().await;
                self.session_registrar()
                    .begin_local_only(db_id.clone())
                    .await;
                Ok(Response::new(BindTenantResponse {
                    outcome: outcome.to_pb() as i32,
                    message: text.to_string(),
                    ..Default::default()
                }))
            }
            BindResult::Bound(bound) => {
                let child = self
                    .session_registrar()
                    .begin(db_id.clone(), tenant_schema.clone())
                    .await;
                let user_email = self.user_email_tx.borrow().clone();
                let handles = self
                    .handles_for(sync_state, tenant_schema.clone())
                    .following(self.manager.clone(), &db_id);
                handles.persist_session(&self.config.user_id).await;
                let config = SyncConfig {
                    schema: tenant_schema.clone(),
                    collection: String::new(),
                    ..self.config.clone()
                };
                self.first_sync
                    .start_or_await(Launch {
                        handles,
                        node_service: ns,
                        config,
                        child,
                        user_email,
                    })
                    .await;
                Ok(Response::new(BindTenantResponse {
                    outcome: bound.outcome.to_pb() as i32,
                    message: String::new(),
                    tenant_schema,
                    person_node_id: bound.person_node_id,
                }))
            }
        }
    }

    /// The live sync state of `db_id`: the daemon's own handle for the boot database
    /// (the orchestrator and every other writer share that one instance, so the bind
    /// record must go through it), the database's one live instance otherwise.
    async fn sync_state_for(
        &self,
        db_id: &str,
    ) -> anyhow::Result<Arc<tokio::sync::Mutex<nodespace_sync::state::SyncStateManager>>> {
        self.sync_state_of(db_id).await
    }

    /// Unbind `db_id` (the database goes local-only) and forget what its bind
    /// recorded. Assumes the transition lock is held.
    async fn unbind_locked(&self, db_id: &str) -> anyhow::Result<()> {
        let sync_state = self.sync_state_for(db_id).await?;
        let journal = super::apply::journal_for_user(
            &self.state_root,
            &self.config.user_id,
            &self.conflict_tx,
        );
        // The unbind resets the synced-state map, which would turn the leftovers of an
        // unfinished removal wipe into ordinary local notes that no later removal
        // could select. Finish that wipe first, or refuse the unbind.
        if let Ok(id) = self.manager.resolve_database_id(Some(db_id)).await {
            let ns = self
                .manager
                .get_or_open(&id)
                .await?
                .node_service_grpc
                .node_service();
            super::status::complete_pending_wipe(&ns, &sync_state, &journal).await?;
        }
        let ns = super::write_tenant_binding(&self.manager, db_id, "", "", false).await?;
        // Cancel the database's live session BEFORE writing `local`: a session still starting
        // writes `connected` only while its token is live, under the lock `set_auth_status`
        // takes, so `local` is always the last word.
        if let Some(session) = self.active.lock().await.as_ref() {
            if session.db_id == db_id {
                if let Some(c) = &session.cancel {
                    c.cancel();
                }
            }
        }
        crate::sync_settings::set_auth_status(&ns, crate::sync_settings::AUTH_LOCAL).await?;
        // A seeded person archived ahead of an adoption that never ran is the
        // database's own person again once it is local-only.
        super::seed_adoption::restore_unadopted_seed(&ns, &sync_state).await;
        {
            let mut st = sync_state.lock().await;
            st.clear_bind_record();
            // Also ends the removed or suspended state, the kept person and account,
            // and the synced-state map of the workspace being left.
            st.clear_workspace_binding();
            st.save()?;
            // The held removals of the workspace being left went with its synced-state map,
            // so nothing waits on the protection of their journaled text any more.
            st.release_dropped_held_removals(&journal);
        }
        // What the workspace being left queued (other people's addresses among it) and the
        // people lists cached from it go with it.
        self.discard_membership_data(db_id).await;
        self.activate_locked(db_id.to_string()).await?;
        Ok(())
    }

    /// Drop the queued membership changes and the cached people lists of database `db_id`
    /// (unbind, a deleted database). A failure is logged, without any address, and does not
    /// stop what the caller is doing: the data is a courtesy copy, never the authority.
    pub(super) async fn discard_membership_data(&self, db_id: &str) {
        if let Err(e) = self.membership_queue.discard_database(db_id).await {
            warn!(error = %e, "could not discard the queued membership changes of a database");
        }
        let (root, db) = (
            self.state_root.clone(),
            nodespace_sync::private_file::safe_key(db_id),
        );
        match tokio::task::spawn_blocking(move || {
            membership_read_cache::discard_database(&root, &db)
        })
        .await
        {
            Ok(Ok(_)) => {}
            Ok(Err(e)) => {
                warn!(error = %e, "could not discard the cached people lists of a database")
            }
            Err(e) => warn!(error = %e, "discarding the cached people lists failed"),
        }
    }
}

/// The status for a browser sign-in that did not finish (closed browser, timeout,
/// network). The text is for display; the app acts on the reason.
fn pkce_failed_event(e: &anyhow::Error) -> SyncStatusEvent {
    SyncStatusEvent {
        state: PbState::Error as i32,
        detail: format!("PKCE failed: {e}"),
        reason: PbReason::SignInFailed as i32,
        ..Default::default()
    }
}

/// The status for a browser sign-in the workspace refused (removed, or no workspace
/// for the address): the reason the app acts on and the message it shows, the same
/// one the browser page shows.
fn signin_refused_event(refused: &SigninRefused) -> SyncStatusEvent {
    let reason = match refused.reason {
        RefusalReason::Removed => PbReason::SignInRemoved,
        RefusalReason::NoWorkspace => PbReason::SignInNoWorkspace,
    };
    SyncStatusEvent {
        state: PbState::Error as i32,
        detail: refused.message(),
        reason: reason as i32,
        ..Default::default()
    }
}

/// The status a browser step that ended with `e` reports.
fn browser_step_failed_event(e: &anyhow::Error) -> SyncStatusEvent {
    match e.downcast_ref::<SigninRefused>() {
        // `refused` is logged without the address it carries.
        Some(refused) => {
            info!(reason = ?refused.reason, "sign-in refused in the browser; nothing was changed");
            signin_refused_event(refused)
        }
        None => {
            error!(error = %e, "PKCE failed");
            pkce_failed_event(e)
        }
    }
}

/// One browser sign-in attempt, resolved up front by
/// [`CloudSyncSvc::begin_signin`] and run in the background.
///
/// The daemon has ONE sign-in path: the Worker's PKCE flow on the host from
/// `NODESPACED_SYNC_HOST`. The workspace is chosen in the browser; the `/token`
/// response names it and [`SigninTask::complete`] binds that workspace and no other.
#[derive(Clone)]
pub(crate) struct SigninTask {
    manager: Arc<nodespace_daemon::DatabaseManager>,
    status_tx: tokio::sync::watch::Sender<SyncStatusEvent>,
    registrar: super::SessionRegistrar,
    handles: super::OrchestratorHandles,
    db_id: String,
    config: super::SyncConfig,
    worker_url: String,
    /// The service-wide transition lock and active-session slot: completing a
    /// sign-in binds a database and starts a session, so it serializes with
    /// `activate` / `SignOut` and re-checks its target under the lock.
    transition_lock: Arc<tokio::sync::Mutex<()>>,
    active: Arc<tokio::sync::Mutex<Option<super::ActiveSession>>>,
    default_db_id: String,
    /// The one live sync state of each database, which a retargeted sign-in must use.
    states: Arc<super::SyncStates>,
    /// Where a freshly bound database waits for the person's first-sync
    /// confirmation instead of starting to sync.
    first_sync: FirstSyncGate,
    /// Where a sign-in that needs the person's choice of database waits for `ConfirmBind`.
    bind_choice: BindChoiceGate,
    /// The slot `CancelSignIn` takes this attempt out of, and this attempt's id in it.
    signin: super::signin_cancel::SigninSlot,
    attempt_id: String,
    /// The status the daemon reported before this attempt began, which a sign-in that ends
    /// at the bind choice without binding goes back to. Unknown for a task not started by `run`.
    prior: Option<SyncStatusEvent>,
    /// The attempt epoch this sign-in began in (`BindChoiceGate::begin_attempt`).
    epoch: u64,
    /// Fired by `CancelSignIn` (or a newer attempt): ends the browser step and
    /// drops the loopback listener.
    cancel: tokio_util::sync::CancellationToken,
}

/// The workspace schema a database is bound to ("" when unbound), from the result
/// of reading the binding. A failed read is an error, never "unbound".
fn current_bound_schema(
    read: Result<Option<(String, String)>, nodespace_core::NodeServiceError>,
) -> anyhow::Result<String> {
    Ok(read?.map(|(schema, _)| schema).unwrap_or_default())
}

/// The gRPC status for a failed activation. The message carries the whole
/// context chain (`{e:#}`), not just the outermost context, so the app shows the
/// underlying reason instead of only "activate: open database X".
fn activate_error_status(e: &anyhow::Error) -> Status {
    // `unknown database` is looked for in the whole chain, not only the outermost
    // context, so it still maps to NOT_FOUND when a later wrapper is added above it.
    let msg = format!("{e:#}");
    if msg.contains("unknown database") {
        Status::not_found(msg)
    } else {
        Status::internal(format!("activate database: {msg}"))
    }
}

/// A database this sign-in created, so a failed bind can take it away again. It is empty
/// by construction (nothing but core's seed was ever written to it).
struct CreatedDatabase {
    id: String,
    path: std::path::PathBuf,
}

/// A bind answer refused before anything changed (a refused choice, a discovery failure, a
/// target that moved): the sign-in stays parked so the person can answer again.
#[derive(Debug)]
pub(crate) struct NothingChanged(String);

impl std::fmt::Display for NothingChanged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for NothingChanged {}

/// How far a sign-in got.
pub(crate) enum Completion {
    /// The workspace is bound and its session is running or waiting for the first-sync confirmation.
    Bound(String),
    /// The person has to choose first; nothing was created, bound or pushed.
    NeedsChoice {
        task: Box<SigninTask>,
        outcome: crate::auth::pkce::PkceOutcome,
        prompt: BindChoicePrompt,
    },
}

impl SigninTask {
    /// Drive the whole attempt: browser, code exchange, bind, sync. `open` shows
    /// the sign-in page (the system browser, or a test's stand-in).
    ///
    /// The browser step can be cancelled; the bind after it cannot. The attempt
    /// takes itself out of the slot when the browser step ends, and an attempt
    /// that finds it was cancelled meanwhile drops whatever the step produced.
    async fn run<F>(mut self, user_hint: String, open: F)
    where
        F: FnOnce(&str) -> anyhow::Result<()>,
    {
        let pkce = Pkce {
            worker_url: self.worker_url.clone(),
            user_hint,
            timeout: Duration::from_secs(300),
        };
        let browser = tokio::select! {
            biased;
            _ = self.cancel.cancelled() => None,
            result = pkce.run_with(open) => Some(result),
        };
        let prior = self.signin.finish_with_prior(&self.attempt_id).await;
        let live = prior.is_some();
        self.prior = prior;
        match browser {
            Some(result) if live => match result {
                Ok(outcome) => {
                    if let Err(e) = self.complete(outcome).await {
                        error!(error = %e, "sign-in could not be completed");
                    }
                }
                Err(e) => {
                    let _ = self.status_tx.send(browser_step_failed_event(&e));
                }
            },
            _ => info!(attempt = %self.attempt_id, "sign-in cancelled; nothing was changed"),
        }
    }

    /// The registered database, other than the one this sign-in started on, whose registry
    /// mirror says it is bound to `workspace`.
    async fn database_bound_to(&self, workspace: &str) -> Option<String> {
        self.manager
            .list()
            .await
            .databases
            .into_iter()
            .find(|l| {
                l.entry.id.as_str() != self.db_id
                    && crate::sync_settings::registry_bound_schema(&l.entry.extensions)
                        == Some(workspace)
            })
            .map(|l| l.entry.id.to_string())
    }

    /// The name the registry gives the database this sign-in started on.
    async fn current_database_name(&self) -> String {
        self.manager
            .list()
            .await
            .databases
            .into_iter()
            .find(|l| l.entry.id.as_str() == self.db_id)
            .map(|l| l.entry.name)
            .unwrap_or_default()
    }

    /// Create and register a new empty database for `workspace`, next to the database
    /// this sign-in started on.
    async fn create_empty_database(&self, workspace: &str) -> anyhow::Result<CreatedDatabase> {
        let current = self
            .manager
            .list()
            .await
            .databases
            .into_iter()
            .find(|l| l.entry.id.as_str() == self.db_id)
            .map(|l| l.entry.path)
            .ok_or_else(|| anyhow!("no registry entry for database {}", self.db_id))?;
        let dir = current
            .parent()
            .ok_or_else(|| anyhow!("database path {} has no directory", current.display()))?;
        let path = dir.join(format!("{workspace}-{}.db", uuid::Uuid::new_v4().simple()));
        let entry = self
            .manager
            .create(workspace.to_string(), Some(path))
            .await?;
        Ok(CreatedDatabase {
            id: entry.id.to_string(),
            path: entry.path,
        })
    }

    /// Open the registered database `id` as this sign-in's target: its node service
    /// and its own sync state (the boot database's live instance for the boot database).
    async fn retarget(
        &mut self,
        id: &str,
    ) -> anyhow::Result<(String, Arc<nodespace_core::NodeService>)> {
        let typed = self.manager.resolve_database_id(Some(id)).await?;
        let ns = self
            .manager
            .get_or_open(&typed)
            .await?
            .node_service_grpc
            .node_service();
        let db_file = self
            .manager
            .list()
            .await
            .databases
            .into_iter()
            .find(|l| l.entry.id.as_str() == id)
            .map(|l| l.entry.path)
            .ok_or_else(|| anyhow!("no registry entry for database {id}"))?;
        let sync_state = self.states.get(id, &db_file).await?;
        self.handles.sync_state = sync_state;
        Ok((id.to_string(), ns))
    }

    /// Give the database `id` the name `base`, made unique among the other registered
    /// databases. Only the registry's label changes, never the database itself.
    async fn name_database(&self, id: &str, base: &str) -> anyhow::Result<()> {
        let taken: Vec<String> = self
            .manager
            .list()
            .await
            .databases
            .into_iter()
            .filter(|l| l.entry.id.as_str() != id)
            .map(|l| l.entry.name)
            .collect();
        let typed = self.manager.resolve_database_id(Some(id)).await?;
        self.manager
            .rename(
                &typed,
                super::bind_choice::unique_database_name(base, &taken),
            )
            .await
    }

    /// Take away a database this sign-in created and the bind never completed on: its
    /// registry entry, its files and its sync-state file. It holds nothing but core's
    /// seed, and no session ever ran on it.
    async fn discard_created(&self, created: Option<CreatedDatabase>) {
        let Some(created) = created else { return };
        match self
            .manager
            .resolve_database_id(Some(created.id.as_str()))
            .await
        {
            Ok(id) => {
                if let Err(e) = self.manager.remove(&id).await {
                    // The registry entry stays, so its files stay with it: deleting them
                    // would leave an entry the next open turns into a fresh empty database.
                    error!(
                        error = %e,
                        database = %created.id,
                        path = %created.path.display(),
                        "sign-in: could not unregister the discarded empty database; it and its files are left in place"
                    );
                    return;
                }
            }
            Err(e) => {
                warn!(error = %e, database = %created.id, "sign-in: the discarded database is not registered");
            }
        }
        self.states.evict(created.id.as_str()).await;
        let mut files = vec![created.path.clone()];
        for suffix in ["-wal", "-shm"] {
            let mut f = created.path.as_os_str().to_owned();
            f.push(suffix);
            files.push(f.into());
        }
        super::remove_sync_state_files(&self.handles.state_root, &self.config.user_id, &created.id)
            .await;
        for f in files {
            if let Err(e) = tokio::fs::remove_file(&f).await {
                if e.kind() != std::io::ErrorKind::NotFound {
                    warn!(error = %e, path = %f.display(), "sign-in: could not remove a discarded database file");
                }
            }
        }
    }

    /// The database is unbound again: end any live session on it and drop a parked
    /// first sync, so nothing keeps syncing to a workspace it is no longer bound to.
    async fn stop_session_after_failed_bind(&self) {
        self.first_sync.clear().await;
        self.registrar.begin_local_only(self.db_id.clone()).await;
    }

    /// Bind the workspace the token response names, keep the session and ask for
    /// the first-sync confirmation where the bind publishes local content. Returns the
    /// bound workspace; a sign-in that needs the person's choice of database parks
    /// instead (see [`Self::complete_with`]) and also returns its workspace.
    pub(crate) async fn complete(
        self,
        outcome: crate::auth::pkce::PkceOutcome,
    ) -> anyhow::Result<String> {
        let workspace = outcome.workspace.clone();
        match self.complete_with(outcome, None).await? {
            Completion::Bound(workspace) => Ok(workspace),
            Completion::NeedsChoice {
                task,
                outcome,
                prompt,
            } => {
                let gate = task.bind_choice.clone();
                let status_tx = task.status_tx.clone();
                let epoch = task.epoch;
                let prior = task.prior.clone().unwrap_or_else(|| SyncStatusEvent {
                    state: PbState::Disconnected as i32,
                    ..Default::default()
                });
                let question = SyncStatusEvent {
                    state: PbState::AwaitingBindChoice as i32,
                    detail: format!("Choose how to bind {}", prompt.workspace_name),
                    bind_choice: Some(prompt),
                    ..Default::default()
                };
                // Parked only while no newer attempt began and the wait was not ended; the
                // question is announced with it.
                if gate
                    .park(
                        Pending::new(*task, outcome, prior, question, epoch),
                        status_tx,
                    )
                    .await
                {
                    info!(
                        "sign-in: waiting for the person's choice of database; nothing is created or bound"
                    );
                } else {
                    info!("sign-in: a newer attempt or a cancel ended this one before its choice was asked");
                }
                Ok(workspace)
            }
        }
    }

    /// The body of [`Self::complete`], with the person's answer to the bind choice when
    /// they have given one (ADR-106).
    ///
    /// - The database is chosen first (`decide`): the one already bound to the workspace,
    ///   or a new empty one. The daemon never binds an unbound database as it is, except
    ///   by the owner's explicit choice at the workspace's first bind, and never rebinds
    ///   a database behind the person's back. Without an answer a sign-in that would
    ///   create or choose a database stops before anything is created and returns
    ///   [`Completion::NeedsChoice`].
    /// - The person's earlier database is set aside: it stays registered and unbound,
    ///   and this code never writes to it.
    /// - The bind itself (`bind.rs`): discovery with the person's own session, the
    ///   local bind (no landing collection), then `bind_identity`. A failing
    ///   outcome unbinds again, stores nothing and shows its exact text.
    /// - Binding does not opt a database that holds local content into pushing: its
    ///   session waits for `ConfirmFirstSync`. A database this sign-in created holds
    ///   nothing to confirm.
    /// - The refresh token is persisted to the keychain item of that workspace
    ///   (`nodespace.<tenant schema>`), the access token stays in memory.
    pub(crate) async fn complete_with(
        mut self,
        outcome: crate::auth::pkce::PkceOutcome,
        choice: Option<BindChoice>,
    ) -> anyhow::Result<Completion> {
        let workspace = outcome.workspace.clone();
        // The browser wait can last minutes; everything below acts on the state as
        // it is NOW, under the same lock `activate` and `SignOut` hold.
        let transition_lock = self.transition_lock.clone();
        let _transition = transition_lock.lock().await;
        let refuse = |status_tx: &tokio::sync::watch::Sender<SyncStatusEvent>,
                      msg: String,
                      reason: PbReason| {
            let _ = status_tx.send(SyncStatusEvent {
                state: PbState::Error as i32,
                detail: msg.clone(),
                reason: reason as i32,
                ..Default::default()
            });
            anyhow!(msg)
        };
        // A refusal before anything changed. Asked with an answer in hand (`ConfirmBind`), it
        // is only returned: the sign-in is put back and the status stays at the question.
        // Otherwise it is shown like any refusal, on the live session when there is one.
        let user_email_now = self.handles.user_email_tx.borrow().clone();
        let unchanged = |status_tx: &tokio::sync::watch::Sender<SyncStatusEvent>,
                         msg: String,
                         with_session: bool| {
            if choice.is_some() {
                return anyhow::Error::new(NothingChanged(msg));
            }
            let _ = status_tx.send(SyncStatusEvent {
                state: PbState::Error as i32,
                detail: msg.clone(),
                user_email: if with_session {
                    user_email_now.clone()
                } else {
                    String::new()
                },
                ..Default::default()
            });
            anyhow!(msg)
        };

        // The target must still be the database this attempt started on.
        let still_target = match self.active.lock().await.as_ref() {
            Some(a) => a.db_id == self.db_id,
            None => self.db_id == self.default_db_id,
        };
        if !still_target {
            return Err(unchanged(
                &self.status_tx,
                "The active database changed while the browser sign-in was open. \
                 Nothing was changed; sign in again."
                    .into(),
                false,
            ));
        }
        // Re-read the binding from the database itself, never from a snapshot.
        let db_ns = match async {
            let id = self
                .manager
                .resolve_database_id(Some(self.db_id.as_str()))
                .await?;
            anyhow::Ok(
                self.manager
                    .get_or_open(&id)
                    .await?
                    .node_service_grpc
                    .node_service(),
            )
        }
        .await
        {
            Ok(ns) => ns,
            Err(e) => {
                return Err(unchanged(
                    &self.status_tx,
                    format!("Could not open the database: {e:#}"),
                    false,
                ))
            }
        };
        // A failed read refuses the sign-in: treating it as "unbound" would let the
        // sign-in bind a database that is bound to another workspace.
        let cur_schema =
            match current_bound_schema(crate::sync_settings::get_bound_tenant(&db_ns).await) {
                Ok(schema) => schema,
                Err(e) => {
                    return Err(unchanged(
                        &self.status_tx,
                        format!("Could not read the database's workspace binding: {e:#}"),
                        false,
                    ))
                }
            };

        // Which database this sign-in binds (ADR-106): the one already bound to the
        // workspace on this device (a tenant binds to at most one local database per
        // machine), or a new empty one. Discovery says whether this is the owner's first
        // bind, the only bind that may publish a local database.
        let existing = self.database_bound_to(&workspace).await;
        let kind = match discover_workspace_kind(
            &self.config.base_url,
            &self.config.anon_key,
            &outcome.jwt,
            &workspace,
        )
        .await
        {
            Ok(kind) => kind,
            Err(e) => {
                // Nothing was changed. Only a sign-in that started on an unbound database
                // has no live session to leave alone.
                if choice.is_none() && cur_schema.is_empty() {
                    self.stop_session_after_failed_bind().await;
                }
                return Err(unchanged(
                    &self.status_tx,
                    format!("Could not bind workspace {workspace}: {e:#}"),
                    !cur_schema.is_empty(),
                ));
            }
        };
        let step = match decide(
            &cur_schema,
            &workspace,
            existing,
            kind.owner_first_bind,
            choice,
        ) {
            Ok(step) => step,
            Err(msg) => {
                return Err(unchanged(&self.status_tx, msg.to_string(), false));
            }
        };
        let target = match step {
            Step::Go(target) => target,
            Step::Ask { owner_first_bind } => {
                let prompt = BindChoicePrompt {
                    workspace_name: kind.workspace_name.clone(),
                    owner_first_bind,
                    current_database_name: self.current_database_name().await,
                };
                return Ok(Completion::NeedsChoice {
                    task: Box::new(self),
                    outcome,
                    prompt,
                });
            }
        };
        let mut db_ns = db_ns;
        let mut created: Option<CreatedDatabase> = None;
        let mut outgoing: Option<(String, Arc<nodespace_core::NodeService>)> = None;
        if target != SigninTarget::Current {
            let next = match &target {
                SigninTarget::Existing(id) => Ok(id.clone()),
                _ => match self.create_empty_database(&workspace).await {
                    Ok(new) => {
                        let id = new.id.clone();
                        created = Some(new);
                        Ok(id)
                    }
                    Err(e) => Err(e),
                },
            };
            let switched = match next {
                Ok(id) => self.retarget(id.as_str()).await,
                Err(e) => Err(e),
            };
            match switched {
                Ok((id, ns)) => {
                    outgoing = Some((std::mem::replace(&mut self.db_id, id), db_ns));
                    db_ns = ns;
                }
                Err(e) => {
                    self.discard_created(created.take()).await;
                    return Err(refuse(
                        &self.status_tx,
                        format!("Could not open the database for workspace {workspace}: {e:#}"),
                        PbReason::Unspecified,
                    ));
                }
            }
        }

        // Discovery, the local bind and `bind_identity`, in that order. Nothing is
        // stored until the bind succeeds, and nothing is pushed by it.
        let bind = {
            let journal = super::apply::journal_for_user(
                &self.handles.state_root,
                &self.config.user_id,
                &self.handles.conflict_tx,
            );
            let ctx = BindContext {
                manager: &self.manager,
                db_id: &self.db_id,
                ns: &db_ns,
                sync_state: &self.handles.sync_state,
                journal: &journal,
                base_url: &self.config.base_url,
                anon_key: &self.config.anon_key,
                fresh_database: created.is_some(),
            };
            bind_workspace(&ctx, &outcome.jwt, &workspace, None).await
        };
        let bound = match bind {
            Ok(BindResult::Bound(bound)) => bound,
            failed => {
                let (msg, reason) = match failed {
                    Ok(BindResult::Failed { outcome, text }) => {
                        (text.to_string(), outcome.status_reason())
                    }
                    Err(e) => (
                        format!("Could not bind workspace {workspace}: {e:#}"),
                        PbReason::Unspecified,
                    ),
                    Ok(BindResult::Bound(_)) => unreachable!("handled above"),
                };
                // A new database is taken away again; the database the sign-in came
                // from keeps running as it was. Only a sign-in that stayed on its own
                // database ends that database's session.
                self.discard_created(created.take()).await;
                if outgoing.is_none() {
                    self.stop_session_after_failed_bind().await;
                } else if cur_schema.is_empty() {
                    // The sign-in started on an unbound database: no session runs anywhere,
                    // and that database was not touched.
                    self.first_sync.clear().await;
                } else {
                    // The first workspace keeps syncing: the failure is reported on its
                    // signed-in session, not as a signed-out sign-in.
                    let _ = self.status_tx.send(SyncStatusEvent {
                        state: PbState::Error as i32,
                        detail: msg.clone(),
                        reason: reason as i32,
                        user_email: self.handles.user_email_tx.borrow().clone(),
                        ..Default::default()
                    });
                    return Err(anyhow!(msg));
                }
                return Err(refuse(&self.status_tx, msg, reason));
            }
        };
        if let Some((_, old_ns)) = &outgoing {
            // The session moves to another database: the outgoing one leaves the
            // connected state, any first sync waiting on it is dropped, and its live
            // session is cancelled BEFORE the new token lands, so it cannot persist it.
            self.first_sync.clear().await;
            self.registrar.begin_local_only(self.db_id.clone()).await;
            // Only a database that was bound had a session to leave. An unbound one is set
            // aside as it is: nothing is written to it.
            if !cur_schema.is_empty() {
                if let Err(e) =
                    crate::sync_settings::set_auth_status(old_ns, crate::sync_settings::AUTH_LOCAL)
                        .await
                {
                    warn!(error = %e, "sign-in: reflecting auth_status=local on the outgoing database failed");
                }
            } else if let Some((old_id, _)) = &outgoing {
                // The set-aside database stays in the Databases list under a readable name
                // of its own (best effort; only its registry label changes).
                let old_name = self
                    .manager
                    .list()
                    .await
                    .databases
                    .into_iter()
                    .find(|l| l.entry.id.as_str() == old_id.as_str())
                    .map(|l| l.entry.name)
                    .unwrap_or_default();
                let label = super::bind_choice::set_aside_name(&old_name);
                if let Err(e) = self.name_database(old_id, &label).await {
                    warn!(error = %e, "sign-in: naming the set-aside database failed");
                }
            }
        }
        if let Some(new) = &created {
            // The workspace's own name, instead of its schema name (best effort).
            if let Err(e) = self.name_database(&new.id, &bound.workspace_name).await {
                warn!(error = %e, "sign-in: naming the new database failed");
            }
        }
        self.config.schema = workspace.clone();
        self.config.collection = String::new();
        self.handles.schema = workspace.clone();

        let user_email = super::identity::jwt_email(&outcome.jwt).unwrap_or_default();
        let expires_in_secs = crate::auth::refresh::sign_in_lifetime_secs(outcome.expires_in);
        self.handles
            .token_store
            .set(TokenEntry {
                access_token: outcome.jwt,
                refresh_token: outcome.refresh_token,
                expires_at: Utc::now() + ChronoDuration::seconds(expires_in_secs),
            })
            .await;
        // Record the session BEFORE persisting it. `begin` is what puts this
        // tenant within sign-out's reach, and `persist_session` is what writes the
        // credential — doing them the other way round would leave a window in
        // which a keychain item exists that nothing has named.
        let child = self
            .registrar
            .begin(self.db_id.clone(), workspace.clone())
            .await;
        // Persist so a daemon restart resumes without re-signing-in.
        self.handles.persist_session(&self.config.user_id).await;
        let _ = self
            .handles
            .auth_state_tx
            .send(crate::auth::AuthState::Authenticated);
        let _ = self.handles.user_email_tx.send(user_email.clone());
        let _ = self.handles.workspace_tx.send(workspace.clone());

        // The first sync needs the person's confirmation: unless this database was
        // already confirmed, the session is held and the status stream asks.
        self.first_sync
            .start_or_await(Launch {
                handles: self.handles.following(self.manager.clone(), &self.db_id),
                node_service: db_ns,
                config: self.config,
                child,
                user_email,
            })
            .await;
        Ok(Completion::Bound(workspace))
    }
}

impl CloudSyncSvc {
    /// Resolve a browser sign-in attempt: refuse it when sync is unavailable
    /// (missing or invalid plist environment) and pick the target database — the
    /// ACTIVE one (ADR-053 single-active sync), not unconditionally the boot one: a
    /// switched database whose session expired must resume on that SAME database.
    pub(crate) async fn begin_signin(&self) -> Result<SigninTask, Status> {
        if let Some(reason) = self.config.unavailable_reason() {
            return Err(Status::failed_precondition(format!(
                "sync is unavailable: {reason}. Databases keep working as local."
            )));
        }
        let worker_url = self
            .config
            .worker_url()
            .map_err(|e| Status::failed_precondition(e.to_string()))?;
        let (db_id, _, config, sync_state) =
            self.interactive_signin_target().await.map_err(|e| {
                error!(error = %e, "InitiateOAuth: could not resolve a sign-in target");
                Status::failed_precondition(e.to_string())
            })?;
        let handles = self.handles_for(sync_state, config.schema.clone());
        Ok(SigninTask {
            manager: self.manager.clone(),
            status_tx: self.status_tx.clone(),
            registrar: self.session_registrar(),
            handles,
            db_id,
            config,
            worker_url,
            transition_lock: self.transition_lock.clone(),
            active: self.active.clone(),
            default_db_id: self.default_db_id.clone(),
            states: self.states.clone(),
            first_sync: self.first_sync.clone(),
            bind_choice: self.bind_choice.clone(),
            signin: self.signin.clone(),
            attempt_id: String::new(),
            prior: None,
            epoch: self.bind_choice.begin_attempt(),
            cancel: tokio_util::sync::CancellationToken::new(),
        })
    }

    /// Resolve a sign-in, record it as the one in progress (a newer attempt
    /// replaces an older one) and run it in the background.
    pub(crate) async fn start_signin<F>(
        &self,
        attempt_id: String,
        user_hint: String,
        open: F,
    ) -> Result<(), Status>
    where
        F: FnOnce(&str) -> anyhow::Result<()> + Send + 'static,
    {
        // A newer attempt replaces a sign-in waiting for the person's choice. The status goes
        // back to what it was before registering, so the new attempt does not take the old
        // question for the status to return to.
        if let Some(prior) = self.bind_choice.clear().await {
            restore_prior(&self.status_tx, prior);
        }
        let mut task = self.begin_signin().await?;
        task.cancel = self.signin.register(&attempt_id, &self.status_tx).await;
        task.attempt_id = attempt_id;
        tokio::spawn(task.run(user_hint, open));
        Ok(())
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
        // A first sync still waiting for confirmation ends with the session, and so does a
        // sign-in waiting for the person's choice of database.
        self.first_sync.clear().await;
        self.bind_choice.clear().await;
        // The access token is captured before the wipe empties the store; the IdP
        // revoke below needs it and runs only after the local state is gone.
        let live = self.token_store.current().await;
        let access_token = live.as_ref().map(|t| t.access_token.clone());
        // Other workspaces' persisted sessions are separate IdP sessions (one per
        // browser sign-in). Their refresh tokens are read now, before the wipe
        // deletes them, so the revoke below can end those sessions as well.
        let other_sessions = self.other_persisted_refresh_tokens(live.as_ref()).await;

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
        // user's next sign-in re-runs the bind step instead of the device staying
        // identified as the previous user.
        // Every database's, not only the boot one's: the bound person is also who core
        // records as the author of each write, and nobody is signed in now.
        self.forget_signed_in_person().await;
        let _ = self.user_email_tx.send(String::new());
        let _ = self.workspace_tx.send(String::new());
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
        // The session is cancelled before `local` is written (see `unbind_locked`).
        if let Some(session) = self.active.lock().await.as_ref() {
            if let Some(c) = &session.cancel {
                c.cancel();
            }
        }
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
        // The email and the status are written again now that the session is cancelled. A
        // session still starting can publish its address, or `SYNCING` in its first
        // catch-up, between the writes above and the cancel; its later writes are dropped
        // (`publish_session_email`, `publish_session_status`), so these are the last word
        // and a signed-out device always ends in AUTH_REQUIRED with no email.
        let _ = self.user_email_tx.send(String::new());
        let _ = self.workspace_tx.send(String::new());
        let _ = self.status_tx.send(SyncStatusEvent {
            state: PbState::AuthRequired as i32,
            detail: "signed out".into(),
            ..Default::default()
        });
        // User-initiated revoke (S-06), AFTER the local wipe: best-effort tell the IdP
        // to invalidate this DEVICE's session (scope `local`: the person's other
        // devices stay signed in, ADR-096 section 7) so a token captured before
        // sign-out (keychain read, memory dump) can't keep minting access JWTs
        // afterward. It runs last because the app gives the whole SignOut call a
        // short deadline and drops the handler future when it passes: a hung IdP must
        // cost only this revoke, never the local wipe. Non-fatal by design. It is the
        // daemon's direct call with its own access token and the anon key: the Worker
        // has no logout route and no Workers KV record is touched.
        self.revoke_sessions_at_idp(access_token, other_sessions)
            .await;
        info!("SignOut: cleared in-memory + persisted session; awaiting re-sign-in");
    }

    /// The refresh tokens persisted for every workspace this daemon can name, except
    /// the one the live session already holds (that session is revoked with its
    /// access token). Read before the wipe; empty when nothing else is stored.
    async fn other_persisted_refresh_tokens(
        &self,
        live: Option<&crate::auth::token::TokenEntry>,
    ) -> Vec<String> {
        let live_refresh = live.and_then(|t| t.refresh_token.as_deref());
        let mut tokens: Vec<String> = Vec::new();
        for schema in self.persisted_session_schemas().await {
            let store = self.secrets.store_for(&schema);
            let Some(saved) = crate::auth::session::load(&*store, &self.config.user_id) else {
                continue;
            };
            if Some(saved.refresh_token.as_str()) == live_refresh
                || tokens.contains(&saved.refresh_token)
            {
                continue;
            }
            tokens.push(saved.refresh_token);
        }
        tokens
    }

    /// Best-effort revoke of this device's live session (by its access token) and of the
    /// sessions behind `refresh_tokens` (each redeemed once at the IdP for an access
    /// token, which then ends that session, scope `local`; the redeemed token is never
    /// stored). All run concurrently under ONE total bound, [`IDP_REVOKE_TOTAL`], so a
    /// slow or hung IdP keeps the SignOut call open for that long at most (the app gives
    /// it a longer deadline) and holds the transition lock no longer. Never an error:
    /// the local wipe is already complete.
    async fn revoke_sessions_at_idp(
        &self,
        access_token: Option<String>,
        refresh_tokens: Vec<String>,
    ) {
        let live = async {
            if let Some(access_token) = access_token {
                self.revoke_session_at_idp(&access_token).await;
            }
        };
        let others = futures::future::join_all(refresh_tokens.iter().map(|refresh_token| async {
            match self.access_token_for_revoke(refresh_token).await {
                Some(access) => self.revoke_session_at_idp(&access).await,
                None => warn!(
                    "SignOut: could not redeem another workspace's session for revoke; \
                     it stays valid at the IdP until it expires"
                ),
            }
        }));
        if tokio::time::timeout(IDP_REVOKE_TOTAL, futures::future::join(live, others))
            .await
            .is_err()
        {
            warn!("SignOut: the IdP revoke did not finish in time; continuing");
        }
    }

    /// An access token for the session `refresh_token` belongs to, from the IdP's
    /// refresh grant; `None` when the grant fails (offline, already revoked, expired).
    async fn access_token_for_revoke(&self, refresh_token: &str) -> Option<String> {
        let base = self.config.base_url.trim_end_matches('/');
        let http = reqwest::Client::builder()
            .timeout(IDP_LOGOUT_TIMEOUT)
            .build()
            .ok()?;
        let resp = http
            .post(format!("{base}/auth/v1/token?grant_type=refresh_token"))
            .header("apikey", &self.config.anon_key)
            .json(&serde_json::json!({ "refresh_token": refresh_token }))
            .send()
            .await
            .ok()?;
        if !resp.status().is_success() {
            return None;
        }
        let body: serde_json::Value = resp.json().await.ok()?;
        body.get("access_token")
            .and_then(|v| v.as_str())
            .map(str::to_string)
    }

    /// Best-effort POST to the IdP's `/auth/v1/logout?scope=local` to revoke this
    /// device's session (its refresh token) at the server, leaving the person's
    /// other devices signed in. Never
    /// returns an error: sign-out must proceed whether the network is down, the
    /// IdP is unreachable, or the token is already expired — this only tightens
    /// the window, so any outcome other than success is logged and swallowed.
    async fn revoke_session_at_idp(&self, access_token: &str) {
        let base = self.config.base_url.trim_end_matches('/');
        let url = format!("{base}/auth/v1/logout?scope=local");
        let http = match reqwest::Client::builder()
            .timeout(IDP_LOGOUT_TIMEOUT)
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
                info!("SignOut: revoked session at IdP (/auth/v1/logout, scope=local)");
            }
            Ok(resp) => {
                warn!(status = %resp.status(), "SignOut: IdP /logout returned non-success; continuing local wipe");
            }
            Err(e) => {
                warn!(error = %e, "SignOut: IdP /logout request failed (offline?); continuing local wipe");
            }
        }
    }

    /// Write one snapshot into the membership read cache, for the signed-in user, the
    /// database `db_id` and `schema` (both resolved once, before the read, by the caller,
    /// so a switch that lands mid-read cannot file the snapshot under another database). Best effort: a
    /// failure is logged (no addresses) and never fails the read it follows. Call it only
    /// after a read that succeeded and decoded.
    async fn cache_read<F>(&self, account: Option<&str>, db_id: &str, schema: &str, write: F)
    where
        F: FnOnce(&Path, &str, &str, &str, &str) -> Result<(), membership_read_cache::CacheError>
            + Send
            + 'static,
    {
        // The people list is what the account that read it may see: without an account
        // (signed out, a token that names nobody) nothing is cached.
        let Some(account) = account.map(str::to_string) else {
            return;
        };
        // The file is the account's: its name part is the account id mapped to a safe name.
        let db_id = nodespace_sync::private_file::safe_key(db_id);
        let user_id = nodespace_sync::private_file::safe_key(&account);
        let root = self.state_root.clone();
        let schema = schema.to_string();
        let done =
            tokio::task::spawn_blocking(move || write(&root, &user_id, &db_id, &schema, &account))
                .await;
        match done {
            Ok(Ok(())) => {}
            Ok(Err(e)) => warn!(error = %e, "membership read cache not updated"),
            Err(e) => warn!(error = %e, "membership read cache task failed"),
        }
    }

    /// Forward a membership operation to its cloud `/rpc/<rpc>` as the signed-in
    /// user, mapping the outcome to a precise gRPC status:
    /// UNAUTHENTICATED if not signed in; a transport failure → UNAVAILABLE
    /// (retryable); and a PostgREST error to the status below. A refusal carrying the
    /// `access_refused` HINT is PERMISSION_DENIED whatever its SQLSTATE and is checked
    /// first. Otherwise by code: `42501`→PERMISSION_DENIED (gate rejection, NOT a
    /// retryable fault), `23514`→FAILED_PRECONDITION (last-admin protection),
    /// `22023`→INVALID_ARGUMENT (bad argument, such as an invalid permission),
    /// `23505`→ALREADY_EXISTS, `P0002`→NOT_FOUND (no such tenant identity); anything
    /// else → INTERNAL. On success returns the raw body.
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
    /// another awaited network call using the same schema (`list_members`'
    /// stakeholder gate) must resolve the schema ONCE, up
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
        self.membership_call_as(schema, rpc, args)
            .await
            .map(|(body, _)| body)
    }

    /// [`Self::membership_call_for_schema`], also returning the account (the subject of the
    /// token the call was made with). A read that is cached must be filed under this
    /// account: asking for the signed-in account separately, before or after the call, could
    /// name another account if a sign-in lands while the call is in flight.
    pub(super) async fn membership_call_as(
        &self,
        schema: &str,
        rpc: &str,
        args: serde_json::Value,
    ) -> Result<(String, Option<String>), Status> {
        let jwt = self
            .token_store
            .current()
            .await
            .map(|t| t.access_token)
            .ok_or_else(|| Status::unauthenticated("not signed in"))?;
        let account = super::identity::jwt_subject(&jwt);
        let http = nodespace_sync::device_registry::workspace_client_builder()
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
            return Ok((body, account));
        }
        Err(membership_error_status(rpc, status, &body))
    }
}

/// The gRPC status for a non-2xx membership answer (see [`CloudSyncSvc::membership_call`]).
/// Pure: the HTTP status and the PostgREST error body in, the status out. The answer is
/// classified first (the HTTP status before the body): a 429, a 5xx or a 408 is UNAVAILABLE (try
/// again; not a refusal), a 401 is UNAUTHENTICATED (sign in again), a refusal keeps the
/// database's own text and its stable hint, and anything else is INTERNAL.
pub(super) fn membership_error_status(rpc: &str, status: u16, body: &str) -> Status {
    use nodespace_sync::membership_answer::{classify_membership_answer, AnswerClass, Refusal};
    let answer = classify_membership_answer(status, body, None);
    let msg = answer
        .message
        .clone()
        .unwrap_or_else(|| format!("{rpc}: HTTP {status}"));
    let st = match answer.class {
        AnswerClass::Transient { .. } => Status::unavailable(format!("{rpc}: HTTP {status}")),
        AnswerClass::AuthExpired => Status::unauthenticated("Your session expired. Sign in again."),
        AnswerClass::Refused(Refusal::Standing | Refusal::Rule) => Status::permission_denied(msg),
        AnswerClass::Refused(Refusal::Precondition) => Status::failed_precondition(msg),
        AnswerClass::Refused(Refusal::Invalid) => Status::invalid_argument(msg),
        AnswerClass::Refused(Refusal::AlreadyExists) => Status::already_exists(msg),
        AnswerClass::Refused(Refusal::NotFound) => Status::not_found(msg),
        AnswerClass::Applied | AnswerClass::Unclassified => Status::internal(format!(
            "{rpc} (HTTP {status}, code {}): {msg}",
            answer.code.as_deref().unwrap_or_default()
        )),
    };
    with_refusal_hint(st, answer.hint.as_deref())
}

/// The metadata key on a failed membership call's status that carries the PostgREST error's
/// hint (an ASCII token such as `last_member` or `access_refused`). The Tauri plugin reads the
/// same key (`app/plugin/src/people.rs`); the two crates share no code, so a test on each side
/// pins the literal.
pub(crate) const REFUSAL_HINT_METADATA_KEY: &str = "x-nodespace-refusal-hint";

/// `status` with the refusal's hint on its metadata under [`REFUSAL_HINT_METADATA_KEY`].
pub(super) fn with_refusal_hint(mut status: Status, hint: Option<&str>) -> Status {
    if let Some(value) = hint.and_then(|h| h.parse().ok()) {
        status
            .metadata_mut()
            .insert(REFUSAL_HINT_METADATA_KEY, value);
    }
    status
}

/// A tenant that predates the collection-admin functions answers PostgREST `PGRST202`
/// (no such function); that is "not available here yet", not an internal fault.
fn collection_admin_status(status: Status) -> Status {
    if status.code() == tonic::Code::Internal && status.message().contains("PGRST202") {
        Status::unimplemented("this workspace does not support collection admin yet")
    } else {
        status
    }
}

/// Decode the one row of `collection_admin_state`. Strict: a missing row, a missing
/// flag or a non-boolean is an error, because an unknown flag read as `false` would
/// hide a control the person is entitled to (or `true` would offer one).
#[allow(clippy::result_large_err)]
fn collection_admin_state(body: &str) -> Result<CollectionAdminState, Status> {
    let bad = |what: &str| Status::internal(format!("decode collection_admin_state: {what}"));
    let rows: serde_json::Value = serde_json::from_str(body).map_err(|e| bad(&e.to_string()))?;
    let row = rows
        .as_array()
        .and_then(|a| a.first())
        .ok_or_else(|| bad("no row"))?;
    let flag = |key: &str| {
        row.get(key)
            .and_then(|v| v.as_bool())
            .ok_or_else(|| bad(&format!("{key} is not a boolean")))
    };
    Ok(CollectionAdminState {
        caller_is_admin: flag("caller_is_admin")?,
        has_active_admin: flag("has_active_admin")?,
        is_restricted: flag("is_restricted")?,
        is_private: flag("is_private")?,
        caller_may_restrict: flag("caller_may_restrict")?,
        caller_is_backstop: flag("caller_is_backstop")?,
    })
}

/// Reject an empty (or whitespace-only) required argument before any network call.
/// This is a courtesy for obviously malformed requests, not the control: the
/// database validates and normalises everything itself.
// `tonic::Status` is the error type of every gRPC handler; these helpers feed
// straight into `?` in those handlers, so boxing it here would only add churn.
#[allow(clippy::result_large_err)]
fn require_non_empty(field: &str, value: &str) -> Result<(), Status> {
    if value.trim().is_empty() {
        return Err(Status::invalid_argument(format!("{field} is required")));
    }
    Ok(())
}

fn json_str(v: &serde_json::Value, key: &str) -> String {
    v.get(key)
        .and_then(|x| x.as_str())
        .unwrap_or_default()
        .to_string()
}

/// The wire form of the setting's snapshot.
fn chat_sync_info(s: &super::ChatSyncSnapshot) -> ChatSyncInfo {
    use crate::pb::chat_sync_info::Value;
    use nodespace_sync::chat_policy::SettingState;
    ChatSyncInfo {
        value: match s.value {
            SettingState::Unknown => Value::Unread,
            SettingState::Off => Value::Off,
            SettingState::On => Value::On,
        } as i32,
        upload_count: s.upload_count,
        private_collection_ready: s.collection_ready,
        workspace_name: s.workspace_name.clone(),
    }
}

/// The status for a refused getter or setter.
fn chat_sync_status(e: super::ChatSyncError) -> Status {
    use super::ChatSyncError as E;
    match e {
        E::NotConnected => Status::failed_precondition(
            "the AI chat setting is available while you are signed in to a workspace",
        ),
        E::TimedOut => Status::unavailable("the session did not answer in time; try again"),
        E::ConfirmationRequired { count } => Status::failed_precondition(format!(
            "confirm the upload of {count} {} before turning on Sync AI chats",
            if count == 1 { "chat" } else { "chats" }
        )),
        E::Cloud {
            permission: true,
            message,
        } => Status::permission_denied(message),
        E::Cloud { message, .. } => Status::unavailable(message),
        E::Local(message) => Status::internal(message),
    }
}

/// User-facing text for the People flow (daemon-cli-protocol, People section).
const MSG_INVALID_EMAIL: &str = "Enter a valid email address.";
pub(super) const MSG_ALREADY_IN_WORKSPACE: &str = "This person is already in the workspace.";

/// Refine the generic membership status for `add_person` / `remove_person`:
/// - 23505 (an active entry exists) and the 22023 "already belongs to a person"
///   refusal → ALREADY_EXISTS "This person is already in the workspace.";
/// - the 22023 invalid-email refusal → INVALID_ARGUMENT "Enter a valid email address.".
///
/// Everything else (42501 PERMISSION_DENIED with the database's own text, P0002
/// NOT_FOUND, the role 22023, ...) passes through unchanged.
pub(super) fn people_status(status: Status) -> Status {
    let msg = status.message().to_ascii_lowercase();
    match status.code() {
        tonic::Code::AlreadyExists => Status::already_exists(MSG_ALREADY_IN_WORKSPACE),
        tonic::Code::InvalidArgument if msg.contains("already belongs") => {
            Status::already_exists(MSG_ALREADY_IN_WORKSPACE)
        }
        tonic::Code::InvalidArgument if msg.contains("valid email") => {
            Status::invalid_argument(MSG_INVALID_EMAIL)
        }
        _ => status,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::TokenEntry;
    use crate::pb::BindOutcome;
    use chrono::Duration as ChronoDuration;
    use nodespace_core::NodeService;
    use nodespace_sync::state::{PersistedTenantLedger, SyncStateManager};
    use std::sync::Arc;
    use tokio::sync::{mpsc, Mutex};
    use tokio_util::sync::CancellationToken;

    #[test]
    fn a_failed_binding_read_is_an_error_not_unbound() {
        let failed = Err(nodespace_core::NodeServiceError::InitializationError(
            "database is locked".to_string(),
        ));
        assert!(super::current_bound_schema(failed).is_err());
        assert_eq!(super::current_bound_schema(Ok(None)).unwrap(), "");
        assert_eq!(
            super::current_bound_schema(Ok(Some(("ws_a".into(), "c".into())))).unwrap(),
            "ws_a"
        );
    }

    /// `SigninTask::complete` reads the binding through `current_bound_schema` and
    /// refuses on an error; a read treated as "unbound" would bind a database that is
    /// bound to another workspace. Pinned at the call site, because a failing read
    /// cannot be forced through the real database here.
    #[test]
    fn complete_refuses_the_sign_in_when_the_binding_cannot_be_read() {
        let all = include_str!("grpc.rs");
        // Production code only: the needles below must not be satisfied by this test itself.
        let src = &all[..all.find("#[cfg(test)]\nmod tests").unwrap_or(all.len())];
        let from = src
            .find("async fn complete_with(")
            .expect("SigninTask::complete_with");
        let body = &src[from..];
        let read = body
            .find("current_bound_schema(crate::sync_settings::get_bound_tenant(")
            .expect("complete reads the binding through current_bound_schema");
        let arm = &body[read..];
        let refused = arm
            .find("Could not read the database's workspace binding")
            .expect("a failed read refuses the sign-in");
        assert!(refused < 600, "the refusal is the failed read's own arm");
    }

    #[test]
    fn activate_error_status_keeps_the_underlying_cause() {
        use anyhow::Context;
        let e = Err::<(), _>(anyhow::anyhow!("database file is from a newer version"))
            .context("activate: open database 01J")
            .unwrap_err();
        let status = super::activate_error_status(&e);
        assert_eq!(status.code(), tonic::Code::Internal);
        assert!(
            status.message().contains("newer version"),
            "cause dropped: {}",
            status.message()
        );
        let missing = anyhow::anyhow!("unknown database 01J");
        assert_eq!(
            super::activate_error_status(&missing).code(),
            tonic::Code::NotFound
        );
    }

    /// The proto is the daemon's whole RPC surface. Members never add people
    /// (ADR-096 section 5): the admission, invite, invite-code and join-request
    /// RPCs and their messages must not exist, and the surface that remains is
    /// exactly the list below, so adding or restoring an RPC is a deliberate
    /// edit of this test.
    #[test]
    fn proto_surface_has_no_admission_invite_or_join_request_rpcs() {
        const PROTO: &str = include_str!("../../proto/nodespace_sync.proto");
        let defined = |kw: &str| -> Vec<String> {
            PROTO
                .lines()
                .filter_map(|l| l.trim().strip_prefix(kw))
                .filter_map(|r| r.trim_start().split(|c: char| !c.is_alphanumeric()).next())
                .map(str::to_string)
                .collect()
        };
        let mut rpcs = defined("rpc ");
        rpcs.sort();
        let mut expected = vec![
            "InitiateOAuth",
            "CancelSignIn",
            "WatchSyncStatus",
            "WatchConflicts",
            "TriggerSync",
            "SignOut",
            "ActivateDatabase",
            "BindTenant",
            "SetMember",
            "RemoveMember",
            "LeaveCollection",
            "ListMembers",
            "OpenCollectionToEveryone",
            "PrepareForUpdate",
            "ReleaseUpdateHold",
            "GetCollectionAdminState",
            "GetIdentity",
            "ListWorkspaces",
            "ConfirmFirstSync",
            "ConfirmBind",
            "ListTenantMembers",
            "AddPerson",
            "RemovePerson",
            "ListPeople",
            "SetPersonRole",
            "RemoveFromWorkspace",
            "LeaveWorkspace",
            "GetChatSync",
            "SetChatSync",
            "ListSavedCopies",
            "DeleteSavedCopy",
            "ClearSavedCopies",
            "ListRefusedRelationships",
            "DismissRefusedRelationship",
            "DismissAllRefusedRelationships",
            "ListIntents",
            "CancelIntent",
            "ConfirmIntent",
            "DiscardIntent",
            "WatchIntents",
            "GetCachedPeople",
        ];
        expected.sort();
        assert_eq!(rpcs, expected, "daemon RPC surface changed");

        let removed = [
            "InitiateAdmission",
            "ApproveAdmission",
            "CreateInvite",
            "AcceptInvite",
            "RequestJoin",
            "JoinCollection",
            "ApproveRequest",
            "ListInvites",
            "ListRequests",
            "RevokeInvite",
            "ListJoinableCollections",
            // No in-app ownership transfer: the operator runs transfer_ownership.
            "TransferOwnership",
            "SetTenantRole",
            "RemoveFromTenant",
        ];
        let messages = defined("message ");
        for name in removed {
            assert!(!rpcs.iter().any(|r| r == name), "rpc {name} must not exist");
            assert!(
                !messages.iter().any(|m| m.starts_with(name)),
                "message for {name} must not exist"
            );
        }
        for name in ["Invite", "JoinRequest", "JoinableCollection"] {
            assert!(
                !messages.iter().any(|m| m == name),
                "message {name} must not exist"
            );
        }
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
            // A valid, never-contacted host: tests that exercise a real Worker
            // override it with their fake's loopback URL.
            worker_host: "sync.test.invalid".into(),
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
        make_test_svc_with(make_test_config()).await
    }

    async fn make_test_svc_with(
        config: super::super::SyncConfig,
    ) -> (CloudSyncSvc, tempfile::TempDir) {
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
            config,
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
        crate::auth::session::save(&*boot, &svc.config.user_id, "rt").unwrap();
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

    /// A debug daemon started with `NODESPACED_SYNC_SESSION_DIR` keeps its session
    /// across a restart without the keychain: a refresh persists the rotated token
    /// to the file, and the next process (a new service and a new factory over the
    /// same directory) loads it through the exact expression `main` uses to resume
    /// ("resuming persisted Sync session") and seeds it into the token bus.
    #[cfg(all(debug_assertions, unix))]
    #[tokio::test]
    async fn file_backed_session_survives_a_daemon_restart_and_is_resumed() {
        use crate::auth::keychain::FileStoreFactory;

        let auth = crate::auth::fake_worker::FakeWorker::start().await;
        let (svc, dir) = svc_for_auth_at(&auth, "http://127.0.0.1:1", "tenant_demo").await;
        let sessions_dir = tempfile::tempdir().unwrap();
        let sessions = sessions_dir.path().to_path_buf();
        let svc =
            svc.with_secret_stores(Arc::new(FileStoreFactory::new(sessions.join("s")).unwrap()));
        svc.token_store
            .set(TokenEntry {
                access_token: "old".into(),
                refresh_token: Some("rt-old".into()),
                expires_at: Utc::now() + ChronoDuration::seconds(10),
            })
            .await;
        svc.trigger_sync(Request::new(TriggerSyncRequest {}))
            .await
            .expect("refresh succeeds");
        assert!(sessions
            .join("s")
            .join(format!("session-tenant_demo-{}.json", svc.config.user_id))
            .is_file());

        // A new process: new service, new factory, same directory, empty token bus.
        let next = restart_svc(&svc, dir.path())
            .await
            .with_secret_stores(Arc::new(FileStoreFactory::new(sessions.join("s")).unwrap()));
        assert!(next.token_store.current().await.is_none());
        // The resume expression from main.rs.
        let sess = crate::auth::session::load(
            &*next.secret_stores().store_for(&next.config.schema),
            &next.config.user_id,
        )
        .expect("the persisted session is found after the restart");
        super::super::seed_resumed_session(&next.handles(), sess).await;
        let entry = next.token_store.current().await.expect("token seeded");
        assert_eq!(entry.refresh_token.as_deref(), Some("refreshed-rt"));
    }

    /// Sign-out deletes the session file of a file-backed daemon, so nothing is
    /// left for a restart to resume.
    #[cfg(all(debug_assertions, unix))]
    #[tokio::test]
    async fn sign_out_deletes_the_file_backed_session() {
        use crate::auth::keychain::FileStoreFactory;

        let (svc, _dir) = make_test_svc().await;
        let sessions = tempfile::tempdir().unwrap();
        let svc = svc.with_secret_stores(Arc::new(
            FileStoreFactory::new(sessions.path().join("s")).unwrap(),
        ));
        let boot = svc.secrets.store_for(&svc.config.schema);
        crate::auth::session::save(&*boot, &svc.config.user_id, "rt").unwrap();
        let file = sessions.path().join("s").join(format!(
            "session-{}-{}.json",
            svc.config.schema, svc.config.user_id
        ));
        assert!(file.is_file(), "precondition: the session file exists");

        svc.do_sign_out().await;

        assert!(!file.exists(), "sign-out removes the session file");
        assert!(crate::auth::session::load(&*boot, &svc.config.user_id).is_none());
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
                crate::auth::session::save(&*store, &svc.config.user_id, "rt").unwrap();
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
        crate::auth::session::save(&*prior, &svc.config.user_id, "rt").unwrap();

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
        crate::auth::session::save(&*orphan, &svc.config.user_id, "rt").unwrap();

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

    /// Sign-out names nobody as the author of a write in ANY database: the active one when it
    /// is not the default, and a registered one whose state is not loaded (its file is
    /// cleared, so loading it later names nobody either).
    #[tokio::test]
    async fn after_sign_out_no_database_records_an_author() {
        let (svc, dir) = make_test_svc().await;
        let entry = svc
            .manager
            .create("Switched".into(), Some(dir.path().join("switched.db")))
            .await
            .unwrap();
        svc.bind_tenant(entry.id.to_string(), "tenant_b".into(), "c-b".into())
            .await
            .unwrap();
        assert_eq!(svc.active_or_default_db_id().await, entry.id.to_string());
        let ns = svc
            .manager
            .get_or_open(&entry.id)
            .await
            .unwrap()
            .node_service_grpc
            .node_service();
        let me = ns
            .create_node(nodespace_core::Node::new(
                "person".into(),
                String::new(),
                serde_json::json!({ "person": { "first_name": "Me" } }),
            ))
            .await
            .unwrap();
        let target = ns
            .create_node(nodespace_core::Node::new(
                "text".into(),
                "a note".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        svc.sync_state_of(entry.id.as_str())
            .await
            .unwrap()
            .lock()
            .await
            .set_bound_person_id(&me, "uid-me");
        let authors = |id: String| {
            let ns = ns.clone();
            async move {
                ns.get_related_nodes(&id, "created_by", "out")
                    .await
                    .unwrap()
                    .into_iter()
                    .map(|n| n.id)
                    .collect::<Vec<_>>()
            }
        };
        let signed_in = ns.create_comment(&target, "signed in", None).await.unwrap();
        assert_eq!(authors(signed_in).await, vec![me.clone()], "precondition");

        // A registered database whose state is on disk but not loaded.
        let other = svc
            .manager
            .create("Other".into(), Some(dir.path().join("other.db")))
            .await
            .unwrap();
        let other_file =
            super::super::sync_state_path(&svc.state_root, &svc.config.user_id, other.id.as_str());
        {
            let mut st = SyncStateManager::load(other_file.clone()).unwrap();
            st.set_bound_person_id(&me, "uid-me");
            st.save().unwrap();
        }

        svc.do_sign_out().await;

        let signed_out = ns
            .create_comment(&target, "signed out", None)
            .await
            .unwrap();
        assert!(
            authors(signed_out).await.is_empty(),
            "a write after sign-out in the switched database named the signed-out person"
        );
        assert_eq!(
            SyncStateManager::load(other_file)
                .unwrap()
                .bound_person_id(),
            None,
            "a database whose state was not loaded still names the signed-out person"
        );
        svc.deactivate_locked().await;
    }

    /// Sign-out does not load the state of a registered database whose file is missing: that
    /// would read the missing file as another database and drop the state's cursors and owed
    /// work.
    #[tokio::test]
    async fn sign_out_keeps_the_state_of_a_database_whose_file_is_missing() {
        let (svc, dir) = make_test_svc().await;
        let gone = svc
            .manager
            .create("Gone".into(), Some(dir.path().join("gone.db")))
            .await
            .unwrap();
        let file =
            super::super::sync_state_path(&svc.state_root, &svc.config.user_id, gone.id.as_str());
        {
            let mut st = SyncStateManager::load(file.clone()).unwrap();
            st.set_bound_person_id("person-me", "uid-me");
            st.set_sync_cursor(42);
            st.mark_pending_delete("owed");
            st.save().unwrap();
        }
        std::fs::remove_file(dir.path().join("gone.db")).unwrap();

        svc.do_sign_out().await;

        let st = SyncStateManager::load(file).unwrap();
        assert_eq!(st.last_sync_cursor(), Some(42), "the cursor was dropped");
        assert_eq!(st.pending_deletes(), ["owed"], "owed work was dropped");
    }

    /// Implementation-notes regression: sign-out must clear the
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
        crate::auth::session::save(&*b, &svc.config.user_id, "rt").unwrap();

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
        crate::auth::session::save(&*b, &svc.config.user_id, "rt").unwrap();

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
        crate::auth::session::save(&*b, &next.config.user_id, "rt").unwrap();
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
            crate::auth::session::save(&*stores.store(schema), &svc.config.user_id, "rt").unwrap();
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
        crate::auth::session::save(&*stores.store("tenant_b"), &svc.config.user_id, "rt").unwrap();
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

    /// A SignOut call the caller abandons while it waits on the transition lock
    /// (a sign-in finishing) must still clear the credentials once the lock frees.
    #[tokio::test]
    async fn cancelled_sign_out_rpc_still_clears_the_credentials() {
        let (svc, _dir) = make_test_svc().await;
        svc.token_store
            .set(TokenEntry {
                access_token: "jwt".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;

        let held = svc.transition_lock.clone().lock_owned().await;
        let abandoned = tokio::time::timeout(
            Duration::from_millis(100),
            CloudSyncServiceGrpc::sign_out(&svc, Request::new(SignOutRequest {})),
        )
        .await;
        assert!(
            abandoned.is_err(),
            "the call must still be waiting on the lock"
        );
        assert!(svc.token_store.current().await.is_some());

        drop(held);
        let mut cleared = false;
        for _ in 0..100 {
            if svc.token_store.current().await.is_none() {
                cleared = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            cleared,
            "the abandoned sign-out must still run its local wipe"
        );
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

    /// Discovery is keyed on the caller: no session token, no answer
    /// (UNAUTHENTICATED rather than a bogus empty list).
    #[tokio::test]
    async fn list_workspaces_requires_a_session_token() {
        let (svc, _dir) = make_test_svc().await;
        let err = svc
            .list_workspaces(Request::new(ListWorkspacesRequest {}))
            .await
            .expect_err("no session token must be rejected");
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
    }

    /// The handler lists every workspace the caller has a row for (removed ones
    /// too, with every column of `my_tenant_memberships()`) and derives the 0/1/N
    /// selection hint from the ACTIVE rows: one active workspace auto-selects, a
    /// sibling `removed` row is listed but not selectable.
    #[tokio::test]
    async fn list_workspaces_returns_the_discovery_columns_and_auto_selects_single_active() {
        use crate::pb::list_workspaces_response::Selection;
        let pg = postgrest_with(
            &[
                serde_json::json!({
                    "tenant": "tenant_t1", "display_name": "Team One",
                    "person_node_id": "person-1", "role": "owner",
                    "status": "active", "source": "bound"
                }),
                serde_json::json!({
                    "tenant": "tenant_t2", "display_name": "Team Two",
                    "person_node_id": "person-2", "role": "member",
                    "status": "removed", "source": "bound"
                }),
            ],
            "{}",
        )
        .await;
        let mut config = make_test_config();
        config.base_url = pg.url.clone();
        let (svc, _dir) = make_test_svc_with(config).await;
        svc.token_store
            .set(TokenEntry {
                access_token: "jwt-abc".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;

        let resp = svc
            .list_workspaces(Request::new(ListWorkspacesRequest {}))
            .await
            .expect("discovery succeeds")
            .into_inner();
        assert_eq!(
            resp.workspaces.len(),
            2,
            "every row is listed, the removed one included"
        );
        assert_eq!(
            resp.selection,
            Selection::AutoSelect as i32,
            "exactly one ACTIVE workspace → auto-select (removed is not selectable)"
        );
        let auto = resp.auto_selected.expect("auto-selected workspace present");
        assert_eq!(auto.tenant_schema, "tenant_t1");
        assert_eq!(auto.display_name, "Team One");
        assert_eq!(auto.person_node_id, "person-1");
        assert_eq!(auto.status, "active");
        assert_eq!(auto.role, "owner");
        assert_eq!(auto.source, "bound");
        let removed = &resp.workspaces[1];
        assert_eq!(removed.status, "removed");
        assert_eq!(removed.tenant_schema, "tenant_t2");
    }

    /// The tenant roster maps each PostgREST row into a TenantMember,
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

    /// One-shot HTTP mock: accepts a single connection, captures the request,
    /// replies with the given status/body. Shared by the tenant-removal
    /// tests below — same raw-TCP-listener shape
    /// `set_person_role_forwards_person_and_role`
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

    /// Not signed in must fail Unauthenticated before any network call.
    #[tokio::test]
    async fn remove_from_workspace_requires_sign_in() {
        let (svc, _dir) = make_test_svc().await;
        let err = svc
            .remove_from_workspace(Request::new(RemoveFromWorkspaceRequest {
                person_id: "person-x".into(),
                ..Default::default()
            }))
            .await
            .expect_err("no session");
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
    }

    // --- People and role RPCs (ADR-096 section 5) ---------------------

    /// A signed-in test service pointed at a one-shot mock PostgREST that answers
    /// with `status_line` / `body`; returns the service, its tempdir guard and the
    /// receiver for the captured request.
    async fn people_svc(
        status_line: &'static str,
        body: String,
    ) -> (
        CloudSyncSvc,
        tempfile::TempDir,
        tokio::sync::oneshot::Receiver<String>,
    ) {
        let (base, rx) = mock_http_once(status_line, body).await;
        let (mut svc, dir) = make_test_svc().await;
        svc.config.base_url = base;
        svc.token_store
            .set(TokenEntry {
                access_token: signed_jwt("uid-1"),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;
        (svc, dir, rx)
    }

    fn pg_error(code: &str, message: &str) -> String {
        serde_json::json!({"code": code, "message": message}).to_string()
    }

    async fn captured(rx: tokio::sync::oneshot::Receiver<String>) -> String {
        tokio::time::timeout(Duration::from_secs(5), rx)
            .await
            .expect("the RPC never called out")
            .expect("mock dropped the request")
    }

    // ---- membership read cache (written from successful reads only) ----

    fn people_body() -> String {
        serde_json::json!([
            {"email": "owner@x.com", "role": "owner", "status": "active", "claimed": true, "person_node_id": "p-1"},
            {"email": "new@x.com", "role": "member", "status": "pending", "claimed": false}
        ])
        .to_string()
    }

    async fn cache_of(svc: &CloudSyncSvc) -> nodespace_sync::membership_read_cache::ReadCache {
        let db = svc.active_or_default_db_id().await;
        membership_read_cache::load(
            &svc.state_root,
            "uid-1",
            &db,
            &svc.active_schema().await,
            "uid-1",
        )
        .unwrap()
    }

    #[tokio::test]
    async fn a_successful_list_people_is_cached_with_its_read_time() {
        let (svc, _d, _rx) = people_svc("200 OK", people_body()).await;
        let before = Utc::now();
        svc.list_people(Request::new(ListPeopleRequest {}))
            .await
            .unwrap();
        let c = cache_of(&svc).await;
        let people = c.people.expect("people snapshot");
        assert!(people.read_at >= before && people.read_at <= Utc::now());
        assert_eq!(people.rows.len(), 2);
        assert_eq!(people.rows[0].email, "owner@x.com");
        assert!(people.rows[0].claimed && !people.rows[1].claimed);
        assert_eq!(people.rows[1].person_node_id, "");
        assert!(c.roster.is_none());
    }

    #[tokio::test]
    async fn a_successful_list_tenant_members_is_cached_and_keeps_the_people_snapshot() {
        let (svc, _d, _rx) = people_svc(
            "200 OK",
            serde_json::json!([{"person_node_id": "p-1", "email": "a@x.com", "role": "owner", "status": "active"}]).to_string(),
        )
        .await;
        let db = svc.active_or_default_db_id().await;
        let schema = svc.active_schema().await;
        let old = Utc::now() - chrono::Duration::hours(3);
        membership_read_cache::record_people(
            &svc.state_root,
            "uid-1",
            &db,
            &schema,
            "uid-1",
            vec![PersonRow {
                email: "o@x.com".into(),
                role: "owner".into(),
                status: "active".into(),
                claimed: true,
                person_node_id: "p-9".into(),
            }],
            old,
        )
        .unwrap();
        svc.list_tenant_members(Request::new(ListTenantMembersRequest {}))
            .await
            .unwrap();
        let c = cache_of(&svc).await;
        assert_eq!(c.roster.unwrap().rows[0].person_id, "p-1");
        assert_eq!(c.people.unwrap().read_at, old);
    }

    #[tokio::test]
    async fn a_failed_read_leaves_the_last_good_snapshot_and_its_age_alone() {
        for (line, body) in [
            ("500 Internal Server Error", String::new()),
            ("503 Service Unavailable", String::new()),
            ("401 Unauthorized", pg_error("PGRST301", "JWT expired")),
            ("403 Forbidden", pg_error("42501", "not allowed")),
            ("200 OK", "this is not json".to_string()),
        ] {
            let (svc, _d, _rx) = people_svc(line, body).await;
            let db = svc.active_or_default_db_id().await;
            let schema = svc.active_schema().await;
            let old = Utc::now() - chrono::Duration::hours(3);
            membership_read_cache::record_people(
                &svc.state_root,
                "uid-1",
                &db,
                &schema,
                "uid-1",
                vec![],
                old,
            )
            .unwrap();
            let before = std::fs::read(
                membership_read_cache::cache_path(&svc.state_root, "uid-1", &db).unwrap(),
            )
            .unwrap();
            assert!(
                svc.list_people(Request::new(ListPeopleRequest {}))
                    .await
                    .is_err(),
                "{line}"
            );
            let after = std::fs::read(
                membership_read_cache::cache_path(&svc.state_root, "uid-1", &db).unwrap(),
            )
            .unwrap();
            assert_eq!(before, after, "{line}");
        }
    }

    #[tokio::test]
    async fn a_failed_read_with_no_cache_creates_none() {
        let (svc, _d, _rx) = people_svc("500 Internal Server Error", String::new()).await;
        svc.list_people(Request::new(ListPeopleRequest {}))
            .await
            .unwrap_err();
        svc.list_tenant_members(Request::new(ListTenantMembersRequest {}))
            .await
            .unwrap_err();
        let db = svc.active_or_default_db_id().await;
        let path = membership_read_cache::cache_path(&svc.state_root, "uid-1", &db).unwrap();
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn a_cache_write_failure_does_not_fail_the_read() {
        // An id that is not a safe file name part: the cache refuses it, the read still answers.
        let mut config = make_test_config();
        config.user_id = "../not-safe".into();
        let (base, _rx) = mock_http_once("200 OK", people_body()).await;
        let (mut svc, _dir) = make_test_svc_with(config).await;
        svc.config.base_url = base;
        svc.token_store
            .set(TokenEntry {
                access_token: "jwt-abc".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;
        let resp = svc
            .list_people(Request::new(ListPeopleRequest {}))
            .await
            .unwrap();
        assert_eq!(resp.into_inner().people.len(), 2);
    }

    #[tokio::test]
    async fn the_cache_follows_the_schema_the_read_was_made_against() {
        let (svc, _d, _rx) = people_svc("200 OK", people_body()).await;
        svc.list_people(Request::new(ListPeopleRequest {}))
            .await
            .unwrap();
        let db = svc.active_or_default_db_id().await;
        let schema = svc.active_schema().await;
        assert!(
            membership_read_cache::load(&svc.state_root, "uid-1", &db, &schema, "uid-1")
                .unwrap()
                .people
                .is_some()
        );
        assert!(membership_read_cache::load(
            &svc.state_root,
            "uid-1",
            &db,
            "another_tenant",
            "uid-1"
        )
        .unwrap()
        .people
        .is_none());
    }

    // ---- membership replay worker in the daemon ----

    fn signed_jwt(uid: &str) -> String {
        use base64::Engine as _;
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(format!(r#"{{"sub":"{uid}","role":"authenticated"}}"#));
        format!("hdr.{payload}.sig")
    }

    async fn replay_svc(
        routes: Vec<(&'static str, &'static str, String)>,
        uid: Option<&str>,
    ) -> (
        CloudSyncSvc,
        mpsc::UnboundedReceiver<String>,
        tempfile::TempDir,
    ) {
        let (svc, rx, dir) = svc_with_cloud(routes).await;
        match uid {
            Some(u) => {
                svc.token_store
                    .set(TokenEntry {
                        access_token: signed_jwt(u),
                        refresh_token: Some("rt".into()),
                        expires_at: Utc::now() + ChronoDuration::hours(1),
                    })
                    .await;
            }
            None => svc.token_store.clear().await,
        }
        (svc, rx, dir)
    }

    async fn queue_add(svc: &CloudSyncSvc, author: &str) {
        queue_add_for(svc, author, "new@x.com").await;
    }

    async fn queue_add_for(svc: &CloudSyncSvc, author: &str, address: &str) {
        use nodespace_sync::membership_intents::{IntentKind, NewIntent};
        let schema = svc.active_schema().await;
        let db = svc.active_or_default_db_id().await;
        let queue = svc.membership_queue.clone();
        let mut store = queue.lock(&db, Utc::now()).await.unwrap();
        store
            .enqueue(
                NewIntent {
                    intent_id: "i1".into(),
                    kind: IntentKind::AddPerson,
                    target_address: Some(address.into()),
                    target_person_id: None,
                    role: Some("member".into()),
                    author_uid: author.into(),
                    author_person_id: None,
                    subject_person_id: None,
                    schema,
                    base: None,
                },
                Utc::now(),
            )
            .unwrap();
    }

    async fn intent_state(svc: &CloudSyncSvc) -> nodespace_sync::membership_intents::IntentState {
        let db = svc.active_or_default_db_id().await;
        let queue = svc.membership_queue.clone();
        let store = queue.lock(&db, Utc::now()).await.unwrap();
        store.get("i1").unwrap().state
    }

    const ACTIVE_ROWS: &str =
        r#"[{"tenant_id":"t","tenant_schema":"tenant_demo","status":"active"}]"#;

    #[tokio::test]
    async fn the_worker_sends_a_queued_add_as_the_signed_in_account_to_its_own_workspace() {
        use nodespace_sync::membership_intents::IntentState;
        use nodespace_sync::membership_worker::{Step, Worker};
        let (svc, mut rx, _d) = replay_svc(
            vec![
                ("my_tenant_memberships", "200 OK", ACTIVE_ROWS.into()),
                (
                    "add_person",
                    "200 OK",
                    r#"{"outcome":"added","email":"new@x.com","role":"member","person_node_id":"p-1"}"#.into(),
                ),
            ],
            Some("uid-1"),
        )
        .await;
        queue_add(&svc, "uid-1").await;
        let env = super::super::membership_queue::SvcEnv::new(svc.clone());
        let mut worker = Worker::default();
        let queue = svc.membership_queue.clone();
        assert_eq!(worker.step(&queue, &env).await, Step::Worked);
        assert_eq!(intent_state(&svc).await, IntentState::Applied);
        let mut reqs = Vec::new();
        while let Ok(r) = rx.try_recv() {
            reqs.push(r);
        }
        let add = reqs
            .iter()
            .find(|r| r.starts_with("POST /rest/v1/rpc/add_person "))
            .expect("the add was sent");
        let lower = add.to_ascii_lowercase();
        assert!(
            add.contains(&format!("Bearer {}", signed_jwt("uid-1"))),
            "{add}"
        );
        assert!(lower.contains("content-profile: tenant_demo"), "{add}");
        assert!(
            add.contains(r#""email":"new@x.com""#) && add.contains(r#""role":"member""#),
            "{add}"
        );
    }

    #[tokio::test]
    async fn the_worker_sends_nothing_when_signed_out_or_as_another_account() {
        use nodespace_sync::membership_intents::IntentState;
        use nodespace_sync::membership_replay::Hold;
        use nodespace_sync::membership_worker::{Step, Worker};
        for (uid, want) in [(None, Hold::SignedOut), (Some("uid-2"), Hold::OtherAccount)] {
            let (svc, mut rx, _d) = replay_svc(
                vec![
                    ("my_tenant_memberships", "200 OK", ACTIVE_ROWS.into()),
                    ("add_person", "200 OK", "{}".into()),
                ],
                uid,
            )
            .await;
            queue_add(&svc, "uid-1").await;
            let env = super::super::membership_queue::SvcEnv::new(svc.clone());
            let queue = svc.membership_queue.clone();
            let got = Worker::default().step(&queue, &env).await;
            assert_eq!(got, Step::Waiting(want), "{uid:?}");
            assert_eq!(intent_state(&svc).await, IntentState::Pending);
            while let Ok(r) = rx.try_recv() {
                assert!(!r.contains("/rpc/add_person"), "{r}");
            }
        }
    }

    #[tokio::test]
    async fn a_removed_account_pauses_the_worker_and_the_status_is_read_once_a_minute() {
        use nodespace_sync::membership_worker::{Step, Worker};
        let (svc, mut rx, _d) = replay_svc(
            vec![(
                "my_tenant_memberships",
                "200 OK",
                r#"[{"tenant_id":"t","tenant_schema":"tenant_demo","status":"removed"}]"#.into(),
            )],
            Some("uid-1"),
        )
        .await;
        queue_add(&svc, "uid-1").await;
        let env = super::super::membership_queue::SvcEnv::new(svc.clone());
        let queue = svc.membership_queue.clone();
        let mut worker = Worker::default();
        assert_eq!(worker.step(&queue, &env).await, Step::Paused);
        // The removed account's change is gone; a new one is held the same way, from the
        // remembered status.
        queue_add(&svc, "uid-1").await;
        assert_eq!(worker.step(&queue, &env).await, Step::Paused);
        let mut status_reads = 0;
        while let Ok(r) = rx.try_recv() {
            assert!(!r.contains("/rpc/add_person"));
            if r.contains("/rpc/my_tenant_memberships") {
                status_reads += 1;
            }
        }
        assert_eq!(
            status_reads, 1,
            "the second step used the remembered status"
        );
    }

    #[tokio::test]
    async fn the_workspace_status_is_read_again_when_the_account_changes() {
        use nodespace_sync::membership_worker::ReplayEnv;
        let (svc, mut rx, _d) = replay_svc(
            vec![("my_tenant_memberships", "200 OK", ACTIVE_ROWS.into())],
            Some("uid-1"),
        )
        .await;
        let env = super::super::membership_queue::SvcEnv::new(svc.clone());
        let count = |rx: &mut mpsc::UnboundedReceiver<String>| {
            let mut n = 0;
            while let Ok(r) = rx.try_recv() {
                if r.contains("/rpc/my_tenant_memberships") {
                    n += 1;
                }
            }
            n
        };
        assert_eq!(env.session().await.signed_in_uid.as_deref(), Some("uid-1"));
        assert_eq!(count(&mut rx), 1);
        // The same account within the minute: remembered.
        env.session().await;
        assert_eq!(count(&mut rx), 0);
        // Another account signs in: it has a status of its own.
        svc.token_store
            .set(TokenEntry {
                access_token: signed_jwt("uid-2"),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;
        let view = env.session().await;
        assert_eq!(view.signed_in_uid.as_deref(), Some("uid-2"));
        assert_eq!(
            count(&mut rx),
            1,
            "the status was read again for the new account"
        );
    }

    #[tokio::test]
    async fn the_environment_sends_nothing_as_an_account_other_than_the_authors() {
        use nodespace_sync::membership_worker::{ReplayEnv, Sent};
        let (svc, mut rx, _d) =
            replay_svc(vec![("list_people", "200 OK", "[]".into())], Some("uid-2")).await;
        let env = super::super::membership_queue::SvcEnv::new(svc.clone());
        let sent = env
            .send(
                "uid-1",
                "tenant_demo",
                "list_people",
                &serde_json::json!({}),
            )
            .await;
        assert!(matches!(sent, Sent::NotSent));
        assert!(rx.try_recv().is_err(), "no request went out");
        // The author's own session sends.
        let sent = env
            .send(
                "uid-2",
                "tenant_demo",
                "list_people",
                &serde_json::json!({}),
            )
            .await;
        assert!(matches!(sent, Sent::Answer(_)));
        // Signed out: nothing is sent either.
        svc.token_store.clear().await;
        let sent = env
            .send(
                "uid-2",
                "tenant_demo",
                "list_people",
                &serde_json::json!({}),
            )
            .await;
        assert!(matches!(sent, Sent::NotSent));
    }

    #[tokio::test]
    async fn the_started_worker_replays_a_queued_change_and_stops_with_the_daemon() {
        use nodespace_sync::membership_intents::IntentState;
        let (svc, _rx, _d) = replay_svc(
            vec![
                ("my_tenant_memberships", "200 OK", ACTIVE_ROWS.into()),
                (
                    "add_person",
                    "200 OK",
                    r#"{"outcome":"added","email":"new@x.com","role":"member","person_node_id":"p-1"}"#.into(),
                ),
            ],
            Some("uid-1"),
        )
        .await;
        svc.start_membership_worker();
        // Nothing is queued yet: the task waits. Recording a change and waking it sends it.
        tokio::time::sleep(Duration::from_millis(100)).await;
        queue_add(&svc, "uid-1").await;
        svc.membership_queue.wake();
        let mut state = intent_state(&svc).await;
        for _ in 0..100 {
            if state == IntentState::Applied {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            state = intent_state(&svc).await;
        }
        assert_eq!(state, IntentState::Applied);
        svc.cancel.cancel();
    }

    // ---- recording membership changes through the gRPC calls ----

    fn drain(rx: &mut mpsc::UnboundedReceiver<String>) -> Vec<String> {
        let mut out = Vec::new();
        while let Ok(r) = rx.try_recv() {
            out.push(r);
        }
        out
    }

    fn rows_json(rows: &[(&str, &str, &str, bool, &str)]) -> String {
        let v: Vec<serde_json::Value> = rows
            .iter()
            .map(|(e, r, s, c, p)| {
                serde_json::json!({"email": e, "role": r, "status": s, "claimed": c, "person_node_id": p})
            })
            .collect();
        serde_json::to_string(&v).unwrap()
    }

    /// A signed-in service (as `uid-1`) with the replay worker running, pointed at a mock
    /// that serves the workspace status, the people list `rows` and `routes`. The cached list
    /// is primed by a real `list_people` call, as the People section does before it offers a
    /// control.
    async fn queue_rig(
        rows: &[(&str, &str, &str, bool, &str)],
        routes: Vec<(&'static str, &'static str, String)>,
    ) -> (
        CloudSyncSvc,
        mpsc::UnboundedReceiver<String>,
        tempfile::TempDir,
    ) {
        let mut all = vec![
            ("my_tenant_memberships", "200 OK", ACTIVE_ROWS.to_string()),
            ("list_people", "200 OK", rows_json(rows)),
        ];
        all.extend(routes);
        let (svc, mut rx, dir) = replay_svc(all, Some("uid-1")).await;
        svc.list_people(Request::new(ListPeopleRequest {}))
            .await
            .expect("the list primes the cache");
        svc.start_membership_worker();
        drain(&mut rx);
        (svc, rx, dir)
    }

    fn request_to<'a>(reqs: &'a [String], rpc: &str) -> &'a String {
        reqs.iter()
            .find(|r| r.starts_with(&format!("POST /rest/v1/rpc/{rpc} ")))
            .unwrap_or_else(|| panic!("no request to {rpc}: {reqs:?}"))
    }

    fn calls_to(reqs: &[String], rpc: &str) -> usize {
        reqs.iter()
            .filter(|r| r.starts_with(&format!("POST /rest/v1/rpc/{rpc} ")))
            .count()
    }

    fn add_req(email: &str, role: &str) -> Request<AddPersonRequest> {
        Request::new(AddPersonRequest {
            email: email.into(),
            role: role.into(),
            ..Default::default()
        })
    }

    #[tokio::test]
    async fn add_person_is_recorded_sent_by_the_worker_and_answers_with_the_outcome() {
        let (svc, mut rx, _d) = queue_rig(
            &[],
            vec![(
                "add_person",
                "200 OK",
                r#"{"outcome":"added","email":"ann@b.com","role":"member","person_node_id":"p-1"}"#
                    .into(),
            )],
        )
        .await;
        // Surrounding whitespace is trimmed; case is not folded.
        let resp = svc
            .add_person(add_req("  A@B.com ", "member"))
            .await
            .expect("add_person succeeds")
            .into_inner();
        assert_eq!(
            (
                resp.outcome.as_str(),
                resp.email.as_str(),
                resp.role.as_str(),
                resp.intent_state.as_str()
            ),
            ("added", "ann@b.com", "member", "applied")
        );
        // The cloud's own answer is what comes back: its normalised address and the person.
        assert_eq!(resp.person_node_id, "p-1");
        assert!(!resp.intent_id.is_empty());
        let reqs = drain(&mut rx);
        assert_eq!(calls_to(&reqs, "add_person"), 1);
        let add = request_to(&reqs, "add_person");
        assert!(
            add.contains(r#""email":"A@B.com""#) && add.contains(r#""role":"member""#),
            "{add}"
        );
        assert!(
            add.contains(&format!("Bearer {}", signed_jwt("uid-1"))),
            "the caller's own token: {add}"
        );
        assert!(
            add.to_ascii_lowercase()
                .contains("content-profile: tenant_demo"),
            "{add}"
        );
        // The result was shown to the caller: the stored record no longer holds the address.
        let db = svc.active_or_default_db_id().await;
        let store = svc.membership_queue.lock(&db, Utc::now()).await.unwrap();
        let i = store.get(&resp.intent_id).unwrap();
        assert!(i.target_address.is_none() && i.result_shown_at.is_some());
    }

    async fn add_refusal(status_line: &'static str, code: &str, message: &str) -> Status {
        // The list shows a@b.com as a member, as the cache primed by the People section would.
        let (svc, _rx, _d) = queue_rig(
            &[("a@b.com", "member", "active", true, "p-a")],
            vec![("add_person", status_line, pg_error(code, message))],
        )
        .await;
        svc.add_person(add_req("a@b.com", "tenant_admin"))
            .await
            .expect_err("a database refusal is an error, never a partial success")
    }

    #[tokio::test]
    async fn add_person_refusals_map_to_clear_statuses() {
        let e = add_refusal(
            "403 Forbidden",
            "42501",
            "only the workspace owner may add a tenant admin",
        )
        .await;
        assert_eq!(e.code(), tonic::Code::PermissionDenied);
        assert!(
            e.message()
                .contains("only the workspace owner may add a tenant admin"),
            "{}",
            e.message()
        );
        // The person is already there: the answer says so and the list is read to tell which role.
        for (line, code, msg) in [
            (
                "409 Conflict",
                "23505",
                "that email is already a person in this workspace",
            ),
            (
                "400 Bad Request",
                "22023",
                "that address already belongs to a person in this workspace",
            ),
        ] {
            let e = add_refusal(line, code, msg).await;
            assert_eq!(e.code(), tonic::Code::AlreadyExists, "{code}");
            assert_eq!(e.message(), "This person is already in the workspace.");
        }
        let e = add_refusal(
            "400 Bad Request",
            "22023",
            "a valid email address is required",
        )
        .await;
        assert_eq!(e.code(), tonic::Code::InvalidArgument);
        assert_eq!(e.message(), "Enter a valid email address.");
        let e = add_refusal(
            "400 Bad Request",
            "22023",
            "role must be member or tenant_admin",
        )
        .await;
        assert_eq!(e.code(), tonic::Code::InvalidArgument);
        assert_eq!(e.message(), "role must be member or tenant_admin");
    }

    #[tokio::test]
    async fn a_standing_refusal_keeps_its_hint_on_the_error() {
        let body =
            serde_json::json!({"code":"42501","message":"not an admin","hint":"access_refused"})
                .to_string();
        let (svc, _rx, _d) = queue_rig(&[], vec![("add_person", "403 Forbidden", body)]).await;
        let e = svc
            .add_person(add_req("a@b.com", "member"))
            .await
            .unwrap_err();
        assert_eq!(e.code(), tonic::Code::PermissionDenied);
        assert_eq!(
            e.metadata()
                .get(super::REFUSAL_HINT_METADATA_KEY)
                .and_then(|v| v.to_str().ok()),
            Some("access_refused")
        );
    }

    #[tokio::test]
    async fn a_retryable_answer_leaves_the_change_queued_and_says_so() {
        for (line, body) in [
            ("503 Service Unavailable", String::new()),
            ("429 Too Many Requests", String::new()),
            ("401 Unauthorized", pg_error("PGRST301", "JWT expired")),
        ] {
            let (svc, _rx, _d) = queue_rig(&[], vec![("add_person", line, body)]).await;
            let started = std::time::Instant::now();
            let resp = svc
                .add_person(add_req("a@b.com", "member"))
                .await
                .expect(line)
                .into_inner();
            assert_eq!(resp.outcome, "queued", "{line}");
            assert_eq!(resp.intent_state, "pending", "{line}");
            // A failed attempt is enough to answer: it does not wait out the whole window.
            assert!(started.elapsed() < Duration::from_secs(2), "{line}");
            let db = svc.active_or_default_db_id().await;
            let store = svc.membership_queue.lock(&db, Utc::now()).await.unwrap();
            let i = store.get(&resp.intent_id).unwrap();
            assert_eq!(
                i.state,
                nodespace_sync::membership_intents::IntentState::Pending
            );
            assert_eq!(i.retries, 1);
        }
    }

    #[tokio::test]
    async fn the_same_key_is_one_change_and_sends_once() {
        let (svc, mut rx, _d) = queue_rig(
            &[],
            vec![("add_person", "200 OK", r#"{"outcome":"added"}"#.into())],
        )
        .await;
        let mk = || {
            Request::new(AddPersonRequest {
                email: "a@b.com".into(),
                role: "member".into(),
                intent_id: "key-1".into(),
            })
        };
        let first = svc.add_person(mk()).await.unwrap().into_inner();
        let second = svc.add_person(mk()).await.unwrap().into_inner();
        assert_eq!(first.intent_id, "key-1");
        assert_eq!(second.intent_id, "key-1");
        assert_eq!(calls_to(&drain(&mut rx), "add_person"), 1);
        // The same key for a different change is refused.
        let e = svc
            .add_person(Request::new(AddPersonRequest {
                email: "a@b.com".into(),
                role: "tenant_admin".into(),
                intent_id: "key-1".into(),
            }))
            .await
            .unwrap_err();
        assert_eq!(e.code(), tonic::Code::InvalidArgument);
    }

    #[tokio::test]
    async fn remove_person_reads_the_list_then_removes_and_answers_with_the_outcome() {
        let (svc, mut rx, _d) = queue_rig(
            &[("a@b.com", "member", "active", true, "p-1")],
            vec![(
                "remove_person",
                "200 OK",
                r#"{"outcome":"removed","email":"a@b.com","person_node_id":"p-1"}"#.into(),
            )],
        )
        .await;
        let resp = svc
            .remove_person(Request::new(RemovePersonRequest {
                email: " a@b.com".into(),
                ..Default::default()
            }))
            .await
            .expect("remove_person succeeds")
            .into_inner();
        assert_eq!(
            (
                resp.outcome.as_str(),
                resp.person_node_id.as_str(),
                resp.intent_state.as_str()
            ),
            ("removed", "p-1", "applied")
        );
        let reqs = drain(&mut rx);
        let pos = |rpc: &str| {
            reqs.iter()
                .position(|r| r.starts_with(&format!("POST /rest/v1/rpc/{rpc} ")))
                .unwrap()
        };
        assert!(
            pos("list_people") < pos("remove_person"),
            "the list is read first"
        );
        assert!(request_to(&reqs, "remove_person").contains(r#""email":"a@b.com""#));
    }

    #[tokio::test]
    async fn remove_person_refusals_and_already_gone_people() {
        // A refusal is the error it always was.
        let (svc, _rx, _d) = queue_rig(
            &[("a@b.com", "member", "active", true, "p-1")],
            vec![(
                "remove_person",
                "403 Forbidden",
                pg_error(
                    "42501",
                    "only an active owner or tenant admin may remove a person",
                ),
            )],
        )
        .await;
        let e = svc
            .remove_person(Request::new(RemovePersonRequest {
                email: "a@b.com".into(),
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(e.code(), tonic::Code::PermissionDenied);
        // The cloud has no such person: the person is gone, which is what was asked.
        let (svc, _rx, _d) = queue_rig(
            &[("a@b.com", "member", "active", true, "p-1")],
            vec![(
                "remove_person",
                "404 Not Found",
                pg_error("P0002", "no such person in this workspace"),
            )],
        )
        .await;
        let r = svc
            .remove_person(Request::new(RemovePersonRequest {
                email: "a@b.com".into(),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(r.outcome, "already_removed");
        // Already removed according to the list: nothing is sent.
        let (svc, mut rx, _d) =
            queue_rig(&[("a@b.com", "member", "removed", true, "p-1")], vec![]).await;
        let r = svc
            .remove_person(Request::new(RemovePersonRequest {
                email: "a@b.com".into(),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            (r.outcome.as_str(), r.intent_state.as_str()),
            ("already_removed", "applied")
        );
        assert_eq!(calls_to(&drain(&mut rx), "remove_person"), 0);
    }

    #[tokio::test]
    async fn a_removal_of_someone_who_changed_since_the_list_waits_for_the_author() {
        // The cloud now says Ann is an admin (what the worker reads); the list the author saw
        // said member (what the cache holds).
        let (svc, mut rx, _d) = queue_rig(
            &[("a@b.com", "tenant_admin", "active", true, "p-1")],
            vec![("remove_person", "200 OK", r#"{"outcome":"removed"}"#.into())],
        )
        .await;
        let db = svc.active_or_default_db_id().await;
        let schema = svc.active_schema().await;
        membership_read_cache::record_people(
            &svc.state_root,
            "uid-1",
            &db,
            &schema,
            "uid-1",
            vec![PersonRow {
                email: "a@b.com".into(),
                role: "member".into(),
                status: "active".into(),
                claimed: true,
                person_node_id: "p-1".into(),
            }],
            Utc::now(),
        )
        .unwrap();
        let resp = svc
            .remove_person(Request::new(RemovePersonRequest {
                email: "a@b.com".into(),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            (resp.outcome.as_str(), resp.intent_state.as_str()),
            ("needs_confirmation", "needs_confirmation")
        );
        assert_eq!(
            calls_to(&drain(&mut rx), "remove_person"),
            0,
            "nothing was removed"
        );
        // "Send anyway" sends it.
        let confirmed = svc
            .confirm_intent(Request::new(IntentRef {
                intent_id: resp.intent_id.clone(),
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(confirmed.state, "pending");
        for _ in 0..60 {
            let list = svc
                .list_intents(Request::new(ListIntentsRequest {}))
                .await
                .unwrap()
                .into_inner();
            if list.intents.iter().any(|i| i.state == "applied") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(calls_to(&drain(&mut rx), "remove_person"), 1);
    }

    #[tokio::test]
    async fn re_adding_a_removed_person_records_the_person_id_the_cached_list_knew() {
        let (svc, _rx, _d) = queue_rig(
            &[("a@b.com", "member", "removed", true, "p-1")],
            vec![(
                "add_person",
                "200 OK",
                r#"{"outcome":"reactivated"}"#.into(),
            )],
        )
        .await;
        let resp = svc
            .add_person(add_req("A@b.com", "member"))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(resp.outcome, "reactivated");
        assert_eq!(
            resp.person_node_id, "p-1",
            "the answer names the person the list knew"
        );
        let db = svc.active_or_default_db_id().await;
        let store = svc.membership_queue.lock(&db, Utc::now()).await.unwrap();
        let i = store.get(&resp.intent_id).unwrap();
        assert_eq!(i.subject_person_id.as_deref(), Some("p-1"));
        // The base is what the author saw.
        assert_eq!(i.base.as_ref().map(|b| b.status.as_str()), Some("removed"));
    }

    #[tokio::test]
    async fn a_role_change_for_someone_the_cloud_no_longer_lists_is_refused_as_not_found() {
        // The cache (what the author saw) has her; the cloud's list no longer does.
        let (svc, mut rx, _d) =
            queue_rig(&[], vec![("set_tenant_role", "200 OK", "null".into())]).await;
        let (db, schema) = (
            svc.active_or_default_db_id().await,
            svc.active_schema().await,
        );
        membership_read_cache::record_people(
            &svc.state_root,
            "uid-1",
            &db,
            &schema,
            "uid-1",
            vec![PersonRow {
                email: "x@y.com".into(),
                role: "member".into(),
                status: "active".into(),
                claimed: true,
                person_node_id: "p-gone".into(),
            }],
            Utc::now(),
        )
        .unwrap();
        let e = svc
            .set_person_role(Request::new(SetPersonRoleRequest {
                person_id: "p-gone".into(),
                role: "tenant_admin".into(),
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(e.code(), tonic::Code::NotFound);
        assert_eq!(calls_to(&drain(&mut rx), "set_tenant_role"), 0);
    }

    #[tokio::test]
    async fn set_person_role_sends_the_person_and_role_and_refuses_the_unsigned() {
        let (svc, mut rx, _d) = queue_rig(
            &[
                ("x@y.com", "member", "active", true, "person-9"),
                ("u@y.com", "member", "active", false, "person-2"),
            ],
            vec![("set_tenant_role", "200 OK", "null".into())],
        )
        .await;
        let resp = svc
            .set_person_role(Request::new(SetPersonRoleRequest {
                person_id: "person-9".into(),
                role: "tenant_admin".into(),
                ..Default::default()
            }))
            .await
            .expect("set_person_role succeeds")
            .into_inner();
        assert_eq!(
            (resp.detail.as_str(), resp.intent_state.as_str()),
            ("ok", "applied")
        );
        let reqs = drain(&mut rx);
        let sent = request_to(&reqs, "set_tenant_role");
        assert!(
            sent.contains(r#""p_person":"person-9""#)
                && sent.contains(r#""p_role":"tenant_admin""#),
            "{sent}"
        );
        // A person who has not signed in has no role to change: refused before anything is queued.
        let e = svc
            .set_person_role(Request::new(SetPersonRoleRequest {
                person_id: "person-2".into(),
                role: "member".into(),
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(e.code(), tonic::Code::FailedPrecondition);
        let db = svc.active_or_default_db_id().await;
        assert_eq!(
            svc.membership_queue
                .lock(&db, Utc::now())
                .await
                .unwrap()
                .list()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn set_person_role_by_a_non_owner_is_refused() {
        let (svc, _rx, _d) = queue_rig(
            &[("x@y.com", "member", "active", true, "p-1")],
            vec![(
                "set_tenant_role",
                "403 Forbidden",
                pg_error("42501", "only the workspace owner may change roles"),
            )],
        )
        .await;
        let e = svc
            .set_person_role(Request::new(SetPersonRoleRequest {
                person_id: "p-1".into(),
                role: "tenant_admin".into(),
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(e.code(), tonic::Code::PermissionDenied);
    }

    #[tokio::test]
    async fn remove_from_workspace_sends_the_person_id_and_maps_its_refusals() {
        let (svc, mut rx, _d) = queue_rig(
            &[("a@b.com", "member", "active", true, "person-pending")],
            vec![("remove_from_tenant", "200 OK", "null".into())],
        )
        .await;
        let resp = svc
            .remove_from_workspace(Request::new(RemoveFromWorkspaceRequest {
                person_id: "person-pending".into(),
                ..Default::default()
            }))
            .await
            .expect("remove_from_tenant succeeds")
            .into_inner();
        assert_eq!(resp.detail, "ok");
        assert!(request_to(&drain(&mut rx), "remove_from_tenant")
            .contains(r#""p_person":"person-pending""#));
        for (line, code, want) in [("403 Forbidden", "42501", tonic::Code::PermissionDenied)] {
            let (svc, _rx, _d) = queue_rig(
                &[("a@b.com", "member", "active", true, "person-x")],
                vec![("remove_from_tenant", line, pg_error(code, "cloud said no"))],
            )
            .await;
            let e = svc
                .remove_from_workspace(Request::new(RemoveFromWorkspaceRequest {
                    person_id: "person-x".into(),
                    ..Default::default()
                }))
                .await
                .unwrap_err();
            assert_eq!(e.code(), want);
        }
        // No identity for that person: that can be a person who never signed in, whose
        // allow-list entry is still active, so it is a refusal and not "already removed".
        let (svc, _rx, _d) = queue_rig(
            &[("a@b.com", "member", "active", true, "person-x")],
            vec![(
                "remove_from_tenant",
                "404 Not Found",
                pg_error("P0002", "no identity"),
            )],
        )
        .await;
        let e = svc
            .remove_from_workspace(Request::new(RemoveFromWorkspaceRequest {
                person_id: "person-x".into(),
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(e.code(), tonic::Code::NotFound);
    }

    #[tokio::test]
    async fn leave_workspace_sends_no_arguments_and_keeps_the_database_text_on_refusal() {
        let (svc, mut rx, _d) =
            queue_rig(&[], vec![("leave_tenant", "200 OK", "null".into())]).await;
        let resp = svc
            .leave_workspace(Request::new(LeaveWorkspaceRequest::default()))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(resp.detail, "ok");
        let reqs = drain(&mut rx);
        assert!(request_to(&reqs, "leave_tenant").trim_end().ends_with("{}"));
        let (svc, _rx, _d) = queue_rig(
            &[],
            vec![(
                "leave_tenant",
                "403 Forbidden",
                pg_error("42501", "transfer ownership before leaving the tenant"),
            )],
        )
        .await;
        let e = svc
            .leave_workspace(Request::new(LeaveWorkspaceRequest::default()))
            .await
            .unwrap_err();
        assert_eq!(e.code(), tonic::Code::PermissionDenied);
        let (svc, _rx, _d) = queue_rig(
            &[],
            vec![(
                "leave_tenant",
                "409 Conflict",
                pg_error("23505", "duplicate thing"),
            )],
        )
        .await;
        let e = svc
            .leave_workspace(Request::new(LeaveWorkspaceRequest::default()))
            .await
            .unwrap_err();
        assert_eq!(e.code(), tonic::Code::AlreadyExists);
        assert_eq!(e.message(), "duplicate thing");
        // No identity row: a refusal, not "already left".
        let (svc, _rx, _d) = queue_rig(
            &[],
            vec![(
                "leave_tenant",
                "404 Not Found",
                pg_error("P0002", "no identity"),
            )],
        )
        .await;
        let e = svc
            .leave_workspace(Request::new(LeaveWorkspaceRequest::default()))
            .await
            .unwrap_err();
        assert_eq!(e.code(), tonic::Code::NotFound);
    }

    /// Put an intent straight into the queue (no worker, no wait).
    async fn put_intent(
        svc: &CloudSyncSvc,
        id: &str,
        author: &str,
        address: &str,
        state: nodespace_sync::membership_intents::IntentState,
    ) {
        use nodespace_sync::membership_intents::{IntentKind, NewIntent};
        let (db, schema) = (
            svc.active_or_default_db_id().await,
            svc.active_schema().await,
        );
        let mut store = svc.membership_queue.lock(&db, Utc::now()).await.unwrap();
        store
            .enqueue(
                NewIntent {
                    intent_id: id.into(),
                    kind: IntentKind::AddPerson,
                    target_address: Some(address.into()),
                    target_person_id: None,
                    role: Some("member".into()),
                    author_uid: author.into(),
                    author_person_id: None,
                    subject_person_id: None,
                    schema,
                    base: None,
                },
                Utc::now(),
            )
            .unwrap();
        use nodespace_sync::membership_intents::IntentState as S;
        let now = Utc::now();
        match state {
            S::Pending => {}
            S::Sending => {
                store.transition(id, S::Sending, None, now).unwrap();
            }
            S::NeedsConfirmation => {
                store.hold(id, "too_old").unwrap();
            }
            other => {
                store.transition(id, other, None, now).unwrap();
            }
        }
    }

    fn ref_of(id: &str) -> Request<IntentRef> {
        Request::new(IntentRef {
            intent_id: id.into(),
        })
    }

    #[tokio::test]
    async fn the_queue_lists_only_the_signed_in_accounts_changes_and_all_when_signed_out() {
        use nodespace_sync::membership_intents::IntentState as S;
        let (svc, _rx, _d) = replay_svc(vec![], Some("uid-1")).await;
        put_intent(&svc, "mine", "uid-1", "a@b.com", S::Pending).await;
        put_intent(&svc, "theirs", "uid-2", "c@b.com", S::Pending).await;
        let list = svc
            .list_intents(Request::new(ListIntentsRequest {}))
            .await
            .unwrap()
            .into_inner();
        let ids: Vec<_> = list.intents.iter().map(|i| i.intent_id.as_str()).collect();
        assert_eq!(ids, vec!["mine"]);
        assert_eq!(list.intents[0].kind, "add_person");
        assert_eq!(list.intents[0].target_address, "a@b.com");
        assert_eq!(list.intents[0].state, "pending");
        svc.token_store.clear().await;
        let list = svc
            .list_intents(Request::new(ListIntentsRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            list.intents.len(),
            2,
            "signed out, the person can be told changes are waiting"
        );
    }

    #[tokio::test]
    async fn only_the_author_can_cancel_confirm_or_discard_and_a_sending_change_cannot_be_cancelled(
    ) {
        use nodespace_sync::membership_intents::IntentState as S;
        let (svc, _rx, _d) = replay_svc(vec![], Some("uid-1")).await;
        put_intent(&svc, "p", "uid-1", "a@b.com", S::Pending).await;
        put_intent(&svc, "s", "uid-1", "b@b.com", S::Sending).await;
        put_intent(&svc, "h", "uid-1", "c@b.com", S::NeedsConfirmation).await;
        put_intent(&svc, "f", "uid-1", "d@b.com", S::Applied).await;
        put_intent(&svc, "other", "uid-2", "e@b.com", S::Pending).await;
        // Someone else's change.
        for e in [
            svc.cancel_intent(ref_of("other")).await.unwrap_err(),
            svc.confirm_intent(ref_of("other")).await.unwrap_err(),
            svc.discard_intent(ref_of("other")).await.unwrap_err(),
        ] {
            assert_eq!(e.code(), tonic::Code::PermissionDenied);
        }
        assert_eq!(
            svc.cancel_intent(ref_of("nope")).await.unwrap_err().code(),
            tonic::Code::NotFound
        );
        // Sending: cannot be cancelled.
        let e = svc.cancel_intent(ref_of("s")).await.unwrap_err();
        assert_eq!(e.code(), tonic::Code::FailedPrecondition);
        assert!(e.message().contains("being sent"), "{}", e.message());
        // Finished: nothing to cancel.
        assert_eq!(
            svc.cancel_intent(ref_of("f")).await.unwrap_err().code(),
            tonic::Code::FailedPrecondition
        );
        // Pending and held ones cancel.
        assert_eq!(
            svc.cancel_intent(ref_of("p"))
                .await
                .unwrap()
                .into_inner()
                .state,
            "cancelled"
        );
        assert_eq!(
            svc.cancel_intent(ref_of("h"))
                .await
                .unwrap()
                .into_inner()
                .state,
            "cancelled"
        );
        // Signed out: nothing can be changed.
        svc.token_store.clear().await;
        assert_eq!(
            svc.cancel_intent(ref_of("s")).await.unwrap_err().code(),
            tonic::Code::Unauthenticated
        );
    }

    #[tokio::test]
    async fn discard_drops_a_held_change_and_marks_a_finished_one_seen() {
        use nodespace_sync::membership_intents::IntentState as S;
        let (svc, _rx, _d) = replay_svc(vec![], Some("uid-1")).await;
        put_intent(&svc, "h", "uid-1", "c@b.com", S::NeedsConfirmation).await;
        put_intent(&svc, "f", "uid-1", "d@b.com", S::Refused).await;
        put_intent(&svc, "p", "uid-1", "e@b.com", S::Pending).await;
        assert_eq!(
            svc.discard_intent(ref_of("h"))
                .await
                .unwrap()
                .into_inner()
                .state,
            "cancelled"
        );
        let seen = svc.discard_intent(ref_of("f")).await.unwrap().into_inner();
        assert!(
            seen.result_shown && seen.target_address.is_empty(),
            "the address is dropped once seen"
        );
        // A change still waiting to be sent is cancelled, not discarded.
        assert_eq!(
            svc.discard_intent(ref_of("p")).await.unwrap_err().code(),
            tonic::Code::FailedPrecondition
        );
    }

    #[tokio::test]
    async fn confirming_a_change_that_is_not_held_is_refused() {
        use nodespace_sync::membership_intents::IntentState as S;
        let (svc, _rx, _d) = replay_svc(vec![], Some("uid-1")).await;
        put_intent(&svc, "p", "uid-1", "a@b.com", S::Pending).await;
        assert!(svc.confirm_intent(ref_of("p")).await.is_err());
    }

    #[tokio::test]
    async fn the_watch_sends_the_queue_now_and_again_after_each_change() {
        use nodespace_sync::membership_intents::IntentState as S;
        use tokio_stream::StreamExt;
        let (svc, _rx, _d) = replay_svc(vec![], Some("uid-1")).await;
        let mut stream = svc
            .watch_intents(Request::new(WatchIntentsRequest {}))
            .await
            .unwrap()
            .into_inner();
        let first = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(first.intents.is_empty());
        put_intent(&svc, "a", "uid-1", "a@b.com", S::Pending).await;
        svc.membership_queue.notify_changed();
        let next = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(next.intents.len(), 1);
        // The stream ends when the daemon stops serving.
        svc.serving_ended.cancel();
        let end = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .unwrap();
        assert!(end.is_none());
    }

    #[tokio::test]
    async fn an_add_then_a_removal_of_the_same_address_before_sending_cancel_each_other() {
        // No worker runs, so the add never leaves the device (the call waits out its window).
        let (svc, _rx, _d) = replay_svc(vec![], Some("uid-1")).await;
        let added = svc
            .add_person(add_req("Bob@x.com", "member"))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            (added.outcome.as_str(), added.intent_state.as_str()),
            ("queued", "pending")
        );
        let rm = || {
            Request::new(RemovePersonRequest {
                email: "bob@x.com".into(),
                intent_id: "rm-key".into(),
            })
        };
        let removed = svc.remove_person(rm()).await.unwrap().into_inner();
        assert_eq!(
            (removed.outcome.as_str(), removed.intent_state.as_str()),
            ("cancelled", "cancelled")
        );
        assert_eq!(
            removed.intent_id, "rm-key",
            "the removal is recorded under its own key"
        );
        let list = svc
            .list_intents(Request::new(ListIntentsRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(list.intents.len(), 2);
        assert!(list.intents.iter().all(|i| i.state == "cancelled"));
        assert!(list.intents.iter().any(|i| i.intent_id == added.intent_id));
        // A retry of the removal's key gets the same answer and records nothing new.
        let again = svc.remove_person(rm()).await.unwrap().into_inner();
        assert_eq!(
            (again.outcome.as_str(), again.intent_id.as_str()),
            ("cancelled", "rm-key")
        );
        let list = svc
            .list_intents(Request::new(ListIntentsRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(list.intents.len(), 2);
    }

    #[tokio::test]
    async fn the_same_change_clicked_twice_without_a_key_is_one_change() {
        // No worker: the first call waits out its window and is queued.
        let (svc, _rx, _d) = replay_svc(vec![], Some("uid-1")).await;
        let first = svc
            .add_person(add_req("Bob@x.com", "member"))
            .await
            .unwrap()
            .into_inner();
        let second = svc
            .add_person(add_req(" bob@x.com ", "member"))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(first.intent_id, second.intent_id);
        let other_role = svc
            .add_person(add_req("bob@x.com", "tenant_admin"))
            .await
            .unwrap()
            .into_inner();
        assert_ne!(
            first.intent_id, other_role.intent_id,
            "a different change is its own change"
        );
        let list = svc
            .list_intents(Request::new(ListIntentsRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(list.intents.len(), 2);
    }

    #[tokio::test]
    async fn the_same_change_from_another_account_is_its_own_change() {
        let (svc, _rx, _d) = replay_svc(vec![], Some("uid-1")).await;
        let first = svc
            .add_person(add_req("bob@x.com", "member"))
            .await
            .unwrap()
            .into_inner();
        svc.token_store
            .set(TokenEntry {
                access_token: signed_jwt("uid-2"),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;
        let second = svc
            .add_person(add_req("bob@x.com", "member"))
            .await
            .unwrap()
            .into_inner();
        assert_ne!(
            first.intent_id, second.intent_id,
            "another account's identical change is not folded into the first account's"
        );
    }

    /// A one-shot mock that holds its answer until `release` fires.
    async fn mock_http_held(
        body: String,
    ) -> (
        String,
        tokio::sync::oneshot::Sender<()>,
        tokio::sync::oneshot::Receiver<()>,
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let (seen_tx, seen_rx) = tokio::sync::oneshot::channel::<()>();
        tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = vec![0u8; 4096];
                let _ = sock.read(&mut buf).await;
                let _ = seen_tx.send(());
                let _ = release_rx.await;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });
        (format!("http://{addr}"), release_tx, seen_rx)
    }

    #[tokio::test]
    async fn a_read_is_cached_under_the_account_whose_token_made_it_even_if_another_signs_in_mid_read(
    ) {
        for roster in [false, true] {
            let (base, release, seen) = mock_http_held(people_body()).await;
            let (mut svc, _dir) = make_test_svc().await;
            svc.config.base_url = base;
            svc.token_store
                .set(TokenEntry {
                    access_token: signed_jwt("uid-1"),
                    refresh_token: Some("rt".into()),
                    expires_at: Utc::now() + ChronoDuration::hours(1),
                })
                .await;
            let svc = std::sync::Arc::new(svc);
            let call = {
                let svc = svc.clone();
                tokio::spawn(async move {
                    if roster {
                        svc.list_tenant_members(Request::new(ListTenantMembersRequest {}))
                            .await
                            .map(|_| ())
                    } else {
                        svc.list_people(Request::new(ListPeopleRequest {}))
                            .await
                            .map(|_| ())
                    }
                })
            };
            seen.await.unwrap();
            // Another account signs in while the call is in flight.
            svc.token_store
                .set(TokenEntry {
                    access_token: signed_jwt("uid-2"),
                    refresh_token: Some("rt".into()),
                    expires_at: Utc::now() + ChronoDuration::hours(1),
                })
                .await;
            release.send(()).unwrap();
            // The roster body is a people-shaped list; it decodes either way.
            let _ = call.await.unwrap();
            let db = svc.active_or_default_db_id().await;
            let schema = svc.active_schema().await;
            let load = |acct: &str| {
                membership_read_cache::load(&svc.state_root, acct, &db, &schema, acct).unwrap()
            };
            let (one, two) = (load("uid-1"), load("uid-2"));
            assert!(
                one.people.is_some() || one.roster.is_some(),
                "filed under the account that made the read (roster={roster})"
            );
            assert!(
                two.people.is_none() && two.roster.is_none(),
                "nothing filed under the account that signed in later (roster={roster})"
            );
        }
    }

    #[tokio::test]
    async fn a_repeat_of_a_refused_call_after_its_result_was_seen_is_refused_the_same_way() {
        let (svc, _rx, _d) = queue_rig(
            &[],
            vec![(
                "add_person",
                "403 Forbidden",
                pg_error("42501", "only the owner may add a tenant admin"),
            )],
        )
        .await;
        let req = || {
            Request::new(AddPersonRequest {
                email: "a@b.com".into(),
                role: "tenant_admin".into(),
                intent_id: "k".into(),
            })
        };
        let first = svc.add_person(req()).await.unwrap_err();
        assert_eq!(first.code(), tonic::Code::PermissionDenied);
        assert!(first.message().contains("only the owner"));
        // The result was shown, so the record dropped the cloud's text: the repeat still
        // refuses, with the same code and a plain text.
        let again = svc.add_person(req()).await.unwrap_err();
        assert_eq!(again.code(), tonic::Code::PermissionDenied);
        assert!(!again.message().is_empty());
    }

    #[tokio::test]
    async fn a_signed_out_caller_gets_no_addresses_from_the_queue_or_the_cached_lists() {
        use nodespace_sync::membership_intents::IntentState as S;
        use tokio_stream::StreamExt;
        let (svc, _rx, _d) = replay_svc(
            vec![(
                "list_people",
                "200 OK",
                rows_json(&[("a@b.com", "owner", "active", true, "p-1")]),
            )],
            Some("uid-1"),
        )
        .await;
        svc.list_people(Request::new(ListPeopleRequest {}))
            .await
            .unwrap();
        put_intent(&svc, "i1", "uid-1", "secret@b.com", S::Refused).await;
        // Signed in: the details.
        let list = svc
            .list_intents(Request::new(ListIntentsRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(list.intents[0].target_address, "secret@b.com");
        svc.token_store.clear().await;
        // Signed out: the state and counts, nothing about the people.
        let list = svc
            .list_intents(Request::new(ListIntentsRequest {}))
            .await
            .unwrap()
            .into_inner();
        let i = &list.intents[0];
        assert_eq!(
            (i.intent_id.as_str(), i.kind.as_str(), i.state.as_str()),
            ("i1", "add_person", "refused")
        );
        assert!(i.target_address.is_empty() && i.target_person_id.is_empty() && i.role.is_empty());
        assert!(i.result_message.is_empty() && i.result_outcome.is_empty());
        let mut stream = svc
            .watch_intents(Request::new(WatchIntentsRequest {}))
            .await
            .unwrap()
            .into_inner();
        let first = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(first.intents[0].target_address.is_empty());
        // The saved people lists need a signed-in account.
        let e = svc
            .get_cached_people(Request::new(GetCachedPeopleRequest {}))
            .await
            .unwrap_err();
        assert_eq!(e.code(), tonic::Code::Unauthenticated);
        // Another account sees none of the first one's lists.
        svc.token_store
            .set(TokenEntry {
                access_token: signed_jwt("uid-2"),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;
        let theirs = svc
            .get_cached_people(Request::new(GetCachedPeopleRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert!(!theirs.has_people && !theirs.has_roster);
    }

    #[tokio::test]
    async fn a_full_queue_refuses_with_a_plain_message() {
        use nodespace_sync::membership_intents::{IntentState as S, MAX_OPEN_INTENTS};
        let (svc, _rx, _d) = replay_svc(vec![], Some("uid-1")).await;
        for n in 0..MAX_OPEN_INTENTS {
            put_intent(
                &svc,
                &format!("i{n}"),
                "uid-1",
                &format!("p{n}@x.com"),
                S::Pending,
            )
            .await;
        }
        let e = svc
            .add_person(add_req("late@x.com", "member"))
            .await
            .unwrap_err();
        assert_eq!(e.code(), tonic::Code::ResourceExhausted);
        assert!(
            e.message().contains("waiting to be sent"),
            "{}",
            e.message()
        );
    }

    #[tokio::test]
    async fn the_cached_people_come_back_with_their_age() {
        let (svc, _rx, _d) = replay_svc(
            vec![
                ("list_people", "200 OK", rows_json(&[("a@b.com", "owner", "active", true, "p-1")])),
                ("list_tenant_members", "200 OK", r#"[{"person_node_id":"p-1","email":"a@b.com","role":"owner","status":"active"}]"#.into()),
            ],
            Some("uid-1"),
        )
        .await;
        let empty = svc
            .get_cached_people(Request::new(GetCachedPeopleRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert!(!empty.has_people && !empty.has_roster);
        let before = Utc::now().timestamp_millis();
        svc.list_people(Request::new(ListPeopleRequest {}))
            .await
            .unwrap();
        let got = svc
            .get_cached_people(Request::new(GetCachedPeopleRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert!(got.has_people && !got.has_roster);
        assert!(got.people_read_at_ms >= before);
        assert_eq!(got.people[0].email, "a@b.com");
        svc.list_tenant_members(Request::new(ListTenantMembersRequest {}))
            .await
            .unwrap();
        let got = svc
            .get_cached_people(Request::new(GetCachedPeopleRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert!(got.has_roster);
        assert_eq!(got.roster[0].person_id, "p-1");
    }

    #[tokio::test]
    async fn the_generic_membership_path_reads_a_retryable_answer_as_unavailable() {
        let (svc, _rx, _d) = replay_svc(
            vec![("list_people", "503 Service Unavailable", String::new())],
            Some("uid-1"),
        )
        .await;
        let e = svc
            .list_people(Request::new(ListPeopleRequest {}))
            .await
            .unwrap_err();
        assert_eq!(e.code(), tonic::Code::Unavailable);
        let (svc, _rx, _d) = replay_svc(
            vec![(
                "list_people",
                "401 Unauthorized",
                pg_error("PGRST301", "JWT expired"),
            )],
            Some("uid-1"),
        )
        .await;
        let e = svc
            .list_people(Request::new(ListPeopleRequest {}))
            .await
            .unwrap_err();
        assert_eq!(e.code(), tonic::Code::Unauthenticated);
    }

    // ---- lifecycle: discard, account-keyed cache, logs, file names ----

    fn queue_files(dir: &Path) -> Vec<String> {
        let mut v: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .filter_map(Result::ok)
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with("membership-"))
            .collect();
        v.sort();
        v
    }

    #[tokio::test]
    async fn unbinding_a_database_discards_its_queued_changes_and_cached_lists_and_only_those() {
        use nodespace_sync::membership_intents::IntentState as S;
        let (svc, _rx, dir) = replay_svc(vec![], Some("uid-1")).await;
        let db = svc.active_or_default_db_id().await;
        let schema = svc.active_schema().await;
        put_intent(&svc, "mine", "uid-1", "a@b.com", S::Pending).await;
        // Another database's queue and an account's cache for each database.
        {
            let mut other = svc
                .membership_queue
                .lock("other-db", Utc::now())
                .await
                .unwrap();
            other
                .enqueue(
                    nodespace_sync::membership_intents::NewIntent {
                        intent_id: "o".into(),
                        kind: nodespace_sync::membership_intents::IntentKind::LeaveTenant,
                        target_address: None,
                        target_person_id: None,
                        role: None,
                        author_uid: "uid-1".into(),
                        author_person_id: None,
                        subject_person_id: None,
                        schema: "tenant_x".into(),
                        base: None,
                    },
                    Utc::now(),
                )
                .unwrap();
        }
        for account in ["uid-1", "uid-2"] {
            for d in [db.as_str(), "other-db"] {
                membership_read_cache::record_people(
                    dir.path(),
                    account,
                    d,
                    &schema,
                    account,
                    vec![],
                    Utc::now(),
                )
                .unwrap();
            }
        }
        assert_eq!(queue_files(dir.path()).len(), 6);
        svc.bind_workspace_rpc(String::new(), String::new())
            .await
            .expect("the unbind succeeds");
        let left = queue_files(dir.path());
        assert_eq!(
            left,
            vec![
                "membership-intents-alice.other-db.json".to_string(),
                "membership-reads-uid-1.other-db.json".to_string(),
                "membership-reads-uid-2.other-db.json".to_string(),
            ],
            "only the other database's files remain: {left:?}"
        );
        // The open store was dropped too: nothing is listed and nothing is rewritten.
        let list = svc
            .list_intents(Request::new(ListIntentsRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert!(list.intents.is_empty());
        assert!(queue_files(dir.path())
            .iter()
            .all(|n| !n.contains(&format!(".{db}."))));
    }

    #[tokio::test]
    async fn deleting_a_databases_sync_files_deletes_its_queue_and_cache_too() {
        use nodespace_sync::membership_intents::IntentStore;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        for db in ["db-1", "db-2"] {
            let (mut s, _) = IntentStore::open(root, "alice", db, Utc::now()).unwrap();
            s.enqueue(
                nodespace_sync::membership_intents::NewIntent {
                    intent_id: "i".into(),
                    kind: nodespace_sync::membership_intents::IntentKind::LeaveTenant,
                    target_address: None,
                    target_person_id: None,
                    role: None,
                    author_uid: "uid-1".into(),
                    author_person_id: None,
                    subject_person_id: None,
                    schema: "t".into(),
                    base: None,
                },
                Utc::now(),
            )
            .unwrap();
            membership_read_cache::record_people(
                root,
                "uid-1",
                db,
                "t",
                "uid-1",
                vec![],
                Utc::now(),
            )
            .unwrap();
        }
        crate::cloud_sync::remove_sync_state_files(root, "alice", "db-1").await;
        assert_eq!(
            queue_files(root),
            vec![
                "membership-intents-alice.db-2.json".to_string(),
                "membership-reads-uid-1.db-2.json".to_string()
            ]
        );
    }

    #[tokio::test]
    async fn after_a_removal_the_cached_lists_are_gone_and_not_readable() {
        use nodespace_sync::state::WorkspaceTerminal;
        for terminal in [
            WorkspaceTerminal::Removed,
            WorkspaceTerminal::RemovedPendingWipe,
        ] {
            let (svc, _rx, _d) = people_svc("200 OK", people_body()).await;
            svc.list_people(Request::new(ListPeopleRequest {}))
                .await
                .unwrap();
            let db = svc.active_or_default_db_id().await;
            let mine = membership_read_cache::cache_path(&svc.state_root, "uid-1", &db).unwrap();
            let theirs = membership_read_cache::cache_path(&svc.state_root, "uid-2", &db).unwrap();
            std::fs::copy(&mine, &theirs).unwrap();
            assert!(mine.exists());
            {
                let mut st = svc.sync_state.lock().await;
                st.set_workspace_terminal(terminal);
            }
            let got = svc
                .get_cached_people(Request::new(GetCachedPeopleRequest {}))
                .await
                .unwrap()
                .into_inner();
            assert!(
                !got.has_people && !got.has_roster && got.people.is_empty(),
                "{terminal:?}"
            );
            assert!(!mine.exists(), "the file is removed ({terminal:?})");
            assert!(theirs.exists(), "another account's file stays");
        }
    }

    /// A second registered database, made the active one, with its own cached people list.
    async fn second_active_database_with_a_cache(
        svc: &CloudSyncSvc,
    ) -> (String, std::path::PathBuf) {
        let second = svc
            .manager
            .create("Second".into(), Some(svc.state_root.join("second.db")))
            .await
            .unwrap()
            .id
            .to_string();
        *svc.active.lock().await = Some(super::super::ActiveSession {
            db_id: second.clone(),
            schema: svc.config.schema.clone(),
            cancel: None,
        });
        let schema = svc.active_schema().await;
        membership_read_cache::record_people(
            &svc.state_root,
            "uid-1",
            &second,
            &schema,
            "uid-1",
            vec![],
            Utc::now(),
        )
        .unwrap();
        let path = membership_read_cache::cache_path(&svc.state_root, "uid-1", &second).unwrap();
        (second, path)
    }

    #[tokio::test]
    async fn a_removed_boot_database_does_not_hide_the_cache_of_the_healthy_active_one() {
        use nodespace_sync::state::WorkspaceTerminal;
        let (svc, _rx, _d) = people_svc("200 OK", people_body()).await;
        let (_second, path) = second_active_database_with_a_cache(&svc).await;
        svc.sync_state
            .lock()
            .await
            .set_workspace_terminal(WorkspaceTerminal::Removed);
        let got = svc
            .get_cached_people(Request::new(GetCachedPeopleRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert!(
            got.has_people,
            "the active database is healthy: its cache is served"
        );
        assert!(path.exists(), "and kept");
    }

    #[tokio::test]
    async fn a_removed_active_database_serves_nothing_even_when_the_boot_database_is_healthy() {
        use nodespace_sync::state::WorkspaceTerminal;
        let (svc, _rx, _d) = people_svc("200 OK", people_body()).await;
        let (second, path) = second_active_database_with_a_cache(&svc).await;
        svc.sync_state_of(&second)
            .await
            .unwrap()
            .lock()
            .await
            .set_workspace_terminal(WorkspaceTerminal::Removed);
        let got = svc
            .get_cached_people(Request::new(GetCachedPeopleRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert!(!got.has_people && !got.has_roster);
        assert!(!path.exists(), "the removed database's file is dropped");
    }

    #[tokio::test]
    async fn the_start_up_sweep_drops_the_membership_files_of_removed_databases_only() {
        use nodespace_sync::state::WorkspaceTerminal;
        for terminal in [
            WorkspaceTerminal::Removed,
            WorkspaceTerminal::RemovedPendingWipe,
        ] {
            let (svc, dir, _rx) = people_svc("200 OK", people_body()).await;
            // The boot database is healthy and has a cache; a second one is removed and has a
            // cache and a queue file.
            let boot = svc.default_db_id.clone();
            membership_read_cache::record_people(
                &svc.state_root,
                "uid-1",
                &boot,
                &svc.config.schema,
                "uid-1",
                vec![],
                Utc::now(),
            )
            .unwrap();
            let (second, cache) = second_active_database_with_a_cache(&svc).await;
            // A third database that never had a sync state: the sweep must not create one.
            let third = svc
                .manager
                .create("Third".into(), Some(svc.state_root.join("third.db")))
                .await
                .unwrap()
                .id
                .to_string();
            let third_state =
                super::super::sync_state_path(&svc.state_root, &svc.config.user_id, &third);
            assert!(!third_state.exists());
            let queue_file = nodespace_sync::membership_intents::intents_path(
                &svc.state_root,
                &nodespace_sync::private_file::safe_key(&svc.config.user_id),
                &second,
            )
            .unwrap();
            svc.membership_queue
                .lock(&second, Utc::now())
                .await
                .unwrap()
                .enqueue(
                    nodespace_sync::membership_intents::NewIntent {
                        intent_id: "i1".into(),
                        kind: nodespace_sync::membership_intents::IntentKind::AddPerson,
                        target_address: Some("a@b.com".into()),
                        target_person_id: None,
                        role: Some("member".into()),
                        author_uid: "uid-1".into(),
                        author_person_id: None,
                        subject_person_id: None,
                        schema: "tenant_x".into(),
                        base: None,
                    },
                    Utc::now(),
                )
                .unwrap();
            assert!(queue_file.exists() && cache.exists());
            {
                let state = svc.sync_state_of(&second).await.unwrap();
                let mut st = state.lock().await;
                st.set_workspace_terminal(terminal);
                st.save().unwrap();
            }
            // A daemon start over the same files.
            let again = restart_svc(&svc, dir.path()).await;
            again.start_membership_worker();
            tokio::time::timeout(std::time::Duration::from_secs(15), async {
                while cache.exists() || queue_file.exists() {
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
            })
            .await
            .expect("starting the worker sweeps the removed database's files");
            again.cancel.cancel();
            assert!(
                !third_state.exists(),
                "the sweep creates no state file for a database without one"
            );
            assert!(
                !cache.exists(),
                "{terminal:?}: the removed database's cache is gone"
            );
            assert!(!queue_file.exists(), "{terminal:?}: and its queue file");
            let boot_cache =
                membership_read_cache::cache_path(&svc.state_root, "uid-1", &boot).unwrap();
            assert!(boot_cache.exists(), "a healthy database keeps its files");
        }
    }

    #[tokio::test]
    async fn the_cached_lists_belong_to_the_account_that_read_them() {
        let (svc, _rx, _d) = people_svc("200 OK", people_body()).await;
        svc.list_people(Request::new(ListPeopleRequest {}))
            .await
            .unwrap();
        let mine = svc
            .get_cached_people(Request::new(GetCachedPeopleRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert!(mine.has_people);
        // Another account signs in on the same device: it does not see the first one's lists.
        svc.token_store
            .set(TokenEntry {
                access_token: signed_jwt("uid-2"),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;
        let theirs = svc
            .get_cached_people(Request::new(GetCachedPeopleRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert!(!theirs.has_people && !theirs.has_roster);
        // Signed out: none either; and a read made without an account is not cached at all.
        svc.token_store.clear().await;
        assert_eq!(
            svc.get_cached_people(Request::new(GetCachedPeopleRequest {}))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::Unauthenticated
        );
        let db = svc.active_or_default_db_id().await;
        assert!(
            membership_read_cache::cache_path(&svc.state_root, "uid-1", &db)
                .unwrap()
                .exists()
        );
        assert!(
            !membership_read_cache::cache_path(&svc.state_root, "uid-2", &db)
                .unwrap()
                .exists()
        );
    }

    #[tokio::test]
    async fn a_removal_wipes_the_queue_of_the_removed_account() {
        use nodespace_sync::membership_worker::{Step, Worker};
        let (svc, _rx, _d) = replay_svc(
            vec![(
                "my_tenant_memberships",
                "200 OK",
                r#"[{"tenant_id":"t","tenant_schema":"tenant_demo","status":"removed"}]"#.into(),
            )],
            Some("uid-1"),
        )
        .await;
        queue_add(&svc, "uid-1").await;
        let env = super::super::membership_queue::SvcEnv::new(svc.clone());
        let queue = svc.membership_queue.clone();
        assert_eq!(Worker::default().step(&queue, &env).await, Step::Paused);
        let list = svc
            .list_intents(Request::new(ListIntentsRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert!(
            list.intents.is_empty(),
            "the removed account's queued change was dropped"
        );
    }

    #[tokio::test]
    async fn any_local_user_name_works_for_the_queue_and_names_a_safe_file() {
        let mut config = make_test_config();
        config.user_id = "bob.smith/../x".into();
        let (svc, dir) = make_test_svc_with(config).await;
        queue_add(&svc, "uid-1").await;
        let files = queue_files(dir.path());
        assert_eq!(files.len(), 1, "{files:?}");
        assert!(
            files[0].starts_with("membership-intents-x") && !files[0].contains(".."),
            "{files:?}"
        );
    }

    /// A buffer the test's tracing subscriber writes into.
    #[derive(Clone, Default)]
    struct LogBuf(Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for LogBuf {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogBuf {
        type Writer = LogBuf;
        fn make_writer(&'a self) -> LogBuf {
            self.clone()
        }
    }

    #[tokio::test]
    async fn no_address_reaches_the_log_when_a_call_fails_or_a_change_is_refused() {
        use nodespace_sync::membership_worker::{ReplayEnv, Step, Worker};
        crate::test_log::keep_every_callsite_enabled();
        let buf = LogBuf::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(buf.clone())
            .with_max_level(tracing::Level::TRACE)
            .with_ansi(false)
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);
        // A cloud nobody answers for: the call fails and is logged.
        let (mut svc, _rx, _d) = replay_svc(vec![], Some("uid-1")).await;
        svc.config.base_url = "http://127.0.0.1:1".into();
        let env = super::super::membership_queue::SvcEnv::new(svc.clone());
        let sent = env
            .send(
                "uid-1",
                "tenant_demo",
                "add_person",
                &serde_json::json!({"email": "secret.person@example.com", "role": "member"}),
            )
            .await;
        assert!(matches!(
            sent,
            nodespace_sync::membership_worker::Sent::TransportFailure
        ));
        // A queued change for that address goes through a worker step too.
        queue_add_for(&svc, "uid-1", "secret.person@example.com").await;
        let queue = svc.membership_queue.clone();
        let _ = Worker::default().step(&queue, &env).await;
        // A corrupt queue file is set aside and logged.
        let queue_user = nodespace_sync::private_file::safe_key(&svc.config.user_id);
        std::fs::write(
            nodespace_sync::membership_intents::intents_path(&svc.state_root, &queue_user, "db-corrupt")
                .unwrap(),
            br#"{"version":1,"user_id":"alice","database_id":"x","intents":[{"target_address":"secret.person@example.com"}"#,
        )
        .unwrap();
        // Opening it sets the file aside and logs that, without the address.
        drop(
            svc.membership_queue
                .lock("db-corrupt", Utc::now())
                .await
                .unwrap(),
        );
        let logged = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
        assert!(
            logged.contains("set aside"),
            "the quarantine path ran: {logged}"
        );
        assert!(
            !logged.is_empty(),
            "something was logged, so the check means something"
        );
        assert!(
            !logged.contains("secret.person") && !logged.contains("example.com"),
            "{logged}"
        );
        let _ = Step::Idle;
    }

    #[tokio::test]
    async fn an_idle_worker_makes_no_call_and_writes_no_file() {
        use nodespace_sync::membership_worker::{Step, Worker};
        let (svc, mut rx, dir) = replay_svc(vec![], Some("uid-1")).await;
        let env = super::super::membership_queue::SvcEnv::new(svc.clone());
        let queue = svc.membership_queue.clone();
        assert_eq!(Worker::default().step(&queue, &env).await, Step::Idle);
        assert!(rx.try_recv().is_err(), "no request");
        let wrote = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(Result::ok)
            .any(|e| {
                e.file_name()
                    .to_string_lossy()
                    .starts_with("membership-intents-")
            });
        assert!(!wrote, "an empty queue writes no file");
    }

    /// The gRPC mapping of a membership answer reads the HTTP status first: a 429, 5xx or
    /// 408 is UNAVAILABLE (try again, not a refusal), a 401 is UNAUTHENTICATED (sign in
    /// again), the named SQLSTATEs and the standing hint map as they always did, and an
    /// answer nobody recognises is INTERNAL.
    #[test]
    fn the_membership_error_status_mapping_is_pinned() {
        use super::membership_error_status as map;
        use tonic::Code::*;
        let body = |code: &str, hint: Option<&str>| match hint {
            Some(h) => format!(r#"{{"code":"{code}","message":"m","hint":"{h}"}}"#),
            None => format!(r#"{{"code":"{code}","message":"m"}}"#),
        };
        for (http, b, want) in [
            (403, body("42501", None), PermissionDenied),
            (400, body("23514", None), FailedPrecondition),
            (400, body("22023", None), InvalidArgument),
            (409, body("23505", None), AlreadyExists),
            (400, body("P0002", None), NotFound),
            (403, body("42501", Some("access_refused")), PermissionDenied),
            (400, body("P0001", Some("access_refused")), PermissionDenied),
            (401, body("PGRST301", None), Unauthenticated),
            (401, body("42501", Some("access_refused")), Unauthenticated),
            (429, String::new(), Unavailable),
            (408, String::new(), Unavailable),
            (503, String::new(), Unavailable),
            (500, body("XX000", None), Unavailable),
            (500, body("42501", Some("access_refused")), Unavailable),
            (400, body("PGRST202", None), Internal),
            (400, body("XX000", None), Internal),
        ] {
            assert_eq!(map("add_person", http, &b).code(), want, "{http} {b}");
        }
        // A retryable answer names the function and the status; an unrecognised one keeps the
        // HTTP status and code in its text.
        assert_eq!(map("add_person", 429, "").message(), "add_person: HTTP 429");
        assert_eq!(
            map("add_person", 400, &body("PGRST202", None)).message(),
            "add_person (HTTP 400, code PGRST202): m"
        );
        // The hint rides on a refusal.
        let e = map("add_person", 403, &body("42501", Some("access_refused")));
        assert_eq!(
            e.metadata()
                .get(super::REFUSAL_HINT_METADATA_KEY)
                .and_then(|v| v.to_str().ok()),
            Some("access_refused")
        );
    }

    /// The classifier and the gRPC mapping agree on what a refusal is: every body the
    /// mapping names (not INTERNAL) is a refusal to the classifier, and the reverse, for
    /// the statuses a refusal can arrive with.
    ///
    /// Only 4xx statuses other than 401, 408 and 429 are compared: those are the ones the
    /// classifier can call a refusal. (Both read the HTTP status first, so a 429 or a 5xx with a
    /// refusal-shaped body is retryable in both, never a refusal.)
    #[test]
    fn the_classifier_and_the_status_mapping_agree_on_refusals() {
        use nodespace_sync::membership_answer::{classify_membership_answer, AnswerClass};
        for http in [400u16, 403, 404, 409, 422] {
            for code in [
                "42501", "23514", "22023", "23505", "P0002", "P0001", "XX000", "",
            ] {
                for hint in [None, Some("access_refused"), Some("last_admin")] {
                    let b = match hint {
                        Some(h) => format!(r#"{{"code":"{code}","hint":"{h}"}}"#),
                        None => format!(r#"{{"code":"{code}"}}"#),
                    };
                    let mapped = super::membership_error_status("f", http, &b).code()
                        != tonic::Code::Internal;
                    let refused = matches!(
                        classify_membership_answer(http, &b, None).class,
                        AnswerClass::Refused(_)
                    );
                    assert_eq!(mapped, refused, "{http} {b}");
                }
            }
        }
    }

    #[tokio::test]
    async fn people_calls_reject_empty_arguments_before_any_network_call() {
        // Unsigned service: an argument error must win over Unauthenticated, and
        // nothing may be sent.
        let (svc, _d) = make_test_svc().await;
        let e = svc
            .add_person(Request::new(AddPersonRequest {
                email: "  ".into(),
                role: "member".into(),
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(e.code(), tonic::Code::InvalidArgument);
        let e = svc
            .add_person(Request::new(AddPersonRequest {
                email: "a@b.com".into(),
                role: "".into(),
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(e.code(), tonic::Code::InvalidArgument);
        let e = svc
            .remove_person(Request::new(RemovePersonRequest {
                email: "".into(),
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(e.code(), tonic::Code::InvalidArgument);
        let e = svc
            .set_person_role(Request::new(SetPersonRoleRequest {
                person_id: "".into(),
                role: "member".into(),
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(e.code(), tonic::Code::InvalidArgument);
        let e = svc
            .remove_from_workspace(Request::new(RemoveFromWorkspaceRequest {
                person_id: " ".into(),
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(e.code(), tonic::Code::InvalidArgument);
    }

    #[tokio::test]
    async fn people_calls_require_sign_in() {
        let (svc, _d) = make_test_svc().await;
        let c = |e: Status| e.code();
        assert_eq!(
            c(svc
                .add_person(Request::new(AddPersonRequest {
                    email: "a@b.com".into(),
                    role: "member".into(),
                    ..Default::default()
                }))
                .await
                .unwrap_err()),
            tonic::Code::Unauthenticated
        );
        assert_eq!(
            c(svc
                .remove_person(Request::new(RemovePersonRequest {
                    email: "a@b.com".into(),
                    ..Default::default()
                }))
                .await
                .unwrap_err()),
            tonic::Code::Unauthenticated
        );
        assert_eq!(
            c(svc
                .list_people(Request::new(ListPeopleRequest {}))
                .await
                .unwrap_err()),
            tonic::Code::Unauthenticated
        );
        assert_eq!(
            c(svc
                .leave_workspace(Request::new(LeaveWorkspaceRequest::default()))
                .await
                .unwrap_err()),
            tonic::Code::Unauthenticated
        );
        assert_eq!(
            c(svc
                .set_person_role(Request::new(SetPersonRoleRequest {
                    person_id: "p".into(),
                    role: "member".into(),
                    ..Default::default()
                }))
                .await
                .unwrap_err()),
            tonic::Code::Unauthenticated
        );
    }

    #[tokio::test]
    async fn list_people_maps_rows_and_refuses_plain_members() {
        let rows = serde_json::json!([
            {"email": "o@x.com", "role": "owner", "status": "active", "claimed": true, "person_node_id": "p-o"},
            {"email": "m@x.com", "role": "member", "status": "removed", "claimed": false, "person_node_id": "p-m"},
            {"email": "old@x.com", "role": "member", "status": "active", "claimed": false}
        ])
        .to_string();
        let (svc, _d, rx) = people_svc("200 OK", rows).await;
        let resp = svc
            .list_people(Request::new(ListPeopleRequest {}))
            .await
            .expect("list_people succeeds")
            .into_inner();
        assert_eq!(resp.people.len(), 3);
        assert_eq!(resp.people[0].email, "o@x.com");
        assert_eq!(resp.people[0].person_node_id, "p-o");
        assert_eq!(resp.people[1].person_node_id, "p-m");
        // A 4-column row (a cloud that predates the column) decodes with an empty id.
        assert_eq!(resp.people[2].person_node_id, "");
        assert_eq!(resp.people[0].role, "owner");
        assert!(resp.people[0].claimed);
        assert_eq!(resp.people[1].status, "removed");
        assert!(!resp.people[1].claimed);
        assert!(captured(rx)
            .await
            .starts_with("POST /rest/v1/rpc/list_people"));

        let (svc, _d, _rx) = people_svc(
            "403 Forbidden",
            pg_error(
                "42501",
                "only an active owner or tenant admin may list people",
            ),
        )
        .await;
        let e = svc
            .list_people(Request::new(ListPeopleRequest {}))
            .await
            .unwrap_err();
        assert_eq!(e.code(), tonic::Code::PermissionDenied);
    }

    /// The "Sync AI chats" calls work only through a live session's policy task: with
    /// none (signed out, no workspace, or a first sync still waiting for its
    /// confirmation) the service refuses and writes nothing.
    #[tokio::test]
    async fn the_chat_sync_calls_need_a_live_session() {
        let (svc, _d, _rx) = people_svc("200 OK", "null".into()).await;
        let e = svc
            .get_chat_sync(Request::new(GetChatSyncRequest {}))
            .await
            .unwrap_err();
        assert_eq!(e.code(), tonic::Code::FailedPrecondition);
        let e = svc
            .set_chat_sync(Request::new(SetChatSyncRequest {
                enabled: true,
                confirmed_upload_count: 0,
            }))
            .await
            .unwrap_err();
        assert_eq!(e.code(), tonic::Code::FailedPrecondition);
    }

    /// Each way the setter can be refused reaches the person with a clear status.
    #[test]
    fn chat_sync_refusals_map_to_clear_statuses() {
        use super::super::ChatSyncError as E;
        let c = chat_sync_status(E::ConfirmationRequired { count: 3 });
        assert_eq!(c.code(), tonic::Code::FailedPrecondition);
        assert!(c.message().contains("3 chats"), "{}", c.message());
        assert!(chat_sync_status(E::ConfirmationRequired { count: 1 })
            .message()
            .contains("1 chat "));
        assert_eq!(
            chat_sync_status(E::Cloud {
                permission: true,
                message: "no".into()
            })
            .code(),
            tonic::Code::PermissionDenied
        );
        assert_eq!(
            chat_sync_status(E::Cloud {
                permission: false,
                message: "offline".into()
            })
            .code(),
            tonic::Code::Unavailable
        );
        assert_eq!(
            chat_sync_status(E::Local("disk".into())).code(),
            tonic::Code::Internal
        );
        assert_eq!(
            chat_sync_status(E::NotConnected).code(),
            tonic::Code::FailedPrecondition
        );
        assert_eq!(
            chat_sync_status(E::TimedOut).code(),
            tonic::Code::Unavailable
        );
    }

    /// The snapshot reaches the wire with the unread state kept distinct from off.
    #[test]
    fn the_chat_sync_snapshot_keeps_unread_distinct_from_off() {
        use crate::pb::chat_sync_info::Value;
        use nodespace_sync::chat_policy::SettingState;
        let info = |value| {
            chat_sync_info(&super::super::ChatSyncSnapshot {
                value,
                upload_count: 2,
                collection_ready: true,
                workspace_name: "Acme".into(),
            })
        };
        assert_eq!(info(SettingState::Unknown).value, Value::Unread as i32);
        assert_eq!(info(SettingState::Off).value, Value::Off as i32);
        assert_eq!(info(SettingState::On).value, Value::On as i32);
        let on = info(SettingState::On);
        assert_eq!(on.upload_count, 2);
        assert!(on.private_collection_ready);
        assert_eq!(on.workspace_name, "Acme");
    }

    /// A daemon nobody has signed in to reports DISCONNECTED with no detail, which the app reads as
    /// signed out; a detail there would read as "the daemon is not answering" and hide the Sign in button.
    #[tokio::test]
    async fn a_fresh_daemon_reports_disconnected_without_a_detail() {
        let (svc, _dir) = make_test_svc().await;
        let boot = svc.status_rx.borrow().clone();
        assert_eq!(boot.state, PbState::Disconnected as i32);
        assert_eq!(boot.detail, "");
        assert!(boot.user_email.is_empty());
        assert_eq!(boot.reason, PbReason::Unspecified as i32);
    }

    /// A sign-out right after a database switch ends in AUTH_REQUIRED even while the
    /// switched-to session is still in its first catch-up and keeps publishing `SYNCING`.
    /// The session writes as fast as it can until it is cancelled, then once more (the
    /// write that was already in flight when the cancel landed); the last status is still
    /// the sign-out's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sign_out_during_a_first_catch_up_ends_in_auth_required() {
        use crate::cloud_sync::orchestrator::publish_session_status;

        let (svc, _dir) = make_test_svc().await;
        let cancel = svc
            .session_registrar()
            .begin("db-switched".into(), "tenant_sw".into())
            .await;
        svc.token_store
            .set(TokenEntry {
                access_token: "jwt".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;
        let syncing = || SyncStatusEvent {
            state: PbState::Syncing as i32,
            detail: "catching up with cloud".into(),
            ..Default::default()
        };
        let session = {
            let (tx, cancel) = (svc.status_tx.clone(), cancel.clone());
            tokio::spawn(async move {
                loop {
                    let done = cancel.is_cancelled();
                    publish_session_status(&tx, &cancel, syncing());
                    if done {
                        return;
                    }
                    tokio::task::yield_now().await;
                }
            })
        };
        // Let the session publish for a moment before the sign-out arrives.
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(svc.status_rx.borrow().state, PbState::Syncing as i32);

        svc.do_sign_out().await;
        session.await.unwrap();

        assert!(cancel.is_cancelled(), "the session was cancelled");
        assert_eq!(svc.status_rx.borrow().state, PbState::AuthRequired as i32);
        assert_eq!(svc.status_rx.borrow().detail, "signed out");
    }

    /// A cancelled session cannot publish a status: the write is dropped, the channel keeps
    /// the status that ended the session.
    #[tokio::test]
    async fn a_cancelled_session_cannot_publish_a_status() {
        use crate::cloud_sync::orchestrator::publish_session_status;

        let (tx, rx) = tokio::sync::watch::channel(SyncStatusEvent::default());
        let cancel = tokio_util::sync::CancellationToken::new();
        let ev = |state: PbState| SyncStatusEvent {
            state: state as i32,
            ..Default::default()
        };
        publish_session_status(&tx, &cancel, ev(PbState::Syncing));
        assert_eq!(rx.borrow().state, PbState::Syncing as i32);
        cancel.cancel();
        tx.send(ev(PbState::AuthRequired)).unwrap();
        publish_session_status(&tx, &cancel, ev(PbState::Syncing));
        assert_eq!(rx.borrow().state, PbState::AuthRequired as i32);
    }

    /// The connection bridge's status wins: a status another part of the daemon set on a
    /// live session (a bind failure of a second workspace, a sign-in started from the
    /// session) is replaced by the bridge's next one, whatever the earlier one said.
    #[tokio::test]
    async fn the_bridge_status_replaces_a_status_other_code_set_on_a_live_session() {
        use crate::cloud_sync::orchestrator::publish_session_status;

        let (tx, rx) = tokio::sync::watch::channel(SyncStatusEvent::default());
        let cancel = tokio_util::sync::CancellationToken::new();
        let ev = |state: PbState, detail: &str| SyncStatusEvent {
            state: state as i32,
            detail: detail.into(),
            ..Default::default()
        };
        publish_session_status(&tx, &cancel, ev(PbState::Connected, "connected"));
        for other in [
            ev(PbState::Error, "could not bind the second workspace"),
            ev(PbState::Authenticating, "sign-in started"),
        ] {
            tx.send(other).unwrap();
            publish_session_status(&tx, &cancel, ev(PbState::Syncing, "catching up with cloud"));
            assert_eq!(rx.borrow().state, PbState::Syncing as i32);
            assert_eq!(rx.borrow().detail, "catching up with cloud");
        }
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
        let _ = svc.user_email_tx.send("user@example.com".into());
        assert_eq!(
            *svc.user_email_tx.borrow(),
            "user@example.com",
            "precondition: identity surfaced"
        );
        svc.sync_state
            .lock()
            .await
            .set_bound_person_id("person-user", "uid-user");
        let boot = svc.secrets.store_for(&svc.config.schema);
        crate::auth::session::save(&*boot, &svc.config.user_id, "rt").unwrap();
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
            svc.user_email_tx.borrow().is_empty(),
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

    /// The local bind writes the binding to the settings node AND the registry
    /// mirror, then activates the database (it is now bound). It does not opt the
    /// database into pushing.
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
        // Binding never opts the database into push: that is the first-sync
        // confirmation's job.
        assert!(
            !crate::sync_settings::get_sync_enabled(&ns).await.unwrap(),
            "binding a tenant must not enable sync for the database"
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

    /// "Sign out and unbind" is a `BindTenant` with an empty schema: it ends the
    /// removed (or suspended) state recorded for that database, so a re-admitted
    /// person can bind again, and it touches only the database named.
    #[tokio::test]
    async fn unbinding_lifts_the_removed_state_of_that_database_only() {
        use nodespace_sync::state::WorkspaceTerminal;

        let (svc, dir) = make_test_svc().await;
        let boot = svc.default_db_id.clone();
        let other = svc
            .manager
            .create("Other".into(), Some(dir.path().join("other.db")))
            .await
            .unwrap()
            .id
            .to_string();
        let other_path = super::super::sync_state_path(&svc.state_root, "alice", &other);
        {
            let mut st = SyncStateManager::load(other_path.clone()).unwrap();
            st.set_bound_person_id("p-other", "u");
            st.set_workspace_terminal(WorkspaceTerminal::Removed);
            st.save().unwrap();
        }
        {
            let mut st = svc.sync_state.lock().await;
            st.set_bound_person_id("p-boot", "u");
            st.set_workspace_terminal(WorkspaceTerminal::Removed);
        }

        svc.bind_workspace_rpc(String::new(), String::new())
            .await
            .unwrap();

        {
            let st = svc.sync_state.lock().await;
            assert_eq!(st.workspace_terminal(), None);
            assert_eq!(st.bound_person_id(), None);
            assert_eq!(st.bound_at(), None);
            assert_eq!(st.account_uid(), None);
        }
        assert_eq!(
            SyncStateManager::load(other_path)
                .unwrap()
                .workspace_terminal(),
            Some(WorkspaceTerminal::Removed),
            "another database's state is not reached"
        );
        let _ = boot;
        svc.deactivate_locked().await;
    }

    /// "Sign out and unbind" on a database whose removal wipe was left unfinished
    /// finishes the wipe first, so the leftovers are not turned into ordinary local
    /// notes by the map reset that the unbind performs.
    #[tokio::test]
    async fn unbinding_finishes_an_unfinished_removal_wipe_first() {
        use nodespace_sync::state::WorkspaceTerminal;

        let (svc, _dir) = make_test_svc().await;
        let boot = svc.default_db_id.clone();
        let id = svc.manager.resolve_database_id(Some(&boot)).await.unwrap();
        let ns = svc
            .manager
            .get_or_open(&id)
            .await
            .unwrap()
            .node_service_grpc
            .node_service();
        let note = "00000000-0000-4000-8000-0000000000a1".to_string();
        ns.create_node(nodespace_core::Node::new_with_id(
            note.clone(),
            "text".into(),
            "left over".into(),
            serde_json::json!({}),
        ))
        .await
        .unwrap();
        {
            let mut st = svc.sync_state.lock().await;
            st.mark_synced(&note, 3);
            st.set_workspace_terminal(WorkspaceTerminal::RemovedPendingWipe);
        }

        svc.bind_workspace_rpc(String::new(), String::new())
            .await
            .unwrap();

        assert!(
            ns.get_node(&note).await.unwrap().is_none(),
            "the wipe finished"
        );
        let st = svc.sync_state.lock().await;
        assert_eq!(st.workspace_terminal(), None);
        assert!(st.synced_node_ids().is_empty());
        drop(st);
        svc.deactivate_locked().await;
    }

    /// "Sign out and unbind" forgets the workspace's held removals, so the journal groups
    /// that protect their saved text are released with them: kept for a list that no
    /// longer exists they would stay protected until some later wipe.
    #[tokio::test]
    async fn unbinding_releases_the_held_journal_groups_of_the_workspace_it_leaves() {
        let (svc, _dir) = make_test_svc().await;
        // The journal the unbind reaches is the process-wide one (the orchestrator installs
        // it for the user's file): scope this one as that, so the test reads the same
        // in-memory book the unbind releases from.
        let journal = Arc::new(nodespace_sync::conflict_journal::ConflictJournal::for_user(
            &svc.state_root,
            &svc.config.user_id,
            svc.conflict_tx.clone(),
        ));
        svc.sync_state.lock().await.hold_tombstone("note-1");
        journal
            .protect("tombstone:note-1", ["note-1".to_string()])
            .unwrap();
        journal.hold("tombstone:note-1").unwrap();

        super::super::apply::with_task_journal(journal.clone(), async {
            svc.bind_workspace_rpc(String::new(), String::new())
                .await
                .unwrap();
        })
        .await;

        assert!(svc.sync_state.lock().await.held_tombstones().is_empty());
        assert!(!journal.is_held("tombstone:note-1"), "the hold is lifted");
        assert!(
            journal.protected_in("tombstone:note-1").is_empty(),
            "and so is the protection"
        );
        svc.deactivate_locked().await;
    }

    /// A bind that fails after the database was bound again resets the workspace data,
    /// held removals included, so the journal groups that protect their saved text are
    /// released with them.
    #[tokio::test]
    async fn a_failed_bind_releases_the_held_journal_groups_its_reset_forgot() {
        let (svc, _dir) = make_test_svc().await;
        let id = svc
            .manager
            .resolve_database_id(Some(&svc.default_db_id))
            .await
            .unwrap();
        let ns = svc
            .manager
            .get_or_open(&id)
            .await
            .unwrap()
            .node_service_grpc
            .node_service();
        let journal = super::super::apply::journal_for_user(
            &svc.state_root,
            &svc.config.user_id,
            &svc.conflict_tx,
        );
        svc.sync_state.lock().await.hold_tombstone("note-1");
        journal
            .protect("tombstone:note-1", ["note-1".to_string()])
            .unwrap();
        journal.hold("tombstone:note-1").unwrap();

        let ctx = super::super::bind::BindContext {
            manager: &svc.manager,
            db_id: &svc.default_db_id,
            ns: &ns,
            sync_state: &svc.sync_state,
            journal: &journal,
            base_url: "http://127.0.0.1:1",
            anon_key: "anon",
            fresh_database: false,
        };
        super::super::bind::roll_back(&ctx).await;

        assert!(svc.sync_state.lock().await.held_tombstones().is_empty());
        assert!(!journal.is_held("tombstone:note-1"), "the hold is lifted");
        assert!(journal.protected_in("tombstone:note-1").is_empty());
        svc.deactivate_locked().await;
    }

    /// A workspace is bound without a landing collection: the schema alone makes the
    /// database bound, on the settings node and in the registry mirror.
    #[tokio::test]
    async fn a_workspace_binds_without_a_landing_collection() {
        let (svc, dir) = make_test_svc().await;
        let entry = svc
            .manager
            .create("NoColl".into(), Some(dir.path().join("nocoll.db")))
            .await
            .unwrap();
        let ns = super::super::write_tenant_binding(
            &svc.manager,
            &entry.id.to_string(),
            "tenant_demo",
            "",
            false,
        )
        .await
        .unwrap();
        assert_eq!(
            crate::sync_settings::get_bound_tenant(&ns).await.unwrap(),
            Some(("tenant_demo".to_string(), String::new()))
        );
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
    }

    /// ADR-053 §4: a tenant schema binds to at most one local database. Binding a
    /// second database to a tenant already bound elsewhere is rejected
    /// (FAILED_PRECONDITION); rebinding the same database and binding a different
    /// tenant are allowed.
    #[tokio::test]
    async fn bind_tenant_enforces_one_tenant_per_database() {
        let pg = postgrest_with(
            &[
                entry_row("tenant_demo", "Demo", "person-demo"),
                entry_row("tenant_other", "Other", "person-other"),
            ],
            BOUND_AS_MEMBER,
        )
        .await;
        let mut config = make_test_config();
        config.base_url = pg.url.clone();
        let (svc, dir) = make_test_svc_with(config).await;
        svc.token_store
            .set(TokenEntry {
                access_token: crate::auth::fake_worker::jwt("uid-1", "alice@example.test"),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;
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
        let bind = |schema: &'static str| {
            bind_rpc(
                &svc,
                Request::new(BindTenantRequest {
                    tenant_schema: schema.into(),
                    person_node_id: String::new(),
                }),
            )
        };

        // Bind A to tenant_demo (writes the registry mirror the invariant reads).
        svc.activate(a.id.to_string()).await.unwrap();
        let first = bind("tenant_demo").await.expect("A binds");
        assert_eq!(first.into_inner().outcome, BindOutcome::Bound as i32);

        // Binding B to the SAME tenant is rejected.
        svc.activate(b.id.to_string()).await.unwrap();
        let status = bind("tenant_demo").await.unwrap_err();
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert!(status.message().contains("already bound"), "{status}");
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
        assert_eq!(
            pg.rpc_calls("bind_identity").len(),
            1,
            "a workspace another database owns is refused before bind_identity is called"
        );

        // Rebinding A to the same tenant is allowed (same database).
        svc.activate(a.id.to_string()).await.unwrap();
        bind("tenant_demo").await.expect("rebinding A is allowed");
        // Binding B to a DIFFERENT tenant is allowed.
        svc.activate(b.id.to_string()).await.unwrap();
        let other = bind("tenant_other").await.expect("B binds elsewhere");
        assert_eq!(other.into_inner().tenant_schema, "tenant_other");

        svc.deactivate_locked().await;
    }

    /// Acceptance criterion: `bind_tenant` calls `activate` internally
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

    /// The core regression: `SignOut` and `ActivateDatabase` must never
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

    /// An active database with NO tenant bound (local-only) is a valid sign-in
    /// target: the workspace the browser sign-in names gets bound to it. (Falling
    /// back to the boot database here would mistarget the session, so the switched
    /// database itself is returned, with an empty tenant.)
    #[tokio::test]
    async fn interactive_signin_target_accepts_a_local_only_active_database() {
        let (svc, dir) = make_test_svc().await;
        let entry = svc
            .manager
            .create("Local".into(), Some(dir.path().join("local.db")))
            .await
            .unwrap();
        let db_id = entry.id.to_string();
        svc.activate(db_id.clone()).await.unwrap();

        let (target, _ns, config, _state) = match svc.interactive_signin_target().await {
            Ok(t) => t,
            Err(e) => panic!("a local-only target must be accepted: {e}"),
        };
        assert_eq!(target, db_id, "must target the switched database");
        assert!(config.schema.is_empty() && config.collection.is_empty());
    }

    /// With the plist environment missing, `InitiateOAuth` is refused at the RPC
    /// boundary with a message naming the variable, and no browser is opened.
    #[tokio::test]
    async fn initiate_o_auth_is_refused_when_the_environment_is_missing() {
        for (field, expect) in [
            ("host", "NODESPACED_SYNC_HOST"),
            ("url", "NODESPACED_SYNC_SUPABASE_URL"),
            ("key", "NODESPACED_SYNC_ANON_KEY"),
        ] {
            let mut config = make_test_config();
            match field {
                "host" => config.worker_host.clear(),
                "url" => config.base_url.clear(),
                _ => config.anon_key.clear(),
            }
            let (svc, _dir) = make_test_svc_with(config).await;
            let status = svc
                .initiate_o_auth(Request::new(InitiateOAuthRequest::default()))
                .await
                .unwrap_err();
            assert_eq!(status.code(), tonic::Code::FailedPrecondition);
            assert!(
                status.message().contains(expect) && status.message().contains("unavailable"),
                "{field}: {}",
                status.message()
            );
        }
    }

    /// An unavailable configuration is a status, not a crash: the daemon keeps
    /// serving, the status stream says why, and the database still works as local.
    #[tokio::test]
    async fn missing_environment_reports_unavailable_status_and_the_database_still_works() {
        let mut config = make_test_config();
        config.worker_host.clear();
        let (svc, _dir) = make_test_svc_with(config).await;
        let reason = svc.config.unavailable_reason().expect("unavailable");
        svc.announce_unavailable(&reason);
        let ev = svc.status_rx.borrow().clone();
        assert_eq!(ev.state, PbState::Error as i32);
        assert!(ev.detail.contains("Sync is unavailable"), "{}", ev.detail);
        assert!(ev.detail.contains("NODESPACED_SYNC_HOST"), "{}", ev.detail);
        assert!(ev.detail.contains("local"), "{}", ev.detail);
        // It says what to do without a shell command: the status is shown whatever started the service.
        assert!(ev.detail.contains("open NodeSpace"), "{}", ev.detail);
        assert!(!ev.detail.contains("launchctl"), "{}", ev.detail);

        // The database is unaffected: write and read through the same NodeService.
        let content = write_local_note(&svc.node_service, "still works").await;
        assert_eq!(content, "still works");
    }

    /// Create a text node through `ns` and read it back; returns its content.
    async fn write_local_note(ns: &Arc<NodeService>, text: &str) -> String {
        let id = ns
            .create_node_with_parent(nodespace_core::services::CreateNodeParams {
                id: None,
                node_type: "text".into(),
                content: text.into(),
                parent_id: None,
                position: nodespace_core::services::InsertPositionOwned::End,
                properties: serde_json::json!({}),
                lifecycle_status: None,
            })
            .await
            .expect("a database works without a session");
        ns.get_node(&id).await.unwrap().unwrap().content
    }

    // ── browser sign-in against a fake Worker ───────────────────────

    /// The browser step of a sign-in on `svc`'s sign-in target against `worker`: the fake
    /// Worker plays the sign-in pages (it issues a code bound to `workspace` and the
    /// browser redirects to the daemon's loopback).
    async fn browser_step(
        svc: &CloudSyncSvc,
        worker: &Arc<crate::auth::fake_worker::FakeWorker>,
        workspace: &'static str,
    ) -> anyhow::Result<(SigninTask, crate::auth::pkce::PkceOutcome)> {
        use crate::auth::fake_worker::{browser_redirect, parse_authorize};
        let task = svc.begin_signin().await.map_err(|s| anyhow!("{s}"))?;
        let w = worker.clone();
        let outcome = Pkce {
            worker_url: task.worker_url.clone(),
            user_hint: String::new(),
            timeout: Duration::from_secs(10),
        }
        .run_with(move |url| {
            let a = parse_authorize(url);
            let code = w.issue_code(&a.challenge, workspace);
            tokio::spawn(async move {
                browser_redirect(&a.redirect_uri, &format!("code={code}&state={}", a.state)).await;
            });
            Ok(())
        })
        .await?;
        Ok((task, outcome))
    }

    /// Drive a sign-in up to the person's choice. Returns the completion result; a
    /// sign-in that needs a choice is left parked on the service.
    async fn browser_sign_in_unanswered(
        svc: &CloudSyncSvc,
        worker: &Arc<crate::auth::fake_worker::FakeWorker>,
        workspace: &'static str,
    ) -> anyhow::Result<String> {
        let (task, outcome) = browser_step(svc, worker, workspace).await?;
        task.complete(outcome).await
    }

    /// A sign-in the way the tests of the bind mechanics (seeds, consent, readmission, the
    /// first-sync gate) need it: a database that is unbound and that no other database
    /// carries the workspace for is bound in place, through `BindTenant`, which shares
    /// `bind_workspace` with the browser sign-in. Every other sign-in is the real flow.
    /// The browser flow's own choice of database is covered by the ADR-106 tests.
    async fn legacy_sign_in(
        svc: &CloudSyncSvc,
        worker: &Arc<crate::auth::fake_worker::FakeWorker>,
        workspace: &'static str,
    ) -> anyhow::Result<String> {
        let current = active_database(svc)
            .await
            .unwrap_or_else(|| svc.default_db_id.clone());
        let current_ns = registry_ns(svc, &current).await;
        let unbound = crate::sync_settings::get_bound_tenant(&current_ns)
            .await
            .unwrap()
            .is_none();
        if !unbound || database_of(svc, workspace).await.is_some() {
            return browser_sign_in(svc, worker, workspace).await;
        }
        let (task, outcome) = browser_step(svc, worker, workspace).await?;
        drop(task);
        let expires_in = crate::auth::refresh::sign_in_lifetime_secs(outcome.expires_in);
        svc.token_store
            .set(TokenEntry {
                access_token: outcome.jwt.clone(),
                refresh_token: outcome.refresh_token.clone(),
                expires_at: Utc::now() + ChronoDuration::seconds(expires_in),
            })
            .await;
        let _ = svc
            .user_email_tx
            .send(super::super::identity::jwt_email(&outcome.jwt).unwrap_or_default());
        let _ = svc.workspace_tx.send(workspace.to_string());
        let reply = bind_rpc(svc, bind_request(workspace, ""))
            .await
            .map_err(|s| anyhow!("{}", s.message()))?
            .into_inner();
        if !reply.message.is_empty() {
            return Err(anyhow!(reply.message));
        }
        Ok(workspace.to_string())
    }

    /// Answer the choice a parked sign-in waits for, the way the `ConfirmBind` RPC does.
    async fn answer_parked(svc: &CloudSyncSvc, choice: BindChoice) -> anyhow::Result<String> {
        let pending = svc.bind_choice.take().await.expect("a sign-in is waiting");
        match pending
            .task
            .complete_with(pending.outcome, Some(choice))
            .await?
        {
            Completion::Bound(w) => Ok(w),
            Completion::NeedsChoice { .. } => panic!("asked again after the answer"),
        }
    }

    /// A whole sign-in in which the person gives the answer that carries the bind on:
    /// the owner's first bind uses the database they have, everyone else gets a new one.
    async fn browser_sign_in(
        svc: &CloudSyncSvc,
        worker: &Arc<crate::auth::fake_worker::FakeWorker>,
        workspace: &'static str,
    ) -> anyhow::Result<String> {
        let workspace = browser_sign_in_unanswered(svc, worker, workspace).await?;
        if !svc.bind_choice.is_pending().await {
            return Ok(workspace);
        }
        let owner_first = matches!(
            svc.status_tx.borrow().bind_choice,
            Some(BindChoicePrompt {
                owner_first_bind: true,
                ..
            })
        );
        answer_parked(
            svc,
            if owner_first {
                BindChoice::UseCurrent
            } else {
                BindChoice::StartFresh
            },
        )
        .await
    }

    // ── cancelling a sign-in in progress ────────────────────────────

    /// Start a sign-in whose "browser" only reports the callback port, so the
    /// attempt waits on its loopback listener. Returns the port.
    async fn start_waiting_signin(svc: &CloudSyncSvc, attempt: &str) -> u16 {
        use crate::auth::fake_worker::parse_authorize;
        let (tx, rx) = tokio::sync::oneshot::channel::<String>();
        svc.start_signin(attempt.to_string(), String::new(), move |url| {
            let _ = tx.send(parse_authorize(url).redirect_uri);
            Ok(())
        })
        .await
        .unwrap();
        let redirect = rx.await.expect("the attempt opened its sign-in page");
        redirect
            .strip_prefix("http://127.0.0.1:")
            .and_then(|r| r.strip_suffix("/cb"))
            .and_then(|p| p.parse().ok())
            .expect("loopback redirect uri")
    }

    async fn port_open(port: u16) -> bool {
        tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_ok()
    }

    /// The listener is gone shortly after a cancel (the task drops it on its own thread).
    async fn port_closes(port: u16) -> bool {
        for _ in 0..100 {
            if !port_open(port).await {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        false
    }

    async fn cancel(svc: &CloudSyncSvc) -> bool {
        svc.cancel_sign_in(Request::new(CancelSignInRequest {}))
            .await
            .unwrap()
            .into_inner()
            .was_in_progress
    }

    fn status_state(svc: &CloudSyncSvc) -> i32 {
        svc.status_tx.borrow().state
    }

    #[tokio::test]
    async fn cancel_sign_in_closes_the_listener_and_restores_the_status() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, _pg) = svc_for_worker(&worker, "").await;
        let before = svc.status_tx.borrow().clone();

        let port = start_waiting_signin(&svc, "a1").await;
        assert!(port_open(port).await, "the listener is up while waiting");
        assert_eq!(status_state(&svc), PbState::Authenticating as i32);

        assert!(cancel(&svc).await, "a sign-in was in progress");

        assert!(port_closes(port).await, "no listener is left behind");
        assert_eq!(
            *svc.status_tx.borrow(),
            before,
            "the status is back to what it was"
        );
        // The database is untouched: nothing bound, no token exchange happened.
        let ns = registry_ns(&svc, &svc.default_db_id).await;
        assert!(crate::sync_settings::get_bound_tenant(&ns)
            .await
            .unwrap()
            .is_none());
        assert!(worker.token_requests().is_empty());
        // A redirect that arrives late reaches nothing.
        assert!(!port_open(port).await, "a late redirect has nowhere to go");
    }

    #[tokio::test]
    async fn cancel_sign_in_with_nothing_in_progress_changes_nothing() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, _pg) = svc_for_worker(&worker, "").await;
        let mut rx = svc.status_rx.clone();
        rx.mark_unchanged();
        let before = svc.status_tx.borrow().clone();

        assert!(!cancel(&svc).await);
        assert!(!cancel(&svc).await, "idempotent");

        assert!(!rx.has_changed().unwrap(), "no status event is sent");
        assert_eq!(*svc.status_tx.borrow(), before);
    }

    #[tokio::test]
    async fn cancel_sign_in_twice_cancels_once_and_a_new_attempt_can_start() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, _pg) = svc_for_worker(&worker, "").await;

        let first = start_waiting_signin(&svc, "a1").await;
        assert!(cancel(&svc).await);
        assert!(!cancel(&svc).await, "the second cancel finds nothing");
        assert!(port_closes(first).await);

        let second = start_waiting_signin(&svc, "a2").await;
        assert!(
            port_open(second).await,
            "a fresh attempt works after a cancel"
        );
        assert!(cancel(&svc).await);
        assert!(port_closes(second).await);
    }

    #[tokio::test]
    async fn a_newer_sign_in_replaces_the_older_one_and_cancel_restores_the_original_status() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, _pg) = svc_for_worker(&worker, "").await;
        let before = svc.status_tx.borrow().clone();

        let first = start_waiting_signin(&svc, "a1").await;
        let second = start_waiting_signin(&svc, "a2").await;

        assert!(
            port_closes(first).await,
            "the older attempt's listener is closed"
        );
        assert!(port_open(second).await);
        assert!(cancel(&svc).await);
        assert!(port_closes(second).await);
        assert_eq!(
            *svc.status_tx.borrow(),
            before,
            "the status goes back to before the FIRST attempt, not to the older attempt's report"
        );
    }

    #[tokio::test]
    async fn a_cancel_that_lands_as_the_browser_step_ends_binds_nothing() {
        use crate::auth::fake_worker::{browser_redirect, parse_authorize};
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, _pg) = svc_for_worker(&worker, "").await;
        let w = worker.clone();
        svc.start_signin("a1".into(), String::new(), move |url| {
            let a = parse_authorize(url);
            let code = w.issue_code(&a.challenge, "tenant_acme");
            tokio::spawn(async move {
                browser_redirect(&a.redirect_uri, &format!("code={code}&state={}", a.state)).await;
            });
            Ok(())
        })
        .await
        .unwrap();
        // The cancel holds the slot until the task has its code and is waiting for it.
        let w = worker.clone();
        let landed = svc
            .signin
            .cancel_while_a_task_waits(&svc.status_tx, async move {
                for _ in 0..250 {
                    if !w.token_requests().is_empty() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                tokio::time::sleep(Duration::from_millis(300)).await;
            })
            .await;
        assert!(landed);
        // The task finished its browser step, found the attempt gone and dropped the code.
        tokio::time::sleep(Duration::from_millis(500)).await;
        let ns = registry_ns(&svc, &svc.default_db_id).await;
        assert!(crate::sync_settings::get_bound_tenant(&ns)
            .await
            .unwrap()
            .is_none());
        assert_ne!(status_state(&svc), PbState::Error as i32);
    }

    #[tokio::test]
    async fn cancel_after_the_browser_step_does_not_undo_a_completed_sign_in() {
        use crate::auth::fake_worker::{browser_redirect, parse_authorize};
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, _pg) = svc_for_worker(&worker, "").await;
        let w = worker.clone();
        svc.start_signin("a1".into(), String::new(), move |url| {
            let a = parse_authorize(url);
            let code = w.issue_code(&a.challenge, "tenant_acme");
            tokio::spawn(async move {
                browser_redirect(&a.redirect_uri, &format!("code={code}&state={}", a.state)).await;
            });
            Ok(())
        })
        .await
        .unwrap();
        let mut waiting = false;
        for _ in 0..250 {
            if svc.bind_choice.is_pending().await {
                waiting = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(waiting, "the browser step finished and the choice is asked");
        CloudSyncServiceGrpc::confirm_bind(
            &svc,
            Request::new(ConfirmBindRequest {
                choice: crate::pb::BindChoice::StartFresh as i32,
            }),
        )
        .await
        .unwrap();

        assert!(!cancel(&svc).await, "nothing is in progress any more");
        let bound_db = database_of(&svc, "tenant_acme").await.expect("bound");
        let ns = registry_ns(&svc, &bound_db).await;
        let (schema, _) = crate::sync_settings::get_bound_tenant(&ns)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(schema, "tenant_acme");
        svc.deactivate_locked().await;
    }

    /// A sign-in the workspace refused in the browser (the person was removed, or no
    /// workspace has the address) ends the attempt at once with its typed reason and the
    /// message the browser page shows, instead of leaving the app waiting until the
    /// attempt times out. Nothing is exchanged, bound or stored.
    #[tokio::test]
    async fn a_sign_in_refused_in_the_browser_reports_its_reason_at_once() {
        use crate::auth::fake_worker::{browser_redirect, parse_authorize};
        for (reason, expected, text) in [
            (
                "removed",
                PbReason::SignInRemoved,
                "m@example.test was removed from the workspace.",
            ),
            (
                "no_workspace",
                PbReason::SignInNoWorkspace,
                "No workspace has m@example.test on its list.",
            ),
        ] {
            let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
            let (svc, _dir, _pg) = svc_for_worker(&worker, "").await;
            let mut rx = svc.status_rx.clone();
            svc.start_signin("a1".into(), String::new(), move |url| {
                let a = parse_authorize(url);
                tokio::spawn(async move {
                    browser_redirect(
                        &a.redirect_uri,
                        &format!(
                            "error=access_denied&reason={reason}&email=m%40example.test&state={}",
                            a.state
                        ),
                    )
                    .await;
                });
                Ok(())
            })
            .await
            .unwrap();
            // The attempt's own timeout is 300 s: an answer within seconds is the refusal.
            let ev = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let ev = rx.borrow_and_update().clone();
                    if ev.state == PbState::Error as i32 {
                        return ev;
                    }
                    rx.changed().await.unwrap();
                }
            })
            .await
            .unwrap_or_else(|_| panic!("{reason}: the refusal was not reported at once"));
            assert_eq!(ev.reason, expected as i32, "{reason}: {ev:?}");
            assert!(ev.detail.contains(text), "{reason}: {}", ev.detail);
            assert!(ev.user_email.is_empty(), "{reason}: nobody is signed in");
            assert!(
                worker.token_requests().is_empty(),
                "{reason}: nothing exchanged"
            );
            let ns = registry_ns(&svc, &svc.default_db_id).await;
            assert!(
                crate::sync_settings::get_bound_tenant(&ns)
                    .await
                    .unwrap()
                    .is_none(),
                "{reason}: nothing bound"
            );
            assert!(svc.token_store.current().await.is_none(), "{reason}");
            assert!(!cancel(&svc).await, "{reason}: the attempt is over");
        }
    }

    /// The NodeService the manager serves for `db_id` (in these tests the service's
    /// own `node_service` is a separate store from the registry's default database).
    async fn registry_ns(svc: &CloudSyncSvc, db_id: &str) -> Arc<NodeService> {
        let id = svc.manager.resolve_database_id(Some(db_id)).await.unwrap();
        svc.manager
            .get_or_open(&id)
            .await
            .unwrap()
            .node_service_grpc
            .node_service()
    }

    /// A discovery row for a workspace the account was added to by email.
    fn entry_row(tenant: &str, name: &str, person: &str) -> serde_json::Value {
        serde_json::json!({
            "tenant": tenant, "display_name": name, "person_node_id": person,
            "role": "member", "status": "active", "source": "entry"
        })
    }

    /// A discovery row for the workspace's designated owner, who has no person
    /// node in the workspace yet.
    fn owner_row(tenant: &str, name: &str) -> serde_json::Value {
        serde_json::json!({
            "tenant": tenant, "display_name": name, "person_node_id": null,
            "role": "owner", "status": "active", "source": "owner"
        })
    }

    /// A fake PostgREST whose discovery lists the given rows and whose
    /// `bind_identity` answers `outcome_body`.
    async fn postgrest_with(
        rows: &[serde_json::Value],
        outcome_body: &str,
    ) -> crate::cloud_sync::fake_postgrest::FakePostgrest {
        let pg = crate::cloud_sync::fake_postgrest::FakePostgrest::start().await;
        pg.rpc(
            "my_tenant_memberships",
            "200 OK",
            &serde_json::Value::Array(rows.to_vec()).to_string(),
        );
        pg.rpc("bind_identity", "200 OK", outcome_body);
        pg
    }

    const BOUND_AS_MEMBER: &str =
        r#"{"outcome":"bound","person_node_id":"person-x","status":"active","role":"member"}"#;

    /// The workspaces the sign-in tests choose between, each added by email.
    async fn default_postgrest() -> crate::cloud_sync::fake_postgrest::FakePostgrest {
        postgrest_with(
            &[
                entry_row("tenant_acme", "Acme", "person-acme"),
                entry_row("tenant_beta", "Beta", "person-beta"),
                entry_row("tenant_demo", "Demo", "person-demo"),
                entry_row("tenant_other", "Other", "person-other"),
            ],
            BOUND_AS_MEMBER,
        )
        .await
    }

    async fn svc_for_worker(
        worker: &crate::auth::fake_worker::FakeWorker,
        schema: &str,
    ) -> (
        CloudSyncSvc,
        tempfile::TempDir,
        crate::cloud_sync::fake_postgrest::FakePostgrest,
    ) {
        let pg = default_postgrest().await;
        svc_for_worker_with(worker, schema, pg).await
    }

    async fn svc_for_worker_with(
        worker: &crate::auth::fake_worker::FakeWorker,
        schema: &str,
        pg: crate::cloud_sync::fake_postgrest::FakePostgrest,
    ) -> (
        CloudSyncSvc,
        tempfile::TempDir,
        crate::cloud_sync::fake_postgrest::FakePostgrest,
    ) {
        let mut config = make_test_config();
        config.worker_host = worker.url.clone(); // http://127.0.0.1:PORT (debug only)
        config.base_url = pg.url.clone();
        config.schema = schema.into();
        let (svc, dir) = make_test_svc_with(config).await;
        if !schema.is_empty() {
            super::super::write_tenant_binding(
                &svc.manager,
                &svc.default_db_id,
                schema,
                "c-existing",
                false,
            )
            .await
            .unwrap();
        }
        (svc, dir, pg)
    }

    /// As [`svc_for_worker`], with the Supabase URL pointed at `auth` (the fake's
    /// Supabase Auth refresh route) and the Worker host at `worker_host`.
    async fn svc_for_auth_at(
        auth: &crate::auth::fake_worker::FakeWorker,
        worker_host: &str,
        schema: &str,
    ) -> (CloudSyncSvc, tempfile::TempDir) {
        let mut config = make_test_config();
        config.worker_host = worker_host.into();
        config.base_url = auth.url.clone();
        config.schema = schema.into();
        let (svc, dir) = make_test_svc_with(config).await;
        super::super::write_tenant_binding(
            &svc.manager,
            &svc.default_db_id,
            schema,
            "c-existing",
            false,
        )
        .await
        .unwrap();
        (svc, dir)
    }

    /// The Worker being down does not touch the session: with the Worker host
    /// refusing connections and Supabase Auth up, a due token is refreshed
    /// (`TriggerSync`), the rotated token reaches the workspace's keychain item,
    /// and no request goes to the Worker.
    #[tokio::test]
    async fn trigger_sync_refreshes_at_supabase_auth_while_the_worker_is_down() {
        let auth = crate::auth::fake_worker::FakeWorker::start().await;
        // Nothing listens on port 1: the Worker is unreachable.
        let (svc, _dir) = svc_for_auth_at(&auth, "http://127.0.0.1:1", "tenant_demo").await;
        svc.token_store
            .set(TokenEntry {
                access_token: "old".into(),
                refresh_token: Some("rt-old".into()),
                expires_at: Utc::now() + ChronoDuration::seconds(10),
            })
            .await;

        svc.trigger_sync(Request::new(TriggerSyncRequest {}))
            .await
            .expect("refresh succeeds with the Worker down");

        assert_eq!(auth.refresh_requests().len(), 1);
        assert_eq!(
            svc.token_store
                .current()
                .await
                .unwrap()
                .refresh_token
                .as_deref(),
            Some("refreshed-rt")
        );
        let saved =
            crate::auth::session::load(&*svc.secrets.store_for("tenant_demo"), &svc.config.user_id)
                .expect("TriggerSync saves the rotated token");
        assert_eq!(saved.refresh_token, "refreshed-rt");
    }

    /// A throttle or outage at Supabase Auth keeps the session: the call is
    /// `unavailable` (not `unauthenticated`), the token and the keychain item
    /// stay, and the state is never `ReauthRequired`.
    #[tokio::test]
    async fn trigger_sync_keeps_the_session_on_a_throttle_or_outage() {
        for status in ["429 Too Many Requests", "503 Service Unavailable"] {
            let auth = crate::auth::fake_worker::FakeWorker::start().await;
            auth.set_refresh_response(status, "{}");
            let (svc, _dir) = svc_for_auth_at(&auth, "http://127.0.0.1:1", "tenant_demo").await;
            crate::auth::session::save(
                &*svc.secrets.store_for("tenant_demo"),
                &svc.config.user_id,
                "rt-old",
            )
            .unwrap();
            svc.token_store
                .set(TokenEntry {
                    access_token: "old".into(),
                    refresh_token: Some("rt-old".into()),
                    expires_at: Utc::now() + ChronoDuration::seconds(10),
                })
                .await;

            let err = svc
                .trigger_sync(Request::new(TriggerSyncRequest {}))
                .await
                .expect_err("transient");
            assert_eq!(err.code(), tonic::Code::Unavailable, "{status}");
            assert!(svc.token_store.current().await.is_some(), "{status}");
            assert!(
                svc.refresh_lock.lock().await.retry_at().is_some(),
                "{status}: the retry is scheduled, not abandoned"
            );
            let saved = crate::auth::session::load(
                &*svc.secrets.store_for("tenant_demo"),
                &svc.config.user_id,
            )
            .expect("keychain item kept");
            assert_eq!(saved.refresh_token, "rt-old", "{status}");
        }
    }

    #[tokio::test]
    async fn sign_in_binds_the_named_workspace_and_keeps_one_keychain_item_for_it() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, _pg) = svc_for_worker(&worker, "").await;
        let default_ns = registry_ns(&svc, &svc.default_db_id).await;
        assert!(crate::sync_settings::get_bound_tenant(&default_ns)
            .await
            .unwrap()
            .is_none());

        let workspace = legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        assert_eq!(workspace, "tenant_acme");

        // The database is bound to exactly the workspace the token response named.
        let (schema, collection) = crate::sync_settings::get_bound_tenant(&default_ns)
            .await
            .unwrap()
            .expect("bound");
        assert_eq!(schema, "tenant_acme");
        assert!(collection.is_empty(), "no landing collection is minted");
        // Binding does not opt the database into pushing: that waits for the
        // person's confirmation.
        assert!(!crate::sync_settings::get_sync_enabled(&default_ns)
            .await
            .unwrap());

        // The refresh token is in that workspace's keychain item and nowhere else.
        let item =
            crate::auth::session::load(&*svc.secrets.store_for("tenant_acme"), &svc.config.user_id)
                .expect("item for the named workspace");
        assert_eq!(item.refresh_token, "refresh-1");
        for other in ["tenant_demo", "tenant_public", ""] {
            assert!(
                crate::auth::session::load(&*svc.secrets.store_for(other), &svc.config.user_id)
                    .is_none(),
                "no item for {other:?}"
            );
        }
        // The access token is in memory.
        assert_eq!(
            svc.token_store.current().await.unwrap().access_token,
            crate::auth::fake_worker::access_token()
        );
        svc.deactivate_locked().await;
    }

    async fn database_count(svc: &CloudSyncSvc) -> usize {
        svc.manager.list().await.databases.len()
    }

    async fn database_name(svc: &CloudSyncSvc, db_id: &str) -> String {
        svc.manager
            .list()
            .await
            .databases
            .into_iter()
            .find(|l| l.entry.id.as_str() == db_id)
            .map(|l| l.entry.name)
            .expect("registered")
    }

    async fn active_database(svc: &CloudSyncSvc) -> Option<String> {
        svc.active.lock().await.as_ref().map(|a| a.db_id.clone())
    }

    /// The registered database whose registry mirror says it carries `schema`.
    async fn database_of(svc: &CloudSyncSvc, schema: &str) -> Option<String> {
        svc.manager
            .list()
            .await
            .databases
            .into_iter()
            .find(|l| {
                crate::sync_settings::registry_bound_schema(&l.entry.extensions) == Some(schema)
            })
            .map(|l| l.entry.id.to_string())
    }

    /// Signing in to a second workspace while the active database is bound to the first
    /// creates a new empty database for it, binds and activates it; the first database
    /// keeps its binding and its content. An unbound sign-in reuses the current database.
    #[tokio::test]
    async fn a_second_workspace_gets_its_own_new_empty_database_and_the_first_stays_bound() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, _pg) = svc_for_worker(&worker, "").await;
        let default_ns = registry_ns(&svc, &svc.default_db_id).await;

        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        assert_eq!(
            database_count(&svc).await,
            1,
            "an unbound sign-in reuses the current database"
        );
        assert_eq!(
            active_database(&svc).await.as_deref(),
            Some(svc.default_db_id.as_str())
        );
        let note = write_local_note(&default_ns, "acme note").await;
        assert_eq!(note, "acme note");

        legacy_sign_in(&svc, &worker, "tenant_beta").await.unwrap();

        assert_eq!(database_count(&svc).await, 2, "one new database");
        let beta_db = database_of(&svc, "tenant_beta")
            .await
            .expect("beta database");
        assert_ne!(beta_db, svc.default_db_id);
        assert_eq!(
            database_of(&svc, "tenant_acme").await,
            Some(svc.default_db_id.clone())
        );
        // The first database is bound as before, with its content, and has left the
        // connected state; the new one is bound, active, empty and named for the workspace.
        assert_eq!(
            crate::sync_settings::get_bound_tenant(&default_ns)
                .await
                .unwrap()
                .unwrap()
                .0,
            "tenant_acme"
        );
        assert_eq!(
            crate::sync_settings::get_auth_status(&default_ns)
                .await
                .unwrap(),
            crate::sync_settings::AUTH_LOCAL
        );
        let beta_ns = registry_ns(&svc, &beta_db).await;
        assert_eq!(
            crate::sync_settings::get_bound_tenant(&beta_ns)
                .await
                .unwrap()
                .unwrap()
                .0,
            "tenant_beta"
        );
        assert_eq!(
            crate::sync_settings::get_auth_status(&beta_ns)
                .await
                .unwrap(),
            crate::sync_settings::AUTH_CONNECTED
        );
        assert!(
            beta_ns
                .query_nodes_by_type("text", false)
                .await
                .unwrap()
                .iter()
                .all(|n| n.content != "acme note"),
            "the new database holds none of the first workspace's content"
        );
        let name = svc
            .manager
            .list()
            .await
            .databases
            .into_iter()
            .find(|l| l.entry.id.as_str() == beta_db)
            .unwrap()
            .entry
            .name;
        assert_eq!(name, "Beta", "named for the workspace");
        assert_eq!(active_database(&svc).await, Some(beta_db.clone()));
        // Both workspaces keep a keychain item; the first sync of the new one waits for
        // the person.
        for schema in ["tenant_acme", "tenant_beta"] {
            assert!(
                crate::auth::session::load(&*svc.secrets.store_for(schema), &svc.config.user_id)
                    .is_some(),
                "item for {schema}"
            );
        }
        // A database this sign-in created holds nothing to confirm (ADR-106).
        assert!(!svc.first_sync.is_pending().await);
        assert!(crate::sync_settings::get_sync_enabled(&beta_ns)
            .await
            .unwrap());
        svc.deactivate_locked().await;
    }

    // ── ADR-106: a workspace starts from one local database, everyone else gets a copy ──

    const BOUND_AS_OWNER: &str = r#"{"outcome":"bound","status":"active","role":"owner"}"#;

    /// A discovery row for a person who already holds an identity in the workspace
    /// (the owner on another device, or after unbinding).
    fn bound_row(tenant: &str, name: &str, person: &str) -> serde_json::Value {
        serde_json::json!({
            "tenant": tenant, "display_name": name, "person_node_id": person,
            "role": "owner", "status": "active", "source": "bound"
        })
    }

    /// Every text node of a database as (id, content).
    async fn text_nodes(ns: &Arc<NodeService>) -> Vec<(String, String)> {
        let mut nodes: Vec<(String, String)> = ns
            .query_nodes_by_type("text", false)
            .await
            .unwrap()
            .into_iter()
            .map(|n| (n.id, n.content))
            .collect();
        nodes.sort();
        nodes
    }

    /// Everything a database holds that a bind must not change: every node of every type
    /// (the settings node and the seeds included) and the settings' `auth_status`.
    #[derive(Debug, Clone, PartialEq, Eq)]
    struct Snapshot {
        nodes: Vec<(String, String, String, String)>,
        auth_status: String,
    }

    async fn snapshot(ns: &Arc<NodeService>) -> Snapshot {
        let mut nodes: Vec<(String, String, String, String)> = ns
            .query_nodes(nodespace_sync::built_in_policy::every_local_node())
            .await
            .unwrap()
            .into_iter()
            .map(|n| (n.id, n.node_type, n.content, n.properties.to_string()))
            .collect();
        nodes.sort();
        Snapshot {
            nodes,
            auth_status: crate::sync_settings::get_auth_status(ns)
                .await
                .unwrap()
                .to_string(),
        }
    }

    /// The database is still registered, unbound, and holds exactly what it held before
    /// (every node of every type, and its `auth_status`), file included.
    async fn assert_set_aside(svc: &CloudSyncSvc, db_id: &str, before: &Snapshot, why: &str) {
        let listing = svc
            .manager
            .list()
            .await
            .databases
            .into_iter()
            .find(|l| l.entry.id.as_str() == db_id)
            .unwrap_or_else(|| panic!("{why}: the database is no longer registered"));
        assert!(listing.entry.path.exists(), "{why}: its file is gone");
        assert_eq!(
            crate::sync_settings::registry_bound_schema(&listing.entry.extensions),
            None,
            "{why}: it is bound"
        );
        let ns = registry_ns(svc, db_id).await;
        assert!(
            crate::sync_settings::get_bound_tenant(&ns)
                .await
                .unwrap()
                .is_none(),
            "{why}: it is bound"
        );
        let now = snapshot(&ns).await;
        assert_eq!(now.auth_status, before.auth_status, "{why}: auth_status");
        let lost: Vec<_> = before
            .nodes
            .iter()
            .filter(|n| !now.nodes.contains(n))
            .collect();
        let added: Vec<_> = now
            .nodes
            .iter()
            .filter(|n| !before.nodes.contains(n))
            .collect();
        assert!(
            lost.is_empty() && added.is_empty(),
            "{why}: its content changed; lost {lost:?}; added {added:?}"
        );
    }

    /// Data safety: a person who joins never binds the database they have. Nothing is
    /// created until they answer; then a new empty database is bound and activated, the
    /// earlier one stays registered, unbound and untouched, and none of its content
    /// reaches the workspace.
    #[tokio::test]
    async fn a_member_gets_a_new_empty_database_and_the_earlier_one_is_set_aside_untouched() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, pg) = svc_for_worker(&worker, "").await;
        let old_ns = registry_ns(&svc, &svc.default_db_id).await;
        write_local_note(&old_ns, "private before joining").await;
        let before = snapshot(&old_ns).await;
        assert!(!before.nodes.is_empty());

        // The browser step ends: the daemon asks, and nothing is created, bound or sent.
        let workspace = browser_sign_in_unanswered(&svc, &worker, "tenant_acme")
            .await
            .unwrap();
        assert_eq!(workspace, "tenant_acme");
        assert!(svc.bind_choice.is_pending().await);
        let event = svc.status_tx.borrow().clone();
        assert_eq!(event.state, PbState::AwaitingBindChoice as i32);
        let prompt = event.bind_choice.expect("the prompt");
        assert_eq!(prompt.workspace_name, "Acme");
        assert!(!prompt.owner_first_bind);
        assert!(!prompt.current_database_name.is_empty());
        assert_eq!(database_count(&svc).await, 1, "nothing was created");
        assert_set_aside(&svc, &svc.default_db_id, &before, "while waiting").await;
        assert!(
            pg.rpc_calls("bind_identity").is_empty(),
            "nothing was bound"
        );
        assert!(svc.token_store.current().await.is_none());

        answer_parked(&svc, BindChoice::StartFresh).await.unwrap();

        assert_eq!(database_count(&svc).await, 2);
        let new_db = database_of(&svc, "tenant_acme").await.expect("bound copy");
        assert_ne!(new_db, svc.default_db_id, "the earlier database was bound");
        assert_set_aside(&svc, &svc.default_db_id, &before, "after the bind").await;
        let new_ns = registry_ns(&svc, &new_db).await;
        assert!(
            text_nodes(&new_ns)
                .await
                .iter()
                .all(|(_, c)| c != "private before joining"),
            "the new database holds none of the earlier content"
        );
        assert_eq!(active_database(&svc).await, Some(new_db));
        // A member's bind carries only the person discovery returned, never local fields.
        let call = pg.rpc_calls("bind_identity").remove(0).json();
        assert_eq!(call["p_person"], "person-acme");
        assert!(call.get("p_person_fields").is_none(), "{call}");
        // No first-sync push, gate or confirmation: the new database has nothing to confirm.
        assert!(!svc.first_sync.is_pending().await);
        assert!(crate::sync_settings::get_sync_enabled(&new_ns)
            .await
            .unwrap());
        // Nothing of the set-aside database reaches the workspace.
        let old_ids: Vec<String> = before.nodes.iter().map(|n| n.0.clone()).collect();
        for w in pg.writes_other_than_bind() {
            assert!(
                !w.body.contains("private before joining")
                    && !old_ids.iter().any(|id| w.body.contains(id.as_str())),
                "a request carried the set-aside database's content: {} {}",
                w.path,
                w.body
            );
        }
        svc.deactivate_locked().await;
    }

    /// Binds a new database that holds a seeded root with a body beneath it, as a member
    /// or as the owner, straight through `bind_workspace`; returns the root and the body ids
    /// and the sync state the bind left.
    async fn bind_database_with_a_seeded_root(
        owner: bool,
    ) -> (
        String,
        String,
        Arc<Mutex<nodespace_sync::state::SyncStateManager>>,
        u64,
    ) {
        use base64::Engine as _;
        let (svc, dir) = make_test_svc().await;
        let entry = svc
            .manager
            .create("Seeded".into(), Some(dir.path().join("seeded.db")))
            .await
            .unwrap();
        let db_id = entry.id.to_string();
        let ns = registry_ns(&svc, &db_id).await;
        let root = ns
            .create_node_with_parent(nodespace_core::services::CreateNodeParams {
                id: Some("7b2e1b4f-6c8d-4e3f-8b22-123456789abc".into()),
                node_type: "text".into(),
                content: "a seeded skill".into(),
                parent_id: None,
                position: nodespace_core::services::InsertPositionOwned::End,
                properties: serde_json::json!({"_seed": {"key": "k"}}),
                lifecycle_status: None,
            })
            .await
            .unwrap();
        let body = ns
            .create_node_with_parent(nodespace_core::services::CreateNodeParams {
                id: None,
                node_type: "text".into(),
                content: "its body".into(),
                parent_id: Some(root.clone()),
                position: nodespace_core::services::InsertPositionOwned::End,
                properties: serde_json::json!({}),
                lifecycle_status: None,
            })
            .await
            .unwrap();
        let version = ns.get_node(&root).await.unwrap().unwrap().version.max(0) as u64;
        let (row, outcome) = if owner {
            (owner_row("tenant_acme", "Acme"), BOUND_AS_OWNER)
        } else {
            (
                entry_row("tenant_acme", "Acme", "person-ws-1"),
                MEMBER_BOUND,
            )
        };
        let pg = postgrest_with(&[row], outcome).await;
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(br#"{"sub":"11111111-2222-3333-4444-555555555555"}"#);
        let jwt = format!("h.{payload}.s");
        let journal = super::super::apply::journal_for_user(
            &svc.state_root,
            &svc.config.user_id,
            &svc.conflict_tx,
        );
        let ctx = super::super::bind::BindContext {
            manager: &svc.manager,
            db_id: &db_id,
            ns: &ns,
            sync_state: &svc.sync_state,
            journal: &journal,
            base_url: &pg.url,
            anon_key: "anon",
            fresh_database: true,
        };
        let result = super::super::bind::bind_workspace(&ctx, &jwt, "tenant_acme", None)
            .await
            .unwrap();
        assert!(matches!(result, super::super::bind::BindResult::Bound(_)));
        let state = svc.sync_state.clone();
        let st = state.lock().await;
        assert!(
            !st.has_synced_id(&body),
            "a body is never marked: it is the device's own"
        );
        drop(st);
        svc.deactivate_locked().await;
        (root, body, state, version)
    }

    /// A member's new database holds the seeded roots its build created; they count as
    /// synced at their version, so the sweep never sends them and the workspace's copies
    /// replace them on the first pull (ADR-106).
    #[tokio::test]
    async fn a_members_seeded_roots_are_synced_baseline_at_bind_and_never_pushed() {
        let (root, body, state, version) = bind_database_with_a_seeded_root(false).await;
        let st = state.lock().await;
        assert!(st.has_synced_id(&root));
        assert!(
            st.is_unconfirmed_root(&root),
            "held back until the workspace's copy arrives"
        );
        let local: std::collections::HashMap<String, u64> = [(root.clone(), version)].into();
        assert!(
            st.find_unsynced_nodes(&local).is_empty(),
            "the root is not unsynced"
        );
        assert!(!st.has_synced_id(&body));
    }

    /// The owner's first bind publishes: its seeded roots are not baseline, so the sweep
    /// sends them (bodies stay on the device).
    #[tokio::test]
    async fn an_owners_first_bind_does_not_mark_its_seeded_roots_synced() {
        let (root, _body, state, version) = bind_database_with_a_seeded_root(true).await;
        let st = state.lock().await;
        assert!(!st.has_synced_id(&root));
        assert!(
            !st.is_unconfirmed_root(&root),
            "the owner's root is published"
        );
        let local: std::collections::HashMap<String, u64> = [(root.clone(), version)].into();
        assert_eq!(st.find_unsynced_nodes(&local), vec![root]);
    }

    /// The set-aside database can be switched to like any other: activating it works and
    /// it stays unbound, so nothing syncs from it.
    #[tokio::test]
    async fn a_set_aside_database_can_be_switched_to_and_stays_unbound() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, _pg) = svc_for_worker(&worker, "").await;
        let old_ns = registry_ns(&svc, &svc.default_db_id).await;
        write_local_note(&old_ns, "kept").await;
        browser_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        assert_ne!(
            active_database(&svc).await.as_deref(),
            Some(svc.default_db_id.as_str())
        );
        let before = snapshot(&old_ns).await;

        let (running, schema) = svc.activate(svc.default_db_id.clone()).await.unwrap();

        assert!(!running, "an unbound database starts no session");
        assert!(schema.is_empty());
        assert_set_aside(&svc, &svc.default_db_id, &before, "after switching").await;
        svc.deactivate_locked().await;
    }

    /// Declining (CancelSignIn) at the question changes nothing: no database is created,
    /// nothing is bound, the earlier database is as it was.
    #[tokio::test]
    async fn declining_the_bind_choice_changes_nothing() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, pg) = svc_for_worker(&worker, "").await;
        let old_ns = registry_ns(&svc, &svc.default_db_id).await;
        write_local_note(&old_ns, "mine").await;
        let before = snapshot(&old_ns).await;
        browser_sign_in_unanswered(&svc, &worker, "tenant_acme")
            .await
            .unwrap();
        assert!(svc.bind_choice.is_pending().await);

        assert!(cancel(&svc).await, "a sign-in was waiting");

        assert!(!svc.bind_choice.is_pending().await);
        assert_eq!(status_state(&svc), PbState::Disconnected as i32);
        assert_eq!(database_count(&svc).await, 1);
        assert_set_aside(&svc, &svc.default_db_id, &before, "after declining").await;
        assert!(pg.rpc_calls("bind_identity").is_empty());
        // There is nothing left to answer.
        let err = CloudSyncServiceGrpc::confirm_bind(
            &svc,
            Request::new(ConfirmBindRequest {
                choice: crate::pb::BindChoice::StartFresh as i32,
            }),
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    }

    /// The RPC refuses an unspecified answer and does not consume the waiting sign-in.
    #[tokio::test]
    async fn confirm_bind_refuses_an_unspecified_choice_and_keeps_waiting() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, _pg) = svc_for_worker(&worker, "").await;
        browser_sign_in_unanswered(&svc, &worker, "tenant_acme")
            .await
            .unwrap();

        let err = CloudSyncServiceGrpc::confirm_bind(
            &svc,
            Request::new(ConfirmBindRequest { choice: 0 }),
        )
        .await
        .unwrap_err();

        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(svc.bind_choice.is_pending().await);
        CloudSyncServiceGrpc::confirm_bind(
            &svc,
            Request::new(ConfirmBindRequest {
                choice: crate::pb::BindChoice::StartFresh as i32,
            }),
        )
        .await
        .unwrap();
        assert!(database_of(&svc, "tenant_acme").await.is_some());
        svc.deactivate_locked().await;
    }

    fn confirm_bind_request(choice: crate::pb::BindChoice) -> Request<ConfirmBindRequest> {
        Request::new(ConfirmBindRequest {
            choice: choice as i32,
        })
    }

    /// Only the owner's first bind can bind the database the person has: a member who sends
    /// that answer is refused, nothing changes, and the sign-in keeps waiting so the person
    /// can answer again.
    #[tokio::test]
    async fn a_member_cannot_choose_to_bind_the_database_they_have_and_may_answer_again() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, pg) = svc_for_worker(&worker, "").await;
        let old_ns = registry_ns(&svc, &svc.default_db_id).await;
        write_local_note(&old_ns, "mine").await;
        let before = snapshot(&old_ns).await;
        browser_sign_in_unanswered(&svc, &worker, "tenant_acme")
            .await
            .unwrap();

        let err = CloudSyncServiceGrpc::confirm_bind(
            &svc,
            confirm_bind_request(crate::pb::BindChoice::UseCurrent),
        )
        .await
        .unwrap_err();

        assert!(err.message().contains("owner's first bind"), "{err}");
        assert_eq!(database_count(&svc).await, 1);
        assert_set_aside(&svc, &svc.default_db_id, &before, "after the refusal").await;
        assert!(pg.rpc_calls("bind_identity").is_empty());
        assert!(svc.bind_choice.is_pending().await, "still waiting");
        assert_eq!(status_state(&svc), PbState::AwaitingBindChoice as i32);

        // A transient discovery failure at the answer keeps it waiting too.
        pg.rpc("my_tenant_memberships", "500 Internal Server Error", "{}");
        let err = CloudSyncServiceGrpc::confirm_bind(
            &svc,
            confirm_bind_request(crate::pb::BindChoice::StartFresh),
        )
        .await
        .unwrap_err();
        assert!(err.message().contains("Could not bind"), "{err}");
        assert!(svc.bind_choice.is_pending().await, "still waiting");
        assert_eq!(database_count(&svc).await, 1, "nothing was created");
        pg.rpc(
            "my_tenant_memberships",
            "200 OK",
            &serde_json::json!([entry_row("tenant_acme", "Acme", "person-acme")]).to_string(),
        );

        CloudSyncServiceGrpc::confirm_bind(
            &svc,
            confirm_bind_request(crate::pb::BindChoice::StartFresh),
        )
        .await
        .unwrap();
        assert!(database_of(&svc, "tenant_acme").await.is_some());
        assert_set_aside(&svc, &svc.default_db_id, &before, "after the bind").await;
        svc.deactivate_locked().await;
    }

    /// A transient discovery failure while another workspace is live must not end that
    /// workspace's session: the failure is reported on the live session.
    #[tokio::test]
    async fn a_discovery_failure_while_a_workspace_is_live_leaves_its_session_running() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, pg) = svc_for_worker(&worker, "").await;
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        assert_eq!(
            active_database(&svc).await.as_deref(),
            Some(svc.default_db_id.as_str())
        );
        pg.rpc("my_tenant_memberships", "500 Internal Server Error", "{}");

        let err = browser_sign_in_unanswered(&svc, &worker, "tenant_beta")
            .await
            .expect_err("discovery failed");

        assert!(err.to_string().contains("Could not bind"), "{err}");
        assert_eq!(
            active_database(&svc).await.as_deref(),
            Some(svc.default_db_id.as_str()),
            "the first workspace's session is still the active one"
        );
        let shown = svc.status_rx.borrow().clone();
        assert_eq!(shown.state, PbState::Error as i32);
        assert!(!shown.user_email.is_empty(), "shown on the live session");
        assert!(!svc.bind_choice.is_pending().await);
        svc.deactivate_locked().await;
    }

    /// Start a real sign-in (so the attempt is registered and remembers the status before it)
    /// and wait until it is parked at the bind choice.
    async fn start_until_parked(
        svc: &CloudSyncSvc,
        worker: &Arc<crate::auth::fake_worker::FakeWorker>,
        workspace: &'static str,
        attempt: &str,
    ) {
        use crate::auth::fake_worker::{browser_redirect, parse_authorize};
        let w = worker.clone();
        svc.start_signin(attempt.into(), String::new(), move |url| {
            let a = parse_authorize(url);
            let code = w.issue_code(&a.challenge, workspace);
            tokio::spawn(async move {
                browser_redirect(&a.redirect_uri, &format!("code={code}&state={}", a.state)).await;
            });
            Ok(())
        })
        .await
        .unwrap();
        for _ in 0..250 {
            if svc.bind_choice.is_pending().await {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("the sign-in never reached the choice");
    }

    /// Cancelling at the question puts back the status the first workspace's session had, not a
    /// signed-out one.
    #[tokio::test]
    async fn declining_the_choice_restores_the_first_workspaces_status() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, _pg) = svc_for_worker(&worker, "").await;
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        let first_status = svc.status_tx.borrow().clone();
        let first_db = active_database(&svc).await;
        let first_ns = registry_ns(&svc, &svc.default_db_id).await;
        let before = snapshot(&first_ns).await;

        start_until_parked(&svc, &worker, "tenant_beta", "a1").await;
        assert_eq!(status_state(&svc), PbState::AwaitingBindChoice as i32);
        assert!(cancel(&svc).await);

        assert_eq!(*svc.status_tx.borrow(), first_status);
        assert_eq!(active_database(&svc).await, first_db);
        assert_eq!(database_count(&svc).await, 1);
        assert_eq!(
            snapshot(&first_ns).await,
            before,
            "the first database is untouched"
        );
        svc.deactivate_locked().await;
    }

    /// The question times out: the sign-in and its token are dropped and the status goes back.
    #[tokio::test]
    async fn an_unanswered_bind_choice_expires_and_restores_the_status() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, _pg) = svc_for_worker(&worker, "").await;
        let before = svc.status_tx.borrow().clone();
        start_until_parked(&svc, &worker, "tenant_acme", "a1").await;
        assert_eq!(status_state(&svc), PbState::AwaitingBindChoice as i32);

        tokio::time::pause();
        tokio::time::advance(super::super::bind_choice::BIND_CHOICE_TTL + Duration::from_secs(1))
            .await;
        for _ in 0..50 {
            if !svc.bind_choice.is_pending().await {
                break;
            }
            tokio::task::yield_now().await;
        }

        assert!(
            !svc.bind_choice.is_pending().await,
            "the sign-in was dropped"
        );
        assert_eq!(*svc.status_tx.borrow(), before);
        assert_eq!(database_count(&svc).await, 1);
        // Nothing is left to answer.
        let err = CloudSyncServiceGrpc::confirm_bind(
            &svc,
            confirm_bind_request(crate::pb::BindChoice::StartFresh),
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    }

    /// An attempt that finishes after a newer one began does not park over it.
    #[tokio::test]
    async fn an_older_attempt_does_not_park_over_a_newer_one() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, _pg) = svc_for_worker(&worker, "").await;
        let (task, outcome) = browser_step(&svc, &worker, "tenant_acme").await.unwrap();
        // Attempt 2 begins (it takes the next epoch and announces itself on the status stream).
        let _newer_task = svc.begin_signin().await.unwrap();
        let _newer = svc.signin.register("a2", &svc.status_tx).await;

        task.complete(outcome).await.unwrap();

        assert!(
            !svc.bind_choice.is_pending().await,
            "the older attempt was dropped"
        );
        assert_eq!(status_state(&svc), PbState::Authenticating as i32);
    }

    fn moved_on_status() -> SyncStatusEvent {
        SyncStatusEvent {
            state: PbState::Connected as i32,
            user_email: "someone@example.test".into(),
            ..Default::default()
        }
    }

    /// A new sign-in that replaces a parked one goes back to the status from before the old
    /// question first, so a later cancel of the new attempt restores that, not the stale question.
    #[tokio::test]
    async fn a_new_sign_in_after_a_parked_one_does_not_remember_the_stale_question() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, _pg) = svc_for_worker(&worker, "").await;
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        let first_status = svc.status_tx.borrow().clone();
        start_until_parked(&svc, &worker, "tenant_beta", "a1").await;
        assert_eq!(status_state(&svc), PbState::AwaitingBindChoice as i32);

        // A second attempt starts and waits in its browser.
        let port = start_waiting_signin(&svc, "a2").await;
        assert!(
            !svc.bind_choice.is_pending().await,
            "the old question is gone"
        );
        assert!(cancel(&svc).await);

        assert_eq!(
            *svc.status_tx.borrow(),
            first_status,
            "not the stale question"
        );
        assert!(port_closes(port).await);
        svc.deactivate_locked().await;
    }

    /// A cancel or sign-out that lands while an answer is being worked on wins: the re-park
    /// of the refused answer is dropped with its token, and the status goes back.
    #[tokio::test]
    async fn a_cancel_or_sign_out_while_an_answer_is_worked_on_wins_over_the_re_park() {
        for sign_out in [false, true] {
            let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
            let (svc, _dir, _pg) = svc_for_worker(&worker, "").await;
            let before = svc.status_tx.borrow().clone();
            start_until_parked(&svc, &worker, "tenant_acme", "a1").await;
            // `ConfirmBind` has taken the sign-in and keeps a copy to put back.
            let taken = svc.bind_choice.take().await.expect("parked");
            let again = taken.duplicate();

            if sign_out {
                svc.do_sign_out().await;
            } else {
                assert!(!cancel(&svc).await, "nothing is parked to cancel");
            }
            let parked = svc.bind_choice.park(again, svc.status_tx.clone()).await;

            assert!(!parked, "sign_out={sign_out}: the re-park lost");
            assert!(!svc.bind_choice.is_pending().await, "sign_out={sign_out}");
            if !sign_out {
                assert_eq!(
                    *svc.status_tx.borrow(),
                    before,
                    "the stale question is gone"
                );
            } else {
                assert_ne!(status_state(&svc), PbState::AwaitingBindChoice as i32);
            }
        }
    }

    /// An answer that was refused while a newer sign-in parked does not overwrite it.
    #[tokio::test]
    async fn a_re_park_does_not_overwrite_a_newer_sign_in_that_parked() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, _pg) = svc_for_worker(&worker, "").await;
        start_until_parked(&svc, &worker, "tenant_acme", "a1").await;
        let taken = svc.bind_choice.take().await.expect("parked");
        let again = taken.duplicate();
        // Sign-in B starts and parks while A's answer is being worked on.
        start_until_parked(&svc, &worker, "tenant_beta", "a2").await;

        let parked = svc.bind_choice.park(again, svc.status_tx.clone()).await;

        assert!(!parked);
        let shown = svc
            .status_tx
            .borrow()
            .bind_choice
            .clone()
            .expect("B's question");
        assert_eq!(shown.workspace_name, "Beta", "B is still the one waiting");
        assert!(svc.bind_choice.is_pending().await);
        svc.deactivate_locked().await;
    }

    /// Expiry and cancel put the status back only while the stream still shows the question.
    #[tokio::test]
    async fn expiry_and_cancel_leave_a_status_that_moved_on_alone() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, _pg) = svc_for_worker(&worker, "").await;
        start_until_parked(&svc, &worker, "tenant_acme", "a1").await;
        let _ = svc.status_tx.send(moved_on_status());
        assert!(cancel(&svc).await);
        assert_eq!(*svc.status_tx.borrow(), moved_on_status(), "cancel left it");

        start_until_parked(&svc, &worker, "tenant_acme", "a2").await;
        let _ = svc.status_tx.send(moved_on_status());
        tokio::time::pause();
        tokio::time::advance(super::super::bind_choice::BIND_CHOICE_TTL + Duration::from_secs(1))
            .await;
        for _ in 0..50 {
            if !svc.bind_choice.is_pending().await {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(!svc.bind_choice.is_pending().await);
        assert_eq!(*svc.status_tx.borrow(), moved_on_status(), "expiry left it");
    }

    /// The timer of an earlier park must not end a later park of the same sign-in: after a
    /// re-park the wait runs a full ten minutes from the re-park.
    #[tokio::test]
    async fn an_old_timer_does_not_clear_a_re_parked_sign_in() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, _pg) = svc_for_worker(&worker, "").await;
        let before = svc.status_tx.borrow().clone();
        start_until_parked(&svc, &worker, "tenant_acme", "a1").await;
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(6 * 60)).await;
        let taken = svc.bind_choice.take().await.expect("parked");
        assert!(svc.bind_choice.park(taken, svc.status_tx.clone()).await);
        // Let the re-park's timer register its deadline at this instant (an advance moves the
        // clock before it yields).
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }

        // The first timer is due now (10 minutes after the first park).
        tokio::time::advance(Duration::from_secs(5 * 60)).await;
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        assert!(
            svc.bind_choice.is_pending().await,
            "the old timer did not clear it"
        );
        assert_eq!(status_state(&svc), PbState::AwaitingBindChoice as i32);

        // The re-park's own timer ends it (ten minutes after the re-park, at minute 16).
        tokio::time::advance(Duration::from_secs(5 * 60)).await;
        for _ in 0..50 {
            tokio::time::advance(Duration::from_secs(1)).await;
            if !svc.bind_choice.is_pending().await {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(!svc.bind_choice.is_pending().await);
        assert_eq!(*svc.status_tx.borrow(), before);
    }

    /// A bind that fails leaves nothing behind: the new database is removed and the
    /// earlier one is untouched.
    #[tokio::test]
    async fn a_refused_member_bind_removes_the_new_database_and_leaves_the_earlier_one_untouched() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, dir, pg) = svc_for_worker(&worker, "").await;
        let old_ns = registry_ns(&svc, &svc.default_db_id).await;
        write_local_note(&old_ns, "mine").await;
        let before = snapshot(&old_ns).await;
        pg.rpc("bind_identity", "200 OK", r#"{"outcome":"refused"}"#);
        let names = |dir: &std::path::Path| -> Vec<String> {
            let mut v: Vec<String> = std::fs::read_dir(dir)
                .map(|d| {
                    d.filter_map(|e| e.ok())
                        .map(|e| e.file_name().to_string_lossy().to_string())
                        .collect()
                })
                .unwrap_or_default();
            v.sort();
            v
        };
        let db_dir = dir.path().to_path_buf();
        let state_dir = svc.handles().state_root.clone();
        let files_before = (names(&db_dir), names(&state_dir));
        browser_sign_in_unanswered(&svc, &worker, "tenant_acme")
            .await
            .unwrap();

        let err = answer_parked(&svc, BindChoice::StartFresh)
            .await
            .expect_err("refused");
        assert_eq!(
            (names(&db_dir), names(&state_dir)),
            files_before,
            "the created database's file, -wal, -shm and sync state are gone"
        );

        assert!(err.to_string().contains("cannot join"), "{err}");
        assert_eq!(database_count(&svc).await, 1, "the new database is gone");
        assert_set_aside(&svc, &svc.default_db_id, &before, "after the failed bind").await;
        assert_eq!(active_database(&svc).await, None);
    }

    /// The owner's first bind offers the choice. Binding the database they have publishes
    /// its content after the existing first-sync confirmation, and creates no database.
    #[tokio::test]
    async fn the_owners_first_bind_can_bind_the_database_they_have_after_the_confirmation() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let pg = postgrest_with(&[owner_row("tenant_acme", "Acme")], BOUND_AS_OWNER).await;
        let (svc, _dir, _pg) = svc_for_worker_with(&worker, "", pg).await;
        let ns = registry_ns(&svc, &svc.default_db_id).await;
        write_local_note(&ns, "the first content").await;

        browser_sign_in_unanswered(&svc, &worker, "tenant_acme")
            .await
            .unwrap();
        let prompt = svc.status_tx.borrow().bind_choice.clone().expect("prompt");
        assert!(prompt.owner_first_bind);
        assert_eq!(database_count(&svc).await, 1);
        assert!(crate::sync_settings::get_bound_tenant(&ns)
            .await
            .unwrap()
            .is_none());

        answer_parked(&svc, BindChoice::UseCurrent).await.unwrap();

        assert_eq!(database_count(&svc).await, 1, "no database was created");
        assert_eq!(
            crate::sync_settings::get_bound_tenant(&ns)
                .await
                .unwrap()
                .unwrap()
                .0,
            "tenant_acme"
        );
        // The content is published only after the existing confirmation.
        assert!(svc.first_sync.is_pending().await);
        assert!(!crate::sync_settings::get_sync_enabled(&ns).await.unwrap());
        svc.deactivate_locked().await;
    }

    /// The set-aside database is listed under a readable name of its own, a numeric suffix
    /// is added when that name is taken, and nothing is deleted.
    #[tokio::test]
    async fn a_set_aside_database_is_listed_as_a_local_copy_with_a_unique_name() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, _pg) = svc_for_worker(&worker, "").await;
        let typed = svc
            .manager
            .resolve_database_id(Some(svc.default_db_id.as_str()))
            .await
            .unwrap();
        svc.manager.rename(&typed, "Notes".into()).await.unwrap();
        let taken = svc
            .manager
            .create("Notes (local copy)".into(), None)
            .await
            .unwrap();

        browser_sign_in(&svc, &worker, "tenant_acme").await.unwrap();

        assert_eq!(
            database_name(&svc, &svc.default_db_id).await,
            "Notes (local copy) 2"
        );
        assert_eq!(
            database_name(&svc, taken.id.as_str()).await,
            "Notes (local copy)"
        );
        let new_db = database_of(&svc, "tenant_acme").await.unwrap();
        assert_eq!(database_name(&svc, &new_db).await, "Acme");
        assert_eq!(database_count(&svc).await, 3, "nothing was deleted");
    }

    /// A set-aside database that is already named as a local copy is not given the suffix
    /// twice, and a database bound to another workspace is not relabelled at all.
    #[tokio::test]
    async fn the_local_copy_suffix_does_not_stack_and_a_bound_database_is_not_relabelled() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, _pg) = svc_for_worker(&worker, "").await;
        let typed = svc
            .manager
            .resolve_database_id(Some(svc.default_db_id.as_str()))
            .await
            .unwrap();
        svc.manager
            .rename(&typed, "Notes (local copy)".into())
            .await
            .unwrap();
        browser_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        assert_eq!(
            database_name(&svc, &svc.default_db_id).await,
            "Notes (local copy)"
        );

        // A database bound to another workspace is not set aside, so it keeps its name.
        let (svc, _dir, _pg) = svc_for_worker(&worker, "tenant_acme").await;
        let typed = svc
            .manager
            .resolve_database_id(Some(svc.default_db_id.as_str()))
            .await
            .unwrap();
        svc.manager.rename(&typed, "Notes".into()).await.unwrap();
        legacy_sign_in(&svc, &worker, "tenant_beta").await.unwrap();
        assert_eq!(database_name(&svc, &svc.default_db_id).await, "Notes");
        assert!(database_of(&svc, "tenant_beta").await.is_some());
    }

    /// The owner who starts fresh gets a new empty database bound as the owner with its own
    /// first person; the database they had is set aside untouched.
    #[tokio::test]
    async fn the_owner_who_starts_fresh_gets_a_new_database_and_the_previous_one_is_set_aside() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let pg = postgrest_with(&[owner_row("tenant_acme", "Acme")], BOUND_AS_OWNER).await;
        let (svc, _dir, pg) = svc_for_worker_with(&worker, "", pg).await;
        let old_ns = registry_ns(&svc, &svc.default_db_id).await;
        write_local_note(&old_ns, "the old database").await;
        let before = snapshot(&old_ns).await;
        let old_person = super::super::bind::local_person(&old_ns)
            .await
            .unwrap()
            .unwrap()
            .id;

        browser_sign_in_unanswered(&svc, &worker, "tenant_acme")
            .await
            .unwrap();
        answer_parked(&svc, BindChoice::StartFresh).await.unwrap();

        assert_eq!(database_count(&svc).await, 2);
        assert_set_aside(&svc, &svc.default_db_id, &before, "after starting fresh").await;
        let new_db = database_of(&svc, "tenant_acme").await.unwrap();
        let new_ns = registry_ns(&svc, &new_db).await;
        let new_person = super::super::bind::local_person(&new_ns)
            .await
            .unwrap()
            .unwrap()
            .id;
        let call = pg.rpc_calls("bind_identity").remove(0).json();
        assert_eq!(call["p_person"], new_person, "the new database's person");
        assert_ne!(call["p_person"], old_person);
        assert!(
            !svc.first_sync.is_pending().await,
            "nothing local to confirm"
        );
        // An owner who starts with a new empty database has nothing filled on their behalf.
        for node in new_ns
            .query_nodes(nodespace_core::NodeFilter::default())
            .await
            .unwrap()
        {
            assert!(
                authors_of(&new_ns, &node.id, "created_by").await.is_empty(),
                "{} has an author",
                node.id
            );
        }
        svc.deactivate_locked().await;
    }

    /// The owner on another device, or after unbinding, is treated as everyone else: a
    /// new empty database, no choice to bind the one they have.
    #[tokio::test]
    async fn an_owner_who_binds_again_is_treated_as_everyone_else() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let pg = postgrest_with(
            &[bound_row("tenant_acme", "Acme", "person-owner")],
            BOUND_AS_OWNER,
        )
        .await;
        let (svc, _dir, pg) = svc_for_worker_with(&worker, "", pg).await;
        let old_ns = registry_ns(&svc, &svc.default_db_id).await;
        write_local_note(&old_ns, "second device notes").await;
        let before = snapshot(&old_ns).await;

        browser_sign_in_unanswered(&svc, &worker, "tenant_acme")
            .await
            .unwrap();
        let prompt = svc.status_tx.borrow().bind_choice.clone().expect("prompt");
        assert!(
            !prompt.owner_first_bind,
            "no choice to bind the old database"
        );
        assert!(answer_parked(&svc, BindChoice::UseCurrent).await.is_err());
        // The refused answer consumed the parked sign-in; sign in again and take the new database.
        browser_sign_in_unanswered(&svc, &worker, "tenant_acme")
            .await
            .unwrap();
        answer_parked(&svc, BindChoice::StartFresh).await.unwrap();

        assert_eq!(database_count(&svc).await, 2);
        assert_set_aside(
            &svc,
            &svc.default_db_id,
            &before,
            "after the owner's rebind",
        )
        .await;
        let call = pg.rpc_calls("bind_identity").remove(0).json();
        assert_eq!(call["p_person"], "person-owner");
        assert!(call.get("p_person_fields").is_none(), "{call}");
        svc.deactivate_locked().await;
    }

    /// A tenant binds to at most one local database per machine: a sign-in for a
    /// workspace that already has a database goes to that database, from any database
    /// the sign-in started on, and creates nothing.
    #[tokio::test]
    async fn signing_in_to_a_workspace_that_has_a_database_goes_to_it_and_creates_none() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, _pg) = svc_for_worker(&worker, "").await;
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        legacy_sign_in(&svc, &worker, "tenant_beta").await.unwrap();
        let beta_db = database_of(&svc, "tenant_beta").await.unwrap();
        assert_eq!(database_count(&svc).await, 2);

        // Back to the first workspace, from the second one's database.
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        assert_eq!(database_count(&svc).await, 2, "nothing was created");
        // The boot database's bind record lives in the service's own shared sync state.
        assert!(svc.sync_state.lock().await.bound_person_id().is_some());
        assert_eq!(
            active_database(&svc).await.as_deref(),
            Some(svc.default_db_id.as_str())
        );
        assert_eq!(
            database_of(&svc, "tenant_beta").await,
            Some(beta_db.clone())
        );
        let beta_ns = registry_ns(&svc, &beta_db).await;
        assert_eq!(
            crate::sync_settings::get_auth_status(&beta_ns)
                .await
                .unwrap(),
            crate::sync_settings::AUTH_LOCAL
        );

        // An unbound database that is active does not block it either: the workspace's
        // own database is used and the unbound one is left alone.
        let unbound = svc
            .manager
            .create("Scratch".into(), Some(_dir.path().join("scratch.db")))
            .await
            .unwrap();
        svc.activate(unbound.id.to_string()).await.unwrap();
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        assert_eq!(database_count(&svc).await, 3);
        assert_eq!(
            active_database(&svc).await.as_deref(),
            Some(svc.default_db_id.as_str())
        );
        let scratch_ns = registry_ns(&svc, &unbound.id.to_string()).await;
        assert!(crate::sync_settings::get_bound_tenant(&scratch_ns)
            .await
            .unwrap()
            .is_none());
        svc.deactivate_locked().await;
    }

    /// A second workspace whose bind fails leaves nothing behind: the new database,
    /// its files and its sync state are gone, and the first workspace keeps running.
    #[tokio::test]
    async fn a_failed_bind_for_a_second_workspace_removes_the_new_database_and_leaves_the_first_alone(
    ) {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, dir, pg) = svc_for_worker(&worker, "").await;
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        let before = svc.token_store.current().await.unwrap().access_token;
        // Files the discard must never touch: the first workspace's sync state under its
        // production name, and another database's.
        let first_state = crate::cloud_sync::sync_state_path(
            &svc.handles().state_root,
            &svc.config.user_id,
            &svc.default_db_id,
        );
        let other_state = crate::cloud_sync::sync_state_path(
            &svc.handles().state_root,
            &svc.config.user_id,
            "01OTHERDATABASE0000000000A",
        );
        std::fs::write(&first_state, b"{}").unwrap();
        std::fs::write(&other_state, b"{}").unwrap();
        let person_before = svc
            .sync_state
            .lock()
            .await
            .bound_person_id()
            .map(String::from);
        assert!(person_before.is_some());
        pg.rpc("bind_identity", "200 OK", r#"{"outcome":"refused"}"#);

        let err = legacy_sign_in(&svc, &worker, "tenant_beta")
            .await
            .expect_err("the second bind is refused");
        assert!(err.to_string().contains("cannot join"), "{err}");

        assert_eq!(database_count(&svc).await, 1, "the new database is gone");
        let leftovers: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().to_string())
            .filter(|n| n.starts_with("tenant_beta") || n.contains("tenant_beta"))
            .collect();
        assert!(leftovers.is_empty(), "files left behind: {leftovers:?}");
        let state_files: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().to_string())
            .filter(|n| {
                n.starts_with("sync-state-")
                    && !n.contains(&svc.default_db_id)
                    && !n.contains("01OTHERDATABASE")
            })
            .collect();
        assert!(
            state_files.is_empty(),
            "sync state left behind: {state_files:?}"
        );
        // The first workspace is exactly as it was.
        assert!(
            first_state.exists() && other_state.exists(),
            "another database's sync state was removed"
        );
        assert_eq!(
            svc.sync_state
                .lock()
                .await
                .bound_person_id()
                .map(String::from),
            person_before,
            "the first workspace's bind record changed"
        );
        assert_eq!(
            active_database(&svc).await.as_deref(),
            Some(svc.default_db_id.as_str())
        );
        let default_ns = registry_ns(&svc, &svc.default_db_id).await;
        assert_eq!(
            crate::sync_settings::get_bound_tenant(&default_ns)
                .await
                .unwrap()
                .unwrap()
                .0,
            "tenant_acme"
        );
        assert_eq!(
            crate::sync_settings::get_auth_status(&default_ns)
                .await
                .unwrap(),
            crate::sync_settings::AUTH_CONNECTED
        );
        assert_eq!(
            svc.token_store.current().await.unwrap().access_token,
            before
        );
        assert!(crate::auth::session::load(
            &*svc.secrets.store_for("tenant_beta"),
            &svc.config.user_id
        )
        .is_none());
        // The failure is shown on the still-signed-in first session.
        let shown = svc.status_rx.borrow().clone();
        assert_eq!(shown.state, PbState::Error as i32);
        assert!(!shown.user_email.is_empty(), "{shown:?}");
        assert_eq!(
            shown.reason,
            PbReason::BindRefused as i32,
            "the typed reason is set on this path too: {shown:?}"
        );
        svc.deactivate_locked().await;
    }

    /// A bind that gets no answer from the cloud must not unbind the database that already
    /// carries the workspace, or the next sign-in would create a duplicate database for it.
    /// A refusal the cloud does answer still unbinds.
    #[tokio::test]
    async fn a_bind_with_no_answer_keeps_the_existing_database_bound_and_a_refusal_unbinds_it() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, pg) = svc_for_worker(&worker, "").await;
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        legacy_sign_in(&svc, &worker, "tenant_beta").await.unwrap();
        let beta_db = database_of(&svc, "tenant_beta").await.unwrap();
        assert_eq!(database_count(&svc).await, 2);

        // Back to acme's database, then a transient failure while returning to beta.
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        let beta_ns = registry_ns(&svc, &beta_db).await;
        // What the database carried before the failed attempt: a landing collection and
        // the person's consent to sync.
        crate::sync_settings::set_bound_tenant(&beta_ns, "tenant_beta", "c-landing")
            .await
            .unwrap();
        crate::sync_settings::set_sync_enabled(&beta_ns, true)
            .await
            .unwrap();
        pg.rpc("bind_identity", "503 Service Unavailable", "{}");
        legacy_sign_in(&svc, &worker, "tenant_beta")
            .await
            .expect_err("the bind got no answer");
        assert_eq!(database_count(&svc).await, 2);
        assert_eq!(
            database_of(&svc, "tenant_beta").await,
            Some(beta_db.clone())
        );
        assert_eq!(
            crate::sync_settings::get_bound_tenant(&beta_ns)
                .await
                .unwrap(),
            Some(("tenant_beta".to_string(), "c-landing".to_string())),
            "the binding is exactly as it was"
        );
        assert!(crate::sync_settings::get_sync_enabled(&beta_ns)
            .await
            .unwrap());

        // The next sign-in goes to that database, not to a new one.
        pg.rpc("bind_identity", "200 OK", BOUND_AS_MEMBER);
        legacy_sign_in(&svc, &worker, "tenant_beta").await.unwrap();
        assert_eq!(database_count(&svc).await, 2, "no duplicate was created");
        assert_eq!(
            database_of(&svc, "tenant_beta").await,
            Some(beta_db.clone())
        );

        // A refusal the cloud does answer means the person cannot belong: unbound.
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        pg.rpc("bind_identity", "200 OK", r#"{"outcome":"refused"}"#);
        legacy_sign_in(&svc, &worker, "tenant_beta")
            .await
            .expect_err("refused");
        assert!(database_of(&svc, "tenant_beta").await.is_none());
        svc.deactivate_locked().await;
    }

    /// Cancelling a sign-in for a second workspace ends the browser step and touches
    /// nothing: no database is created, the first workspace keeps its session and status.
    #[tokio::test]
    async fn cancel_sign_in_cancels_a_second_workspace_sign_in_and_leaves_the_first_alone() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, _pg) = svc_for_worker(&worker, "").await;
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        let before = svc.status_tx.borrow().clone();
        let token = svc.token_store.current().await.unwrap().access_token;
        let databases = database_count(&svc).await;

        let port = start_waiting_signin(&svc, "second").await;
        assert!(port_open(port).await);
        assert!(
            cancel(&svc).await,
            "the second-workspace attempt was in progress"
        );

        assert!(port_closes(port).await, "no listener is left behind");
        assert_eq!(
            database_count(&svc).await,
            databases,
            "no database was created"
        );
        assert_eq!(
            *svc.status_tx.borrow(),
            before,
            "the first workspace's status is back"
        );
        assert_eq!(svc.token_store.current().await.unwrap().access_token, token);
        assert_eq!(
            active_database(&svc).await.as_deref(),
            Some(svc.default_db_id.as_str())
        );
        svc.deactivate_locked().await;
    }

    /// The owner of a second workspace binds as the seeded person of the new database,
    /// with that person's fields, exactly like a first bind.
    #[tokio::test]
    async fn the_owner_of_a_second_workspace_binds_as_the_new_databases_own_person() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let pg = postgrest_with(
            &[
                entry_row("tenant_acme", "Acme", "person-acme"),
                owner_row("tenant_beta", "Beta"),
            ],
            BOUND_AS_MEMBER,
        )
        .await;
        let (svc, _dir, pg) = svc_for_worker_with(&worker, "", pg).await;
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        pg.rpc(
            "bind_identity",
            "200 OK",
            r#"{"outcome":"bound","status":"active","role":"owner"}"#,
        );

        legacy_sign_in(&svc, &worker, "tenant_beta").await.unwrap();

        let beta_db = database_of(&svc, "tenant_beta")
            .await
            .expect("beta database");
        let beta_ns = registry_ns(&svc, &beta_db).await;
        let seed = super::super::bind::local_person(&beta_ns)
            .await
            .unwrap()
            .expect("a new database is seeded with a person")
            .id;
        let calls = pg.rpc_calls("bind_identity");
        assert_eq!(calls.len(), 2);
        let body = calls[1].json();
        assert_eq!(body["p_person"], seed);
        assert!(body["p_person_fields"].is_object(), "{body}");
        assert_eq!(calls[1].header("content-profile"), Some("tenant_beta"));
        svc.deactivate_locked().await;
    }

    /// The discovery rows say which local database carries each workspace and which of
    /// them is active, so the account card can switch.
    #[tokio::test]
    async fn list_workspaces_names_the_local_database_of_each_workspace_and_the_active_one() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, _pg) = svc_for_worker(&worker, "").await;
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        legacy_sign_in(&svc, &worker, "tenant_beta").await.unwrap();
        let beta_db = database_of(&svc, "tenant_beta").await.unwrap();

        let rows =
            CloudSyncServiceGrpc::list_workspaces(&svc, Request::new(ListWorkspacesRequest {}))
                .await
                .unwrap()
                .into_inner()
                .workspaces;
        let seen: Vec<(String, String, bool)> = rows
            .into_iter()
            .map(|w| (w.tenant_schema, w.database_id, w.active))
            .collect();
        assert!(
            seen.contains(&("tenant_acme".into(), svc.default_db_id.clone(), false)),
            "{seen:?}"
        );
        assert!(
            seen.contains(&("tenant_beta".into(), beta_db, true)),
            "{seen:?}"
        );
        assert!(
            seen.contains(&("tenant_demo".into(), String::new(), false)),
            "{seen:?}"
        );
        svc.deactivate_locked().await;
    }

    /// Switching is the daemon's database switch: the other workspace's database becomes
    /// the active one and the outgoing session ends.
    #[tokio::test]
    async fn switching_between_the_two_workspaces_activates_the_other_database() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, _pg) = svc_for_worker(&worker, "").await;
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        legacy_sign_in(&svc, &worker, "tenant_beta").await.unwrap();
        let beta_db = database_of(&svc, "tenant_beta").await.unwrap();

        let (synced, schema) = svc.activate(svc.default_db_id.clone()).await.unwrap();
        assert!(synced);
        assert_eq!(schema, "tenant_acme");
        assert_eq!(
            active_database(&svc).await.as_deref(),
            Some(svc.default_db_id.as_str())
        );
        let (synced, schema) = svc.activate(beta_db.clone()).await.unwrap();
        assert!(synced);
        assert_eq!(schema, "tenant_beta");
        assert_eq!(active_database(&svc).await, Some(beta_db));
        svc.deactivate_locked().await;
    }

    /// Switching away from the boot database and back runs its session on the one live
    /// state the sign-in, bind and sign-out paths also use, so the stamp the session
    /// renews in the database is the stamp that state records.
    #[tokio::test]
    async fn switching_back_to_the_boot_database_keeps_its_one_sync_state() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, _pg) = svc_for_worker(&worker, "").await;
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        legacy_sign_in(&svc, &worker, "tenant_beta").await.unwrap();
        let beta_db = database_of(&svc, "tenant_beta").await.unwrap();
        let boot = svc.default_db_id.clone();
        let ns = registry_ns(&svc, &boot).await;
        // A confirmed first sync, so the switch back starts the session at once.
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();

        svc.activate(beta_db).await.unwrap();
        let before = crate::sync_settings::get_db_stamp(&ns).await.unwrap();
        svc.activate(boot).await.unwrap();

        let mut agreed = false;
        for _ in 0..200 {
            let in_db = crate::sync_settings::get_db_stamp(&ns).await.unwrap();
            let recorded = svc.sync_state.lock().await.data().db_stamp.clone();
            if in_db.is_some() && in_db != before && in_db == recorded {
                agreed = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        svc.deactivate_locked().await;
        assert!(
            agreed,
            "the boot database's session must renew the stamp on the shared state"
        );
    }

    /// Sign-out ends THIS device's session at Supabase (scope `local`, the person's other
    /// devices stay signed in), with the daemon's own access token and the anon key, then
    /// clears every workspace's keychain item. The Worker is not called at all.
    #[tokio::test]
    async fn sign_out_revokes_this_device_only_and_clears_every_workspace_item() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, pg) = svc_for_worker(&worker, "").await;
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        legacy_sign_in(&svc, &worker, "tenant_beta").await.unwrap();
        let worker_calls = worker.token_requests().len();

        svc.do_sign_out().await;

        let logouts: Vec<_> = pg
            .requests()
            .into_iter()
            .filter(|r| r.path.starts_with("/auth/v1/logout"))
            .collect();
        assert_eq!(logouts.len(), 1, "one revoke: {logouts:?}");
        assert_eq!(logouts[0].method, "POST");
        assert_eq!(logouts[0].path, "/auth/v1/logout?scope=local");
        assert_eq!(
            logouts[0].header("authorization"),
            Some(format!("Bearer {}", crate::auth::fake_worker::access_token()).as_str())
        );
        assert_eq!(logouts[0].header("apikey"), Some("anon"));
        for schema in ["tenant_acme", "tenant_beta"] {
            assert!(
                crate::auth::session::load(&*svc.secrets.store_for(schema), &svc.config.user_id)
                    .is_none(),
                "item for {schema} cleared"
            );
        }
        assert!(svc.token_store.current().await.is_none());
        // Nothing went to the Worker, and both databases stay bound.
        assert_eq!(worker.token_requests().len(), worker_calls);
        assert!(database_of(&svc, "tenant_acme").await.is_some());
        assert!(database_of(&svc, "tenant_beta").await.is_some());
        assert_eq!(svc.status_rx.borrow().state, PbState::AuthRequired as i32);
    }

    /// An earlier workspace's sign-in is its own IdP session. Sign-out ends it too,
    /// not only the session the daemon holds in memory: its refresh token is redeemed
    /// once for an access token that then logs that session out.
    #[tokio::test]
    async fn sign_out_also_revokes_the_session_an_earlier_workspace_persisted() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, pg) = svc_for_worker(&worker, "").await;
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        legacy_sign_in(&svc, &worker, "tenant_beta").await.unwrap();
        // The first workspace's item holds its own session, distinct from the live one.
        crate::auth::session::save(
            &*svc.secrets.store_for("tenant_acme"),
            &svc.config.user_id,
            "acme-session-refresh",
        )
        .unwrap();
        pg.route(
            "/auth/v1/token?grant_type=refresh_token",
            "200 OK",
            r#"{"access_token":"acme-session-access","refresh_token":"rotated","expires_in":3600}"#,
        );

        svc.do_sign_out().await;

        let grants: Vec<_> = pg
            .requests()
            .into_iter()
            .filter(|r| r.path.starts_with("/auth/v1/token"))
            .collect();
        assert_eq!(grants.len(), 1, "{grants:?}");
        assert_eq!(
            grants[0].json(),
            serde_json::json!({"refresh_token": "acme-session-refresh"})
        );
        let mut bearers: Vec<String> = pg
            .requests()
            .into_iter()
            .filter(|r| r.path.starts_with("/auth/v1/logout"))
            .filter_map(|r| r.header("authorization").map(String::from))
            .collect();
        // The live session and the earlier one are revoked concurrently: order is free.
        bearers.sort();
        let mut expected = vec![
            format!("Bearer {}", crate::auth::fake_worker::access_token()),
            "Bearer acme-session-access".to_string(),
        ];
        expected.sort();
        assert_eq!(bearers, expected);
        for schema in ["tenant_acme", "tenant_beta"] {
            assert!(
                crate::auth::session::load(&*svc.secrets.store_for(schema), &svc.config.user_id)
                    .is_none(),
                "item for {schema} cleared"
            );
        }
    }

    /// Persist `token` as `schema`'s session, as an earlier sign-in to that workspace did.
    fn persist_other_session(svc: &CloudSyncSvc, schema: &str, token: &str) {
        crate::auth::session::save(&*svc.secrets.store_for(schema), &svc.config.user_id, token)
            .unwrap();
    }

    /// A refresh grant the IdP refuses (the session is already gone) costs nothing: no
    /// logout for it, the sign-out completes and every item is cleared.
    #[tokio::test]
    async fn sign_out_survives_another_session_the_idp_will_not_redeem() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, pg) = svc_for_worker(&worker, "").await;
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        legacy_sign_in(&svc, &worker, "tenant_beta").await.unwrap();
        persist_other_session(&svc, "tenant_acme", "gone-refresh");
        pg.route(
            "/auth/v1/token?grant_type=refresh_token",
            "400 Bad Request",
            r#"{"error":"invalid_grant"}"#,
        );

        svc.do_sign_out().await;

        let logouts = pg
            .requests()
            .into_iter()
            .filter(|r| r.path.starts_with("/auth/v1/logout"))
            .count();
        assert_eq!(logouts, 1, "only the live session had anything to log out");
        for schema in ["tenant_acme", "tenant_beta"] {
            assert!(
                crate::auth::session::load(&*svc.secrets.store_for(schema), &svc.config.user_id)
                    .is_none(),
                "item for {schema} cleared"
            );
        }
        assert_eq!(svc.status_rx.borrow().state, PbState::AuthRequired as i32);
    }

    /// The same refresh token persisted under several workspaces, or equal to the live
    /// session's, is redeemed once or not at all.
    #[tokio::test]
    async fn sign_out_redeems_a_shared_refresh_token_once() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, pg) = svc_for_worker(&worker, "").await;
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        legacy_sign_in(&svc, &worker, "tenant_beta").await.unwrap();
        legacy_sign_in(&svc, &worker, "tenant_demo").await.unwrap();
        persist_other_session(&svc, "tenant_acme", "dup-refresh");
        persist_other_session(&svc, "tenant_beta", "dup-refresh");
        pg.route(
            "/auth/v1/token?grant_type=refresh_token",
            "200 OK",
            r#"{"access_token":"dup-access","refresh_token":"rotated","expires_in":3600}"#,
        );

        svc.do_sign_out().await;

        let grants = pg
            .requests()
            .into_iter()
            .filter(|r| r.path.starts_with("/auth/v1/token"))
            .count();
        assert_eq!(grants, 1, "one redeem for the shared token");
        let logouts = pg
            .requests()
            .into_iter()
            .filter(|r| r.path.starts_with("/auth/v1/logout"))
            .count();
        assert_eq!(logouts, 2, "the live session and the shared one");
    }

    /// A hung IdP keeps the SignOut call open for the revoke bound only, however many
    /// workspaces persisted a session, and the local wipe is already done by then: the
    /// app's own deadline is 5 s.
    #[tokio::test]
    async fn sign_out_returns_within_the_revoke_bound_when_the_idp_hangs() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, _pg) = svc_for_worker(&worker, "").await;
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        legacy_sign_in(&svc, &worker, "tenant_beta").await.unwrap();
        legacy_sign_in(&svc, &worker, "tenant_demo").await.unwrap();
        persist_other_session(&svc, "tenant_acme", "acme-refresh");
        persist_other_session(&svc, "tenant_beta", "beta-refresh");
        let hang = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = hang.local_addr().unwrap();
        let _hold = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((sock, _)) = hang.accept().await {
                held.push(sock);
            }
        });
        let mut svc = svc;
        svc.config.base_url = format!("http://{addr}");

        let started = std::time::Instant::now();
        svc.do_sign_out().await;
        let took = started.elapsed();

        assert!(
            took < Duration::from_millis(4500),
            "sign-out stayed open {took:?} against a hung IdP"
        );
        assert!(svc.token_store.current().await.is_none());
        assert_eq!(svc.status_rx.borrow().state, PbState::AuthRequired as i32);
    }

    /// A revoke that fails (the endpoint refuses, or the network is down) never keeps a
    /// credential on the device.
    #[tokio::test]
    async fn sign_out_clears_the_credentials_when_the_revoke_fails() {
        for reachable in [true, false] {
            let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
            let (svc, _dir, pg) = svc_for_worker(&worker, "").await;
            legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
            // The fake answers every unknown path 404; an unreachable host refuses the
            // connection.
            let mut svc = svc;
            if !reachable {
                svc.config.base_url = "http://127.0.0.1:1".into();
            }

            svc.do_sign_out().await;

            assert!(
                crate::auth::session::load(
                    &*svc.secrets.store_for("tenant_acme"),
                    &svc.config.user_id
                )
                .is_none(),
                "reachable={reachable}"
            );
            assert!(svc.token_store.current().await.is_none());
            let _ = &pg;
        }
    }

    /// A logout endpoint that accepts the connection and never answers must not keep the
    /// credentials on the device: the app drops the SignOut call at its deadline, so the
    /// local wipe has to be complete before the revoke is attempted.
    #[tokio::test]
    async fn sign_out_wipes_locally_even_when_the_call_is_cancelled_during_a_hung_revoke() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, _pg) = svc_for_worker(&worker, "").await;
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        let hang = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = hang.local_addr().unwrap();
        let _hold = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((sock, _)) = hang.accept().await {
                held.push(sock);
            }
        });
        let mut svc = svc;
        svc.config.base_url = format!("http://{addr}");

        let cancelled = tokio::time::timeout(Duration::from_millis(700), svc.do_sign_out()).await;
        assert!(cancelled.is_err(), "the hung revoke outlives the deadline");

        assert!(svc.token_store.current().await.is_none());
        assert!(
            crate::auth::session::load(&*svc.secrets.store_for("tenant_acme"), &svc.config.user_id)
                .is_none(),
            "the persisted session is gone"
        );
        assert_eq!(svc.status_rx.borrow().state, PbState::AuthRequired as i32);
    }

    /// The unbind and the sign-out cancel the session BEFORE they write `local`: with another
    /// writer holding the `auth_status` lock, the call is stuck at that write and the session
    /// is already cancelled, so a session still starting can never write `connected` behind it.
    #[tokio::test]
    async fn unbind_and_sign_out_cancel_the_session_before_they_write_local() {
        for sign_out in [false, true] {
            let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
            let (svc, _dir, _pg) = svc_for_worker(&worker, "").await;
            legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
            let token = svc
                .active
                .lock()
                .await
                .as_ref()
                .and_then(|s| s.cancel.clone())
                .expect("a live session");
            assert!(!token.is_cancelled());
            let held = crate::sync_settings::AUTH_STATUS_LOCK.lock().await;
            {
                let call: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + '_>> =
                    if sign_out {
                        Box::pin(svc.do_sign_out())
                    } else {
                        Box::pin(async {
                            bind_rpc(&svc, bind_request("", "")).await.unwrap();
                        })
                    };
                let mut call = call;
                tokio::select! {
                    _ = &mut call => panic!("the call passed the auth_status write while it was held"),
                    _ = tokio::time::sleep(Duration::from_millis(300)) => {}
                }
                assert!(
                    token.is_cancelled(),
                    "sign_out {sign_out}: the session is cancelled before `local` is written"
                );
                drop(held);
                call.await;
            }
        }
    }

    /// "Sign out and unbind": the database keeps everything it holds, including a
    /// local-only AI chat, goes back to local, and its keychain item is gone; the other
    /// workspace's database is untouched.
    #[tokio::test]
    async fn sign_out_and_unbind_keeps_the_database_and_its_chats_and_leaves_the_other_workspace_alone(
    ) {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, _pg) = svc_for_worker(&worker, "").await;
        let acme_ns = registry_ns(&svc, &svc.default_db_id).await;
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        write_local_note(&acme_ns, "acme note").await;
        legacy_sign_in(&svc, &worker, "tenant_beta").await.unwrap();
        let beta_db = database_of(&svc, "tenant_beta").await.unwrap();
        let beta_ns = registry_ns(&svc, &beta_db).await;
        write_local_note(&beta_ns, "beta note").await;
        let chat = beta_ns
            .create_node_with_parent(nodespace_core::services::CreateNodeParams {
                id: None,
                node_type: "ai-chat-native".into(),
                content: "a local chat".into(),
                parent_id: None,
                position: nodespace_core::services::InsertPositionOwned::End,
                properties: serde_json::json!({ "agent": "nodespace" }),
                lifecycle_status: None,
            })
            .await
            .expect("a chat can be created");

        // The app's "Sign out and unbind": unbind the active database, then sign out.
        bind_rpc(&svc, bind_request("", "")).await.unwrap();
        // The unbind alone already returns the database to local.
        assert_eq!(
            crate::sync_settings::get_auth_status(&beta_ns)
                .await
                .unwrap(),
            crate::sync_settings::AUTH_LOCAL
        );
        svc.do_sign_out().await;

        assert!(crate::sync_settings::get_bound_tenant(&beta_ns)
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            crate::sync_settings::get_auth_status(&beta_ns)
                .await
                .unwrap(),
            crate::sync_settings::AUTH_LOCAL
        );
        assert!(database_of(&svc, "tenant_beta").await.is_none());
        assert!(
            beta_ns.get_node(&chat).await.unwrap().is_some(),
            "the chat stays"
        );
        assert!(beta_ns
            .query_nodes_by_type("text", false)
            .await
            .unwrap()
            .iter()
            .any(|n| n.content == "beta note"));
        // The other workspace's database keeps its binding and its note.
        assert_eq!(
            database_of(&svc, "tenant_acme").await,
            Some(svc.default_db_id.clone())
        );
        assert!(acme_ns
            .query_nodes_by_type("text", false)
            .await
            .unwrap()
            .iter()
            .any(|n| n.content == "acme note"));
        assert!(!svc.first_sync.is_pending().await);
        for schema in ["tenant_acme", "tenant_beta"] {
            assert!(
                crate::auth::session::load(&*svc.secrets.store_for(schema), &svc.config.user_id)
                    .is_none(),
                "item for {schema}"
            );
        }
    }

    /// If the active database changes while the browser is open, completing the
    /// sign-in refuses instead of binding the database it started on.
    #[tokio::test]
    async fn a_sign_in_is_refused_when_the_active_database_changed_meanwhile() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, dir, _pg) = svc_for_worker(&worker, "").await;
        let task = svc.begin_signin().await.unwrap();
        let other = svc
            .manager
            .create("B".into(), Some(dir.path().join("b.db")))
            .await
            .unwrap();
        svc.activate(other.id.to_string()).await.unwrap();
        let outcome = crate::auth::pkce::PkceOutcome {
            jwt: "j".into(),
            refresh_token: Some("r".into()),
            expires_in: Some(3600),
            workspace: "tenant_acme".into(),
        };
        let err = task.complete(outcome).await.expect_err("target changed");
        assert!(err.to_string().contains("changed"), "{err}");
        assert!(svc.token_store.current().await.is_none());
        let default_ns = registry_ns(&svc, &svc.default_db_id).await;
        assert!(crate::sync_settings::get_bound_tenant(&default_ns)
            .await
            .unwrap()
            .is_none());
    }

    // ── the bind step and the first-sync confirmation ──────────────────

    const MEMBER_BOUND: &str =
        r#"{"outcome":"bound","person_node_id":"person-ws-1","status":"active","role":"member"}"#;

    /// Everything a bind leaves behind that a failed or refused one must not.
    async fn assert_nothing_bound(
        svc: &CloudSyncSvc,
        pg: &crate::cloud_sync::fake_postgrest::FakePostgrest,
        schema: &str,
    ) {
        let ns = registry_ns(svc, &svc.default_db_id).await;
        assert!(
            crate::sync_settings::get_bound_tenant(&ns)
                .await
                .unwrap()
                .is_none(),
            "the database is unbound again"
        );
        let snap = svc.manager.list().await;
        assert!(
            snap.databases.iter().all(|l| {
                crate::sync_settings::registry_bound_schema(&l.entry.extensions).is_none()
            }),
            "no registry mirror"
        );
        assert_eq!(
            crate::sync_settings::get_auth_status(&ns).await.unwrap(),
            crate::sync_settings::AUTH_LOCAL
        );
        assert!(!crate::sync_settings::get_sync_enabled(&ns).await.unwrap());
        {
            let st = svc.sync_state.lock().await;
            assert!(st.bound_person_id().is_none(), "no bound person recorded");
            assert!(st.workspace_name().is_none());
            assert!(st.local_seed_person_id().is_none());
        }
        assert!(svc.token_store.current().await.is_none(), "no token kept");
        assert!(
            crate::auth::session::load(&*svc.secrets.store_for(schema), &svc.config.user_id)
                .is_none(),
            "no keychain item"
        );
        assert!(!svc.first_sync.is_pending().await);
        assert!(
            pg.writes_other_than_bind().is_empty(),
            "nothing was pushed: {:?}",
            pg.writes_other_than_bind()
        );
    }

    #[tokio::test]
    async fn a_members_bind_passes_discoverys_person_without_fields_and_asks_for_confirmation() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let pg = postgrest_with(
            &[entry_row("tenant_acme", "Acme Inc", "person-ws-1")],
            MEMBER_BOUND,
        )
        .await;
        let (svc, _dir, pg) = svc_for_worker_with(&worker, "", pg).await;
        let default_ns = registry_ns(&svc, &svc.default_db_id).await;
        let seed = super::super::bind::local_person(&default_ns)
            .await
            .unwrap()
            .expect("core seeds a person")
            .id;

        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();

        // Discovery ran with the person's own session.
        let discovery = pg.rpc_calls("my_tenant_memberships");
        assert_eq!(discovery.len(), 1);
        assert_eq!(
            discovery[0].header("authorization"),
            Some(format!("Bearer {}", crate::auth::fake_worker::access_token()).as_str())
        );
        // bind_identity got discovery's person and NO fields, in the named workspace.
        let calls = pg.rpc_calls("bind_identity");
        assert_eq!(calls.len(), 1);
        assert_eq!(
            calls[0].json(),
            serde_json::json!({"p_person": "person-ws-1"})
        );
        assert_eq!(calls[0].header("content-profile"), Some("tenant_acme"));
        // The bound person is recorded; the member's own seeded person is NOT the
        // one bound and is remembered as never to be pushed.
        {
            let st = svc.sync_state.lock().await;
            assert_eq!(st.bound_person_id(), Some("person-ws-1"));
            assert_ne!(st.bound_person_id(), Some(seed.as_str()));
            assert_eq!(st.local_seed_person_id(), Some(seed.as_str()));
            assert_eq!(st.workspace_name(), Some("Acme Inc"));
        }
        assert_eq!(
            crate::sync_settings::get_auth_status(&default_ns)
                .await
                .unwrap(),
            crate::sync_settings::AUTH_CONNECTED
        );
        // Bound, but not opted in to pushing, and the person is asked.
        assert!(!crate::sync_settings::get_sync_enabled(&default_ns)
            .await
            .unwrap());
        let ev = svc.status_rx.borrow().clone();
        assert_eq!(ev.state, PbState::AwaitingFirstSyncConfirmation as i32);
        assert_eq!(ev.first_sync.unwrap().workspace_name, "Acme Inc");
        assert!(svc.first_sync.is_pending().await);
        // Nothing but discovery and the bind went over the wire.
        assert!(pg.writes_other_than_bind().is_empty());
        svc.deactivate_locked().await;
    }

    /// A sign-in response reporting an absurd `expires_in` must not panic the daemon:
    /// the recorded expiry is clamped to the longest lifetime a token can be given.
    #[tokio::test]
    async fn a_sign_in_with_a_huge_expires_in_is_clamped_not_a_panic() {
        use crate::auth::fake_worker::{browser_redirect, parse_authorize};
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let pg = postgrest_with(
            &[entry_row("tenant_acme", "Acme Inc", "person-ws-1")],
            MEMBER_BOUND,
        )
        .await;
        let (svc, _dir, _pg) = svc_for_worker_with(&worker, "", pg).await;
        let task = svc.begin_signin().await.unwrap();
        let w = worker.clone();
        let mut outcome = Pkce {
            worker_url: task.worker_url.clone(),
            user_hint: String::new(),
            timeout: Duration::from_secs(10),
        }
        .run_with(move |url| {
            let a = parse_authorize(url);
            let code = w.issue_code(&a.challenge, "tenant_acme");
            tokio::spawn(async move {
                browser_redirect(&a.redirect_uri, &format!("code={code}&state={}", a.state)).await;
            });
            Ok(())
        })
        .await
        .unwrap();
        outcome.expires_in = Some(i64::MAX);
        let before = Utc::now();
        task.complete(outcome).await.unwrap();
        answer_parked(&svc, BindChoice::StartFresh).await.unwrap();
        let expires_at = svc.token_store.current().await.unwrap().expires_at;
        let ceiling = before
            + ChronoDuration::seconds(crate::auth::refresh::MAX_EXPIRES_IN_SECS)
            + ChronoDuration::seconds(60);
        assert!(
            expires_at <= ceiling,
            "expiry {expires_at} is past the clamp"
        );
        assert!(expires_at > before + ChronoDuration::days(300));
        svc.deactivate_locked().await;
    }

    /// The recorded seed is a fact about the database: after the seed was archived
    /// (adopted) and the member unbinds and signs in again, the seed stays the one
    /// withheld, and an active person that is not the seed is not recorded in its place.
    #[tokio::test]
    async fn a_rebind_after_an_unbind_keeps_the_archived_seed_withheld() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let pg = postgrest_with(
            &[entry_row("tenant_acme", "Acme Inc", "person-ws-1")],
            MEMBER_BOUND,
        )
        .await;
        let (svc, _dir, _pg) = svc_for_worker_with(&worker, "", pg).await;
        let default_ns = registry_ns(&svc, &svc.default_db_id).await;
        let seed = super::super::bind::local_person(&default_ns)
            .await
            .unwrap()
            .unwrap();

        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        assert_eq!(
            svc.sync_state.lock().await.local_seed_person_id(),
            Some(seed.id.as_str())
        );

        // Adoption archived the seed; a person pulled from the workspace is active.
        default_ns
            .update_node(
                &seed.id,
                seed.version,
                nodespace_core::NodeUpdate::new().with_lifecycle_status("archived".to_string()),
            )
            .await
            .unwrap();
        default_ns
            .create_node(nodespace_core::Node::new_with_id(
                "00000000-0000-4000-8000-0000000000b2".into(),
                "person".into(),
                String::new(),
                serde_json::json!({ "person": { "email": "owner@example.test" } }),
            ))
            .await
            .unwrap();

        bind_rpc(&svc, bind_request("", "")).await.unwrap();
        svc.do_sign_out().await;
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();

        assert_eq!(
            svc.sync_state.lock().await.local_seed_person_id(),
            Some(seed.id.as_str()),
            "the archived seed is still the person withheld"
        );
        svc.deactivate_locked().await;
    }

    /// A recorded seed whose row is gone withholds nothing: the next member bind records
    /// the person it plans as the seed in its place, and the adoption flag starts over.
    #[tokio::test]
    async fn a_rebind_replaces_a_recorded_seed_whose_row_is_gone() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let pg = postgrest_with(
            &[entry_row("tenant_acme", "Acme Inc", "person-ws-1")],
            MEMBER_BOUND,
        )
        .await;
        let (svc, _dir, _pg) = svc_for_worker_with(&worker, "", pg).await;
        let default_ns = registry_ns(&svc, &svc.default_db_id).await;
        let seed = super::super::bind::local_person(&default_ns)
            .await
            .unwrap()
            .unwrap();

        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        assert_eq!(
            svc.sync_state.lock().await.local_seed_person_id(),
            Some(seed.id.as_str())
        );
        svc.sync_state.lock().await.set_local_seed_adopted(true);

        default_ns
            .delete_node(&seed.id, seed.version)
            .await
            .unwrap();
        let replacement = "00000000-0000-4000-8000-0000000000b3";
        default_ns
            .create_node(nodespace_core::Node::new_with_id(
                replacement.into(),
                "person".into(),
                String::new(),
                serde_json::json!({ "person": { "email": "local@example.test" } }),
            ))
            .await
            .unwrap();

        bind_rpc(&svc, bind_request("", "")).await.unwrap();
        svc.do_sign_out().await;
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();

        let st = svc.sync_state.lock().await;
        assert_eq!(
            st.local_seed_person_id(),
            Some(replacement),
            "the surviving local person is the one withheld"
        );
        assert!(!st.local_seed_adopted());
        drop(st);
        svc.deactivate_locked().await;
    }

    /// A recorded seed that is only archived (its row still exists) stays recorded across
    /// the next member bind, with its adoption flag: only a row that is gone is replaced.
    #[tokio::test]
    async fn a_rebind_keeps_a_recorded_seed_that_is_only_archived() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let pg = postgrest_with(
            &[entry_row("tenant_acme", "Acme Inc", "person-ws-1")],
            MEMBER_BOUND,
        )
        .await;
        let (svc, _dir, _pg) = svc_for_worker_with(&worker, "", pg).await;
        let default_ns = registry_ns(&svc, &svc.default_db_id).await;
        let seed = super::super::bind::local_person(&default_ns)
            .await
            .unwrap()
            .unwrap();

        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        assert_eq!(
            svc.sync_state.lock().await.local_seed_person_id(),
            Some(seed.id.as_str())
        );
        svc.sync_state.lock().await.set_local_seed_adopted(true);

        default_ns
            .update_node(
                &seed.id,
                seed.version,
                nodespace_core::NodeUpdate::new().with_lifecycle_status("archived".to_string()),
            )
            .await
            .unwrap();

        bind_rpc(&svc, bind_request("", "")).await.unwrap();
        svc.do_sign_out().await;
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();

        let st = svc.sync_state.lock().await;
        assert_eq!(
            st.local_seed_person_id(),
            Some(seed.id.as_str()),
            "an archived seed is still the one withheld"
        );
        assert!(st.local_seed_adopted());
        drop(st);
        svc.deactivate_locked().await;
    }

    #[tokio::test]
    async fn the_owners_first_bind_passes_its_local_person_with_the_fields() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let pg = postgrest_with(
            &[owner_row("tenant_acme", "Acme Inc")],
            r#"{"outcome":"bound","status":"active","role":"owner"}"#,
        )
        .await;
        let (svc, _dir, pg) = svc_for_worker_with(&worker, "", pg).await;
        let default_ns = registry_ns(&svc, &svc.default_db_id).await;
        let local = super::super::bind::local_person(&default_ns)
            .await
            .unwrap()
            .unwrap();

        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();

        let calls = pg.rpc_calls("bind_identity");
        assert_eq!(calls.len(), 1);
        let body = calls[0].json();
        assert_eq!(body["p_person"], local.id.as_str());
        let fields = &body["p_person_fields"];
        assert_eq!(fields["node_type"], "person");
        assert_eq!(fields["content"], local.content.as_str());
        assert_eq!(fields["properties"], local.properties);
        assert_eq!(fields["version"], local.version);
        assert_eq!(fields["lifecycle_status"], local.lifecycle_status.as_str());
        assert!(fields["created_at"].is_string() && fields["modified_at"].is_string());
        // The owner's own person is the bound person; nothing is withheld, and
        // bind_identity already placed that node in the workspace, so the sweep has
        // nothing left to send for it.
        {
            let st = svc.sync_state.lock().await;
            assert_eq!(st.bound_person_id(), Some(local.id.as_str()));
            assert_eq!(st.local_seed_person_id(), None);
            let versions = [(local.id.clone(), local.version.max(0) as u64)]
                .into_iter()
                .collect();
            assert!(st.find_unsynced_nodes(&versions).is_empty());
        }
        assert!(pg.writes_other_than_bind().is_empty());
        svc.deactivate_locked().await;
    }

    /// A seed left over from an earlier member bind of this database is dropped when
    /// the database is later bound as the workspace owner: the owner's own person is
    /// the one bound and must stay pushable.
    #[tokio::test]
    async fn an_owner_bind_drops_a_seed_recorded_by_an_earlier_member_bind() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let pg = postgrest_with(
            &[owner_row("tenant_acme", "Acme Inc")],
            r#"{"outcome":"bound","status":"active","role":"owner"}"#,
        )
        .await;
        let (svc, _dir, _pg) = svc_for_worker_with(&worker, "", pg).await;
        let default_ns = registry_ns(&svc, &svc.default_db_id).await;
        let local = super::super::bind::local_person(&default_ns)
            .await
            .unwrap()
            .unwrap();
        {
            let mut st = svc.sync_state.lock().await;
            st.set_bind_record("Old", Some(&local.id));
            st.set_local_seed_adopted(true);
            st.clear_bind_record();
        }

        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();

        let st = svc.sync_state.lock().await;
        assert_eq!(st.bound_person_id(), Some(local.id.as_str()));
        assert_eq!(st.local_seed_person_id(), None);
        assert!(!st.local_seed_adopted());
        assert!(super::super::bind::is_pushable(
            &local.id,
            st.local_seed_person_id()
        ));
        drop(st);
        svc.deactivate_locked().await;
    }

    #[tokio::test]
    async fn bound_already_bound_and_readmitted_all_proceed_to_the_confirmation() {
        for body in [
            r#"{"outcome":"bound","person_node_id":"person-ws-1","status":"active","role":"member"}"#,
            r#"{"outcome":"already_bound","person_node_id":"person-ws-1","status":"active","role":"member"}"#,
            r#"{"outcome":"readmitted","person_node_id":"person-ws-1","status":"active","role":"member"}"#,
        ] {
            let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
            let pg = postgrest_with(&[entry_row("tenant_acme", "Acme", "person-ws-1")], body).await;
            let (svc, _dir, _pg) = svc_for_worker_with(&worker, "", pg).await;
            legacy_sign_in(&svc, &worker, "tenant_acme")
                .await
                .unwrap_or_else(|e| panic!("{body}: {e}"));
            assert_eq!(
                svc.status_rx.borrow().state,
                PbState::AwaitingFirstSyncConfirmation as i32,
                "{body}"
            );
            assert!(svc.first_sync.is_pending().await, "{body}");
            svc.deactivate_locked().await;
        }
    }

    /// A removed person added again signs in to `readmitted`: discovery offers the
    /// active entry (source=entry, with the same person node) and the bind proceeds
    /// with that person and no fields, ending in the confirmation like a first bind.
    #[tokio::test]
    async fn a_readmitted_person_rebinds_the_same_person_node() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let pg = postgrest_with(
            &[entry_row("tenant_acme", "Acme", "person-ws-1")],
            r#"{"outcome":"readmitted","person_node_id":"person-ws-1","status":"active","role":"member"}"#,
        )
        .await;
        let (svc, _dir, pg) = svc_for_worker_with(&worker, "", pg).await;
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        assert_eq!(
            pg.rpc_calls("bind_identity")[0].json(),
            serde_json::json!({"p_person": "person-ws-1"})
        );
        assert_eq!(
            svc.sync_state.lock().await.bound_person_id(),
            Some("person-ws-1")
        );
        svc.deactivate_locked().await;
    }

    /// How the removed device reaches the next sign-in.
    #[derive(Clone, Copy, Debug)]
    enum AfterRemoval {
        /// Sign in again with no sign-out (the removed card's state as it is).
        SignIn,
        /// A plain "Sign out" first (no unbind), then sign in: the route the removed
        /// card offers.
        SignOutThenSignIn,
    }

    /// The fake Worker and PostgREST a test's service talks to, kept alive with it.
    type FakeCloud = (
        Arc<crate::auth::fake_worker::FakeWorker>,
        crate::cloud_sync::fake_postgrest::FakePostgrest,
    );

    /// A database whose person was removed (wipe done, state `Removed`), then signed
    /// in again with the answer `bind_identity` gives now.
    async fn readmit_after_removal(
        outcome_body: &str,
        after: AfterRemoval,
    ) -> (
        CloudSyncSvc,
        tempfile::TempDir,
        anyhow::Result<String>,
        FakeCloud,
    ) {
        readmit_after_removal_as(outcome_body, None, after).await
    }

    /// Same, with the database bound by `other_uid` (another account than the one
    /// that signs in now) when the removal was applied.
    async fn readmit_after_removal_as(
        outcome_body: &str,
        other_uid: Option<&str>,
        after: AfterRemoval,
    ) -> (
        CloudSyncSvc,
        tempfile::TempDir,
        anyhow::Result<String>,
        FakeCloud,
    ) {
        use nodespace_sync::state::WorkspaceTerminal;
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let pg = postgrest_with(
            &[entry_row("tenant_acme", "Acme", "person-ws-1")],
            r#"{"outcome":"bound","person_node_id":"person-ws-1","status":"active","role":"member"}"#,
        )
        .await;
        let (svc, dir, pg) = svc_for_worker_with(&worker, "", pg).await;
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        let ns = registry_ns(&svc, &svc.default_db_id).await;
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        svc.deactivate_locked().await;
        {
            let mut st = svc.sync_state.lock().await;
            if let Some(uid) = other_uid {
                st.set_bound_person_id("person-ws-1", uid);
            }
            st.set_workspace_terminal(WorkspaceTerminal::RemovedPendingWipe);
            st.set_workspace_terminal(WorkspaceTerminal::Removed);
            st.save().unwrap();
        }
        if let AfterRemoval::SignOutThenSignIn = after {
            svc.do_sign_out().await;
        }
        pg.rpc("bind_identity", "200 OK", outcome_body);
        let result = legacy_sign_in(&svc, &worker, "tenant_acme").await;
        (svc, dir, result, (worker, pg))
    }

    /// What the status gate decides for the database right now, with the signed-in
    /// account's token (discovery is the fake PostgREST's row).
    async fn gate_now(svc: &CloudSyncSvc) -> super::super::status::Gate {
        let ns = registry_ns(svc, &svc.default_db_id).await;
        let journal = super::super::apply::journal_for_user(
            &svc.state_root,
            &svc.config.user_id,
            &svc.conflict_tx,
        );
        super::super::status::evaluate_gate(
            &svc.config,
            &crate::auth::fake_worker::access_token(),
            &ns,
            &svc.sync_state,
            &journal,
        )
        .await
    }

    /// The owner added a removed person again and the person signs in, with or
    /// without a plain sign-out first (no unbind, no restart): the removed marker is
    /// lifted, consent is asked for again (the data was wiped), the status is the
    /// confirmation screen, and once confirmed the status gate lets the session run
    /// instead of parking it as removed. The account survives the sign-out, so the
    /// readmission is recognised as the removed account's own.
    #[tokio::test]
    async fn a_removed_person_who_is_readded_and_signs_in_again_is_brought_back() {
        for after in [AfterRemoval::SignIn, AfterRemoval::SignOutThenSignIn] {
            for body in [
                r#"{"outcome":"readmitted","person_node_id":"person-ws-1","status":"active","role":"member"}"#,
                r#"{"outcome":"already_bound","person_node_id":"person-ws-1","status":"active","role":"member"}"#,
            ] {
                let (svc, _dir, result, _cloud) = readmit_after_removal(body, after).await;
                result.unwrap();
                {
                    let st = svc.sync_state.lock().await;
                    assert_eq!(st.workspace_terminal(), None, "{after:?} {body}");
                    assert_eq!(st.removal_at(), None, "{after:?} {body}");
                }
                let reloaded = SyncStateManager::load(super::super::sync_state_path(
                    &svc.state_root,
                    &svc.config.user_id,
                    &svc.default_db_id,
                ))
                .unwrap();
                assert_eq!(
                    reloaded.workspace_terminal(),
                    None,
                    "persisted: {after:?} {body}"
                );
                let ns = registry_ns(&svc, &svc.default_db_id).await;
                assert!(
                    !crate::sync_settings::get_sync_enabled(&ns).await.unwrap(),
                    "the wiped data needs the first-sync confirmation again: {after:?} {body}"
                );
                assert!(svc.first_sync.is_pending().await, "{after:?} {body}");
                CloudSyncServiceGrpc::confirm_first_sync(
                    &svc,
                    Request::new(ConfirmFirstSyncRequest::default()),
                )
                .await
                .unwrap();
                assert_eq!(
                    gate_now(&svc).await,
                    super::super::status::Gate::Proceed,
                    "the confirmed session is not parked as removed: {after:?} {body}"
                );
                svc.deactivate_locked().await;
            }
        }
    }

    /// A bind the cloud does not accept, or one that reports the person is still not
    /// active, must never lift the removed marker, sign-out or not.
    #[tokio::test]
    async fn a_still_removed_person_keeps_the_removed_marker_on_sign_in() {
        use nodespace_sync::state::WorkspaceTerminal;
        for after in [AfterRemoval::SignIn, AfterRemoval::SignOutThenSignIn] {
            for body in [
                r#"{"outcome":"refused"}"#,
                r#"{"outcome":"already_bound","person_node_id":"person-ws-1","status":"removed","role":"member"}"#,
                r#"{"outcome":"already_bound","person_node_id":"person-ws-1","status":"suspended","role":"member"}"#,
            ] {
                let (svc, _dir, _result, _cloud) = readmit_after_removal(body, after).await;
                assert_eq!(
                    svc.sync_state.lock().await.workspace_terminal(),
                    Some(WorkspaceTerminal::Removed),
                    "{after:?} {body}"
                );
                svc.deactivate_locked().await;
            }
        }
    }

    /// Another account that the cloud accepts does not lift a removal applied to the
    /// account this database was bound for, and does not become that account either:
    /// signing out and in again, as often as it likes, still finds the removal. That
    /// needs the unbind.
    #[tokio::test]
    async fn another_account_does_not_lift_the_removal_of_the_bound_one() {
        use nodespace_sync::state::WorkspaceTerminal;
        for after in [AfterRemoval::SignIn, AfterRemoval::SignOutThenSignIn] {
            let (svc, _dir, _r, (worker, _pg)) = readmit_after_removal_as(
                r#"{"outcome":"readmitted","person_node_id":"person-ws-1","status":"active","role":"member"}"#,
                Some("some-other-account"),
                after,
            )
            .await;
            assert_eq!(
                svc.sync_state.lock().await.workspace_terminal(),
                Some(WorkspaceTerminal::Removed),
                "{after:?}"
            );
            assert_eq!(
                svc.sync_state.lock().await.account_uid(),
                Some("some-other-account"),
                "{after:?}: the removal stays the removed account's"
            );
            for _ in 0..2 {
                svc.deactivate_locked().await;
                svc.do_sign_out().await;
                legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
                assert_eq!(
                    svc.sync_state.lock().await.workspace_terminal(),
                    Some(WorkspaceTerminal::Removed),
                    "{after:?}: a later sign-in by the same other account"
                );
            }
            svc.deactivate_locked().await;
        }
    }

    #[tokio::test]
    async fn failing_outcomes_unbind_push_nothing_and_show_the_exact_text() {
        for (body, text, expected_reason) in [
            (
                r#"{"outcome":"uid_conflict","reason":"internal detail one"}"#,
                "This account is already linked to another person in this workspace.",
                PbReason::BindUidConflict,
            ),
            (
                r#"{"outcome":"person_conflict","reason":"internal detail two"}"#,
                "This person is already linked to another account.",
                PbReason::BindPersonConflict,
            ),
            (
                r#"{"outcome":"refused","reason":"internal detail three"}"#,
                "This account cannot join this workspace. Contact your admin or owner.",
                PbReason::BindRefused,
            ),
        ] {
            let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
            let pg = postgrest_with(&[entry_row("tenant_acme", "Acme", "person-ws-1")], body).await;
            let (svc, _dir, pg) = svc_for_worker_with(&worker, "", pg).await;

            let err = browser_sign_in(&svc, &worker, "tenant_acme")
                .await
                .expect_err(body);
            assert_eq!(err.to_string(), text, "{body}");
            let ev = svc.status_rx.borrow().clone();
            assert_eq!(ev.state, PbState::Error as i32, "{body}");
            assert_eq!(ev.detail, text, "the database's own reason is never shown");
            assert_eq!(
                ev.reason, expected_reason as i32,
                "the app acts on the typed reason, not the text: {body}"
            );
            assert_eq!(pg.rpc_calls("bind_identity").len(), 1, "{body}");
            assert_nothing_bound(&svc, &pg, "tenant_acme").await;
        }
    }

    #[test]
    fn a_sign_in_that_did_not_finish_carries_its_typed_reason() {
        let ev = pkce_failed_event(&anyhow!("PKCE callback timed out"));
        assert_eq!(ev.state, PbState::Error as i32);
        assert_eq!(ev.reason, PbReason::SignInFailed as i32);
        assert!(
            ev.detail.starts_with("PKCE failed"),
            "the text stays for display"
        );
    }

    #[tokio::test]
    async fn other_refusals_of_a_sign_in_carry_no_reason() {
        // The active database changed while the browser was open: an error the app shows as text only.
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, dir, _pg) = svc_for_worker(&worker, "").await;
        let task = svc.begin_signin().await.unwrap();
        let other = svc
            .manager
            .create("B".into(), Some(dir.path().join("b.db")))
            .await
            .unwrap();
        svc.activate(other.id.to_string()).await.unwrap();
        let outcome = crate::auth::pkce::PkceOutcome {
            jwt: "j".into(),
            refresh_token: Some("r".into()),
            expires_in: Some(3600),
            workspace: "tenant_acme".into(),
        };
        task.complete(outcome).await.expect_err("target changed");
        let ev = svc.status_rx.borrow().clone();
        assert_eq!(ev.state, PbState::Error as i32);
        assert_eq!(ev.reason, PbReason::Unspecified as i32);
    }

    #[tokio::test]
    async fn an_unknown_outcome_or_a_failed_call_unbinds_and_pushes_nothing() {
        // An outcome the daemon does not know is not a success.
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let pg = postgrest_with(
            &[entry_row("tenant_acme", "Acme", "person-ws-1")],
            r#"{"outcome":"pending"}"#,
        )
        .await;
        let (svc, _dir, pg) = svc_for_worker_with(&worker, "", pg).await;
        browser_sign_in(&svc, &worker, "tenant_acme")
            .await
            .expect_err("pending is not an outcome");
        assert_nothing_bound(&svc, &pg, "tenant_acme").await;

        // A rejected call is not a success either.
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let pg = postgrest_with(&[entry_row("tenant_acme", "Acme", "person-ws-1")], "{}").await;
        pg.rpc("bind_identity", "500 Internal Server Error", "{}");
        let (svc, _dir, pg) = svc_for_worker_with(&worker, "", pg).await;
        browser_sign_in(&svc, &worker, "tenant_acme")
            .await
            .expect_err("HTTP 500");
        assert_nothing_bound(&svc, &pg, "tenant_acme").await;
    }

    #[tokio::test]
    async fn a_workspace_discovery_does_not_offer_is_not_bound_and_bind_identity_is_not_called() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let pg = postgrest_with(
            &[entry_row("tenant_beta", "Beta", "person-beta")],
            MEMBER_BOUND,
        )
        .await;
        let (svc, _dir, pg) = svc_for_worker_with(&worker, "", pg).await;
        browser_sign_in(&svc, &worker, "tenant_acme")
            .await
            .expect_err("tenant_acme is not in discovery");
        assert!(pg.rpc_calls("bind_identity").is_empty());
        assert_nothing_bound(&svc, &pg, "tenant_acme").await;
        assert_nothing_bound(&svc, &pg, "tenant_beta").await;
    }

    /// The workspace and the person come from the /token response's workspace and its
    /// own discovery row only: another row listed first changes nothing, and the
    /// default schema is never bound.
    #[tokio::test]
    async fn the_bind_uses_the_workspace_the_token_named_and_never_the_public_default() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let pg = postgrest_with(
            &[
                entry_row("tenant_beta", "Beta", "person-beta"),
                entry_row("tenant_public", "Public", "person-public"),
                entry_row("tenant_acme", "Acme", "person-acme"),
            ],
            MEMBER_BOUND,
        )
        .await;
        let (svc, _dir, pg) = svc_for_worker_with(&worker, "", pg).await;
        let default_ns = registry_ns(&svc, &svc.default_db_id).await;
        assert!(svc.config.schema.is_empty(), "no schema before sign-in");
        assert!(crate::sync_settings::get_bound_tenant(&default_ns)
            .await
            .unwrap()
            .is_none());

        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();

        let calls = pg.rpc_calls("bind_identity");
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].header("content-profile"), Some("tenant_acme"));
        assert_eq!(
            calls[0].json(),
            serde_json::json!({"p_person": "person-acme"})
        );
        let (schema, _) = crate::sync_settings::get_bound_tenant(&default_ns)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(schema, "tenant_acme");
        assert_ne!(schema, "tenant_public");
        svc.deactivate_locked().await;
    }

    /// Nothing is pushed until the person confirms; the count the prompt shows is
    /// the number of nodes the first push would share, without the member's own
    /// seeded person, and confirming opts the database in and starts the session.
    #[tokio::test]
    async fn nothing_is_pushed_before_the_confirmation_and_confirming_starts_sync() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let pg = postgrest_with(
            &[entry_row("tenant_acme", "Acme Inc", "person-ws-1")],
            MEMBER_BOUND,
        )
        .await;
        let (svc, _dir, pg) = svc_for_worker_with(&worker, "", pg).await;
        let default_ns = registry_ns(&svc, &svc.default_db_id).await;
        for i in 0..3 {
            write_local_note(&default_ns, &format!("note {i}")).await;
        }
        let seed = super::super::bind::local_person(&default_ns)
            .await
            .unwrap()
            .unwrap()
            .id;

        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        // Everything local except the settings node, core's built-in items and the
        // member's own seeded person (the bind itself adds the Sync settings schema, so this is taken
        // after it).
        let all = default_ns
            .query_nodes(nodespace_core::NodeFilter::default())
            .await
            .unwrap();
        let built_in = super::super::bind::built_in_node_ids(
            &nodespace_sync::built_in_policy::BuiltInGate::default(),
            &default_ns,
            &all,
        )
        .await
        .unwrap();
        assert!(!built_in.is_empty(), "core seeds its schemas");
        let expected = all
            .iter()
            .filter(|n| {
                n.id != nodespace_sync::device_local::SETTINGS_NODE_ID
                    && n.id != seed
                    && !built_in.contains(&n.id)
            })
            .count() as u64;
        assert!(expected >= 3);
        // Give a (wrongly) started session every chance to talk.
        tokio::time::sleep(Duration::from_millis(300)).await;

        let ev = svc.status_rx.borrow().clone();
        assert_eq!(ev.state, PbState::AwaitingFirstSyncConfirmation as i32);
        assert_eq!(ev.first_sync.unwrap().node_count, expected);
        assert_eq!(
            pg.requests().len(),
            2,
            "discovery and bind_identity only: {:?}",
            pg.requests()
        );
        assert!(!crate::sync_settings::get_sync_enabled(&default_ns)
            .await
            .unwrap());

        CloudSyncServiceGrpc::confirm_first_sync(
            &svc,
            Request::new(ConfirmFirstSyncRequest::default()),
        )
        .await
        .expect("confirming starts the first sync");
        assert!(crate::sync_settings::get_sync_enabled(&default_ns)
            .await
            .unwrap());
        assert!(!svc.first_sync.is_pending().await);
        // A second confirmation has nothing to confirm.
        let again = CloudSyncServiceGrpc::confirm_first_sync(
            &svc,
            Request::new(ConfirmFirstSyncRequest::default()),
        )
        .await
        .unwrap_err();
        assert_eq!(again.code(), tonic::Code::FailedPrecondition);
        svc.deactivate_locked().await;
    }

    async fn authors_of(ns: &Arc<NodeService>, id: &str, relationship: &str) -> Vec<String> {
        ns.get_related_nodes(id, relationship, "out")
            .await
            .unwrap()
            .into_iter()
            .map(|n| n.id)
            .collect()
    }

    fn owner_details(first: &str, last: &str, email: &str) -> crate::pb::OwnerDetails {
        crate::pb::OwnerDetails {
            first_name: first.into(),
            last_name: last.into(),
            email: email.into(),
        }
    }

    async fn confirm_with(
        svc: &CloudSyncSvc,
        details: Option<crate::pb::OwnerDetails>,
    ) -> Result<(), Status> {
        CloudSyncServiceGrpc::confirm_first_sync(
            svc,
            Request::new(ConfirmFirstSyncRequest {
                owner_details: details,
            }),
        )
        .await
        .map(|_| ())
    }

    /// The owner publishing the database they have: the prompt asks for their details,
    /// confirming without them (or with an incomplete set) changes nothing and keeps the
    /// confirmation waiting, and confirming with them saves them on the owner's person
    /// and links every blank author to it before the session starts. Built-in items stay
    /// blank and no node's version changes.
    #[tokio::test]
    async fn the_owners_confirmation_attributes_the_blank_work_to_them() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let pg = postgrest_with(&[owner_row("tenant_acme", "Acme Inc")], BOUND_AS_OWNER).await;
        let (svc, _dir, _pg) = svc_for_worker_with(&worker, "", pg).await;
        let default_ns = registry_ns(&svc, &svc.default_db_id).await;
        let mut notes = Vec::new();
        for i in 0..3 {
            let id = default_ns
                .create_node_with_parent(nodespace_core::services::CreateNodeParams {
                    id: None,
                    node_type: "text".into(),
                    content: format!("note {i}"),
                    parent_id: None,
                    position: nodespace_core::services::InsertPositionOwned::End,
                    properties: serde_json::json!({}),
                    lifecycle_status: None,
                })
                .await
                .unwrap();
            notes.push(id);
        }
        let owner = super::super::bind::local_person(&default_ns)
            .await
            .unwrap()
            .unwrap();
        let versions_before: Vec<i64> = {
            let mut v = Vec::new();
            for id in &notes {
                v.push(default_ns.get_node(id).await.unwrap().unwrap().version);
            }
            v
        };

        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();

        // The prompt asks for the details; nothing is attributed while it waits.
        let ev = svc.status_rx.borrow().clone();
        assert_eq!(ev.state, PbState::AwaitingFirstSyncConfirmation as i32);
        assert!(
            ev.first_sync.unwrap().owner_details.is_some(),
            "the owner is asked for their details"
        );
        for id in &notes {
            assert!(authors_of(&default_ns, id, "created_by").await.is_empty());
            assert!(authors_of(&default_ns, id, "modified_by").await.is_empty());
        }

        // Not given, or incomplete: refused, nothing changed, still waiting.
        for details in [
            None,
            Some(owner_details("", "Example", "ada@example.com")),
            Some(owner_details("Ada", "  ", "ada@example.com")),
            Some(owner_details("Ada", "Example", "")),
            Some(owner_details("Ada", "Example", "not-an-address")),
        ] {
            let refused = confirm_with(&svc, details.clone()).await.unwrap_err();
            assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{details:?}");
            assert!(svc.first_sync.is_pending().await, "{details:?}");
            assert!(!crate::sync_settings::get_sync_enabled(&default_ns)
                .await
                .unwrap());
            for id in &notes {
                assert!(authors_of(&default_ns, id, "created_by").await.is_empty());
            }
        }

        confirm_with(
            &svc,
            Some(owner_details("  Ada ", "Example", "ada@example.com")),
        )
        .await
        .expect("complete details confirm the first sync");

        assert!(crate::sync_settings::get_sync_enabled(&default_ns)
            .await
            .unwrap());
        for (id, version) in notes.iter().zip(&versions_before) {
            assert_eq!(
                authors_of(&default_ns, id, "created_by").await,
                std::slice::from_ref(&owner.id)
            );
            assert_eq!(
                authors_of(&default_ns, id, "modified_by").await,
                std::slice::from_ref(&owner.id)
            );
            assert_eq!(
                default_ns.get_node(id).await.unwrap().unwrap().version,
                *version,
                "attribution changes no node's version"
            );
        }
        // The owner's person holds what was given, trimmed.
        let person = default_ns.get_node(&owner.id).await.unwrap().unwrap();
        assert_eq!(
            person.properties["person"],
            serde_json::json!({
                "first_name": "Ada", "last_name": "Example", "email": "ada@example.com"
            })
        );
        // The built-in items and the settings node stay blank.
        assert!(authors_of(
            &default_ns,
            nodespace_sync::device_local::SETTINGS_NODE_ID,
            "created_by"
        )
        .await
        .is_empty());
        svc.deactivate_locked().await;
    }

    /// A member joining a workspace is never asked for details and nothing is filled on
    /// their behalf, even when the confirmation is given details anyway.
    #[tokio::test]
    async fn a_member_is_not_asked_and_nothing_is_filled() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let pg = postgrest_with(
            &[entry_row("tenant_acme", "Acme Inc", "person-ws-1")],
            MEMBER_BOUND,
        )
        .await;
        let (svc, _dir, _pg) = svc_for_worker_with(&worker, "", pg).await;
        let default_ns = registry_ns(&svc, &svc.default_db_id).await;
        let note = write_local_note(&default_ns, "member note").await;
        let id = default_ns
            .query_nodes(nodespace_core::NodeFilter::default())
            .await
            .unwrap()
            .into_iter()
            .find(|n| n.content == note)
            .unwrap()
            .id;

        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();

        let ev = svc.status_rx.borrow().clone();
        assert!(ev.first_sync.unwrap().owner_details.is_none());
        confirm_with(
            &svc,
            Some(owner_details("Eve", "Member", "eve@example.com")),
        )
        .await
        .expect("confirming needs no details");
        assert!(authors_of(&default_ns, &id, "created_by").await.is_empty());
        assert!(authors_of(&default_ns, &id, "modified_by").await.is_empty());
        svc.deactivate_locked().await;
    }

    /// Declining the confirmation (the prompt closed, the session ended) changes no
    /// author link and no person.
    #[tokio::test]
    async fn declining_the_confirmation_changes_no_author() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let pg = postgrest_with(&[owner_row("tenant_acme", "Acme Inc")], BOUND_AS_OWNER).await;
        let (svc, _dir, _pg) = svc_for_worker_with(&worker, "", pg).await;
        let default_ns = registry_ns(&svc, &svc.default_db_id).await;
        write_local_note(&default_ns, "kept as it is").await;
        let owner = super::super::bind::local_person(&default_ns)
            .await
            .unwrap()
            .unwrap();
        let links_before = default_ns
            .get_related_nodes(&owner.id, "created_by", "in")
            .await
            .unwrap()
            .len();

        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        // The person closes the prompt: the app calls nothing. Signing out ends the wait.
        svc.first_sync.clear().await;

        assert_eq!(
            default_ns
                .get_related_nodes(&owner.id, "created_by", "in")
                .await
                .unwrap()
                .len(),
            links_before
        );
        let person = default_ns.get_node(&owner.id).await.unwrap().unwrap();
        assert_eq!(person.properties, owner.properties);
        svc.deactivate_locked().await;
    }

    /// The first sweep after the confirmation files the person's existing local nodes
    /// into the workspace's default open collection: the bind stores no landing
    /// collection, and every atomic insert names the default one.
    #[tokio::test]
    async fn the_first_sweep_after_confirmation_sends_nodes_unfiled() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let pg = postgrest_with(
            &[entry_row("tenant_acme", "Acme Inc", "person-ws-1")],
            MEMBER_BOUND,
        )
        .await;
        pg.rpc("insert_node_with_member_of", "201 Created", "");
        let (svc, _dir, pg) = svc_for_worker_with(&worker, "", pg).await;
        let default_ns = registry_ns(&svc, &svc.default_db_id).await;
        for i in 0..3 {
            write_local_note(&default_ns, &format!("note {i}")).await;
        }
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        let (_, stored) = crate::sync_settings::get_bound_tenant(&default_ns)
            .await
            .unwrap()
            .expect("bound");
        assert!(stored.is_empty(), "the bind stores no landing collection");

        CloudSyncServiceGrpc::confirm_first_sync(
            &svc,
            Request::new(ConfirmFirstSyncRequest::default()),
        )
        .await
        .expect("confirming starts the first sync");

        let mut inserts = Vec::new();
        for _ in 0..100 {
            inserts = pg.rpc_calls("insert_node_with_member_of");
            if inserts.len() >= 3 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(
            inserts.len() >= 3,
            "the notes reach the workspace: {:?}",
            pg.requests()
        );
        for call in &inserts {
            assert!(
                call.json()
                    .get("p_collection_id")
                    .is_some_and(|c| c.is_null()),
                "a note of a workspace bound without a collection goes in unfiled: {}",
                call.json()
            );
        }
        svc.deactivate_locked().await;
    }

    #[tokio::test]
    async fn confirming_with_nothing_waiting_is_refused() {
        let (svc, _dir) = make_test_svc().await;
        let err = CloudSyncServiceGrpc::confirm_first_sync(
            &svc,
            Request::new(ConfirmFirstSyncRequest::default()),
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    }

    /// Declining or closing the prompt is not calling ConfirmFirstSync: the database
    /// stays bound, nothing is pushed, and the next start asks again.
    #[tokio::test]
    async fn declining_stays_bound_pushes_nothing_and_asks_again_on_the_next_start() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let pg = postgrest_with(
            &[entry_row("tenant_acme", "Acme Inc", "person-ws-1")],
            MEMBER_BOUND,
        )
        .await;
        let (svc, dir, pg) = svc_for_worker_with(&worker, "", pg).await;
        let default_ns = registry_ns(&svc, &svc.default_db_id).await;
        write_local_note(&default_ns, "mine").await;
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        // The person closes the prompt: nothing happens. The daemon stops.
        svc.deactivate_locked().await;
        let requests_before = pg.requests().len();

        // The next start: the same machine state, a new service, the boot path.
        let svc2 = restart_svc(&svc, dir.path()).await;
        let (schema, _) = crate::sync_settings::get_bound_tenant(&default_ns)
            .await
            .unwrap()
            .expect("still bound");
        assert_eq!(schema, "tenant_acme");
        let child = svc2
            .session_registrar()
            .begin(svc2.default_db_id.clone(), schema.clone())
            .await;
        let started = svc2
            .first_sync_gate()
            .start_or_await(super::super::Launch {
                handles: svc2.handles(),
                node_service: default_ns.clone(),
                config: SyncConfig {
                    schema,
                    ..svc2.config.clone()
                },
                child,
                user_email: String::new(),
            })
            .await;
        assert_eq!(
            started,
            super::super::first_sync::Started::AwaitingConfirmation
        );
        let ev = svc2.status_rx.borrow().clone();
        assert_eq!(ev.state, PbState::AwaitingFirstSyncConfirmation as i32);
        let prompt = ev.first_sync.unwrap();
        assert_eq!(
            prompt.workspace_name, "Acme Inc",
            "the name survives a restart"
        );
        assert!(prompt.node_count >= 1);
        assert!(!crate::sync_settings::get_sync_enabled(&default_ns)
            .await
            .unwrap());
        assert_eq!(pg.requests().len(), requests_before, "nothing was sent");
        svc2.deactivate_locked().await;
    }

    /// Once confirmed, a start goes straight to syncing: no second prompt.
    #[tokio::test]
    async fn a_confirmed_database_starts_without_asking_again() {
        let (svc, _dir) = make_test_svc().await;
        crate::sync_settings::set_sync_enabled(&svc.node_service, true)
            .await
            .unwrap();
        let child = svc
            .session_registrar()
            .begin(svc.default_db_id.clone(), "tenant_demo".into())
            .await;
        let started = svc
            .first_sync_gate()
            .start_or_await(super::super::Launch {
                handles: svc.handles(),
                node_service: svc.node_service.clone(),
                config: svc.config.clone(),
                child,
                user_email: String::new(),
            })
            .await;
        assert_eq!(started, super::super::first_sync::Started::Running);
        assert!(!svc.first_sync.is_pending().await);
        svc.deactivate_locked().await;
    }

    /// A second workspace on the machine binds its own database and leaves the first
    /// one's binding and person alone; confirming one does not confirm the other.
    #[tokio::test]
    async fn a_second_bound_workspace_leaves_the_first_unaffected() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, dir, _pg) = svc_for_worker(&worker, "").await;
        let first_ns = registry_ns(&svc, &svc.default_db_id).await;
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();

        let second = svc
            .manager
            .create("Second".into(), Some(dir.path().join("second.db")))
            .await
            .unwrap();
        svc.activate(second.id.to_string()).await.unwrap();
        legacy_sign_in(&svc, &worker, "tenant_beta").await.unwrap();

        // The first database: still acme, still its person, still unconfirmed.
        assert_eq!(
            crate::sync_settings::get_bound_tenant(&first_ns)
                .await
                .unwrap()
                .unwrap()
                .0,
            "tenant_acme"
        );
        assert_eq!(
            svc.sync_state.lock().await.bound_person_id(),
            Some("person-acme")
        );
        // The second one is its own.
        let second_ns = registry_ns(&svc, &second.id.to_string()).await;
        assert_eq!(
            crate::sync_settings::get_bound_tenant(&second_ns)
                .await
                .unwrap()
                .unwrap()
                .0,
            "tenant_beta"
        );
        let second_state = svc.sync_state_of(&second.id.to_string()).await.unwrap();
        assert_eq!(
            second_state.lock().await.bound_person_id(),
            Some("person-beta")
        );

        CloudSyncServiceGrpc::confirm_first_sync(
            &svc,
            Request::new(ConfirmFirstSyncRequest::default()),
        )
        .await
        .unwrap();
        assert!(crate::sync_settings::get_sync_enabled(&second_ns)
            .await
            .unwrap());
        assert!(
            !crate::sync_settings::get_sync_enabled(&first_ns)
                .await
                .unwrap(),
            "confirming the second workspace does not confirm the first"
        );
        svc.deactivate_locked().await;
    }

    /// After a sign-out, signing in to the first workspace binds only its database; switching
    /// to the second bound database takes its signed-in person back from the binding (same
    /// account), so its identity and the author of its writes are the person again.
    #[tokio::test]
    async fn a_bound_database_switched_to_after_a_new_sign_in_has_its_person_again() {
        use nodespace_core::extensions::WriteAuthor;
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, dir, _pg) = svc_for_worker(&worker, "").await;
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        let second = svc
            .manager
            .create("Second".into(), Some(dir.path().join("second.db")))
            .await
            .unwrap();
        svc.activate(second.id.to_string()).await.unwrap();
        legacy_sign_in(&svc, &worker, "tenant_beta").await.unwrap();
        let second_state = svc.sync_state_of(&second.id.to_string()).await.unwrap();
        let second_file = svc.database_path(&second.id.to_string()).await.unwrap();

        svc.do_sign_out().await;
        assert_eq!(second_state.lock().await.bound_person_id(), None);
        assert_eq!(
            crate::write_author::SignedInPerson.author(&second_file),
            None
        );

        svc.activate(svc.default_db_id.clone()).await.unwrap();
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        svc.activate(second.id.to_string()).await.unwrap();

        assert_eq!(
            second_state.lock().await.bound_person_id(),
            Some("person-beta")
        );
        assert_eq!(
            svc.active_bound_person_id().await.as_deref(),
            Some("person-beta"),
            "the identity of the switched database"
        );
        assert_eq!(
            crate::write_author::SignedInPerson
                .author(&second_file)
                .as_deref(),
            Some("person-beta"),
            "the author of a write in the switched database"
        );
        svc.deactivate_locked().await;
    }

    /// The person is taken back only for the account the database is bound for: a session
    /// started with another account's token leaves it signed out.
    #[tokio::test]
    async fn another_account_does_not_take_back_the_person() {
        let (svc, _dir) = make_test_svc().await;
        {
            let mut st = svc.sync_state.lock().await;
            st.set_bound_person_id("person-a", "uid-a");
            st.clear_bound_person_id();
        }
        let signed_in_as = |uid: &'static str| TokenEntry {
            access_token: crate::auth::fake_worker::jwt(uid, "x@example.test"),
            refresh_token: None,
            expires_at: Utc::now() + ChronoDuration::hours(1),
        };
        svc.token_store.set(signed_in_as("uid-b")).await;
        svc.restore_signed_in_person(&svc.sync_state).await;
        assert_eq!(svc.sync_state.lock().await.bound_person_id(), None);

        svc.token_store.set(signed_in_as("uid-a")).await;
        svc.restore_signed_in_person(&svc.sync_state).await;
        assert_eq!(
            svc.sync_state.lock().await.bound_person_id(),
            Some("person-a")
        );

        // A sign-out between the session reading its token and the restore: the store is
        // empty by the time the restore takes the state's lock, so nothing comes back.
        let read_earlier = crate::auth::fake_worker::jwt("uid-a", "x@example.test");
        svc.sync_state.lock().await.clear_bound_person_id();
        svc.token_store.clear().await;
        super::super::restore_signed_in_person(&svc.sync_state, &svc.token_store, &read_earlier)
            .await;
        assert_eq!(svc.sync_state.lock().await.bound_person_id(), None);
    }

    // ── BindTenant ────────────────────────────────────────────────────

    async fn rpc_svc(
        rows: &[serde_json::Value],
        bind_body: &str,
    ) -> (
        CloudSyncSvc,
        tempfile::TempDir,
        crate::cloud_sync::fake_postgrest::FakePostgrest,
    ) {
        let pg = postgrest_with(rows, bind_body).await;
        let mut config = make_test_config();
        config.base_url = pg.url.clone();
        let (svc, dir) = make_test_svc_with(config).await;
        svc.token_store
            .set(TokenEntry {
                access_token: crate::auth::fake_worker::access_token(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;
        (svc, dir, pg)
    }

    /// `BindTenant` as the tests of the bind mechanics use it: an empty schema is the
    /// real RPC (unbind), anything else binds the active database in place, which the RPC
    /// itself refuses (ADR-106).
    async fn bind_rpc(
        svc: &CloudSyncSvc,
        req: Request<BindTenantRequest>,
    ) -> Result<Response<BindTenantResponse>, Status> {
        if req.get_ref().tenant_schema.is_empty() {
            return CloudSyncServiceGrpc::bind_tenant(svc, req).await;
        }
        let r = req.into_inner();
        svc.bind_in_place_for_tests(r.tenant_schema, r.person_node_id)
            .await
    }

    /// The RPC no longer binds a workspace: that is the sign-in's job, which asks first.
    #[tokio::test]
    async fn bind_tenant_refuses_to_bind_a_workspace_and_changes_nothing() {
        let (svc, _dir, pg) = rpc_svc(
            &[entry_row("tenant_acme", "Acme", "person-ws-1")],
            MEMBER_BOUND,
        )
        .await;
        let ns = registry_ns(&svc, &svc.default_db_id).await;
        let err = CloudSyncServiceGrpc::bind_tenant(&svc, bind_request("tenant_acme", ""))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
        assert!(crate::sync_settings::get_bound_tenant(&ns)
            .await
            .unwrap()
            .is_none());
        assert!(pg.rpc_calls("bind_identity").is_empty());
    }

    fn bind_request(schema: &str, person: &str) -> Request<BindTenantRequest> {
        Request::new(BindTenantRequest {
            tenant_schema: schema.into(),
            person_node_id: person.into(),
        })
    }

    #[tokio::test]
    async fn bind_tenant_binds_with_discoverys_person_and_reports_the_outcome() {
        let (svc, _dir, pg) = rpc_svc(
            &[entry_row("tenant_acme", "Acme", "person-ws-1")],
            MEMBER_BOUND,
        )
        .await;
        let resp = bind_rpc(&svc, bind_request("tenant_acme", ""))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(resp.outcome, BindOutcome::Bound as i32);
        assert_eq!(resp.tenant_schema, "tenant_acme");
        assert_eq!(resp.person_node_id, "person-ws-1");
        assert!(resp.message.is_empty());
        assert_eq!(
            pg.rpc_calls("bind_identity")[0].json(),
            serde_json::json!({"p_person": "person-ws-1"})
        );
        assert!(svc.first_sync.is_pending().await);
        assert!(pg.writes_other_than_bind().is_empty());
        svc.deactivate_locked().await;
    }

    #[tokio::test]
    async fn bind_tenant_reports_a_failing_outcome_with_its_text_and_unbinds() {
        let (svc, _dir, pg) = rpc_svc(
            &[entry_row("tenant_acme", "Acme", "person-ws-1")],
            r#"{"outcome":"person_conflict","reason":"x"}"#,
        )
        .await;
        let resp = bind_rpc(&svc, bind_request("tenant_acme", ""))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(resp.outcome, BindOutcome::PersonConflict as i32);
        assert_eq!(
            resp.message,
            "This person is already linked to another account."
        );
        assert!(resp.tenant_schema.is_empty() && resp.person_node_id.is_empty());
        let ns = registry_ns(&svc, &svc.default_db_id).await;
        assert!(crate::sync_settings::get_bound_tenant(&ns)
            .await
            .unwrap()
            .is_none());
        assert!(!svc.first_sync.is_pending().await);
        assert!(pg.writes_other_than_bind().is_empty());
    }

    /// A re-bind that fails leaves the database unbound, so a first sync that was
    /// waiting for confirmation is dropped with it.
    #[tokio::test]
    async fn a_failed_rebind_drops_the_waiting_confirmation() {
        let (svc, _dir, pg) = rpc_svc(
            &[entry_row("tenant_acme", "Acme", "person-ws-1")],
            MEMBER_BOUND,
        )
        .await;
        bind_rpc(&svc, bind_request("tenant_acme", ""))
            .await
            .unwrap();
        assert!(svc.first_sync.is_pending().await);

        pg.rpc("bind_identity", "200 OK", r#"{"outcome":"refused"}"#);
        let resp = bind_rpc(&svc, bind_request("tenant_acme", ""))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(resp.outcome, BindOutcome::Refused as i32);
        assert!(!svc.first_sync.is_pending().await);
        let ns = registry_ns(&svc, &svc.default_db_id).await;
        assert!(crate::sync_settings::get_bound_tenant(&ns)
            .await
            .unwrap()
            .is_none());
        assert!(svc.sync_state.lock().await.bound_person_id().is_none());
    }

    /// A bind of a database that carries the workspace's sync state, refused by the
    /// cloud, leaves it unbound AND without that state, so a later workspace does not
    /// skip notes marked as synced to this one.
    #[tokio::test]
    async fn a_refused_rebind_forgets_the_workspaces_sync_state() {
        let (svc, _dir, pg) = rpc_svc(
            &[entry_row("tenant_acme", "Acme", "person-a")],
            MEMBER_BOUND,
        )
        .await;
        bind_rpc(&svc, bind_request("tenant_acme", ""))
            .await
            .unwrap();
        {
            let mut st = svc.sync_state.lock().await;
            st.mark_synced("note-1", 4);
            st.mark_pending_delete("deleted-note");
            st.set_sync_cursor(77);
            st.save().unwrap();
        }

        pg.rpc("bind_identity", "200 OK", r#"{"outcome":"refused"}"#);
        let resp = bind_rpc(&svc, bind_request("tenant_acme", ""))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(resp.outcome, BindOutcome::Refused as i32);

        let ns = registry_ns(&svc, &svc.default_db_id).await;
        assert!(crate::sync_settings::get_bound_tenant(&ns)
            .await
            .unwrap()
            .is_none());
        let st = svc.sync_state.lock().await;
        assert!(
            st.synced_node_ids().is_empty(),
            "the workspace's synced map survived the rollback"
        );
        assert_eq!(st.last_sync_cursor(), None, "the cursor survived");
        assert!(
            st.pending_deletes().is_empty(),
            "queued deletes of an unbound database go as an unbind drops them"
        );
    }

    /// A suspended person keeps the synced map through a refused re-bind: a later removal
    /// wipe is driven by it.
    #[tokio::test]
    async fn a_refused_rebind_keeps_the_synced_map_of_a_suspended_workspace() {
        use nodespace_sync::state::WorkspaceTerminal;
        let (svc, _dir, pg) = rpc_svc(
            &[entry_row("tenant_acme", "Acme", "person-a")],
            MEMBER_BOUND,
        )
        .await;
        bind_rpc(&svc, bind_request("tenant_acme", ""))
            .await
            .unwrap();
        {
            let mut st = svc.sync_state.lock().await;
            st.mark_synced("note-1", 4);
            st.set_workspace_terminal(WorkspaceTerminal::Suspended);
            st.save().unwrap();
        }

        pg.rpc("bind_identity", "200 OK", r#"{"outcome":"refused"}"#);
        let refused = bind_rpc(&svc, bind_request("tenant_acme", ""))
            .await
            .expect("a refused bind is a reply, not a transport error")
            .into_inner();
        assert_eq!(
            refused.outcome,
            BindOutcome::Refused as i32,
            "the test must reach the rollback"
        );

        let st = svc.sync_state.lock().await;
        assert!(st.synced_node_ids().contains("note-1"));
        assert_eq!(st.workspace_terminal(), Some(WorkspaceTerminal::Suspended));
    }

    /// A member's seeded person archived at session start, with the session ended by an
    /// unbind before any catch-up restored or merged it, is the local-only database's
    /// own person again.
    #[tokio::test]
    async fn unbinding_gives_back_a_seed_archived_for_an_adoption_that_never_ran() {
        let (svc, _dir, _pg) = rpc_svc(
            &[entry_row("tenant_acme", "Acme", "person-a")],
            MEMBER_BOUND,
        )
        .await;
        bind_rpc(&svc, bind_request("tenant_acme", ""))
            .await
            .unwrap();
        let ns = registry_ns(&svc, &svc.default_db_id).await;
        let seed = svc
            .sync_state
            .lock()
            .await
            .local_seed_person_id()
            .map(String::from)
            .expect("the bind recorded the seeded person");
        let node = ns.get_node(&seed).await.unwrap().unwrap();
        ns.update_node(
            &seed,
            node.version,
            nodespace_core::NodeUpdate::new().with_lifecycle_status("archived".to_string()),
        )
        .await
        .unwrap();

        bind_rpc(&svc, bind_request("", "")).await.unwrap();

        assert_eq!(
            ns.get_node(&seed).await.unwrap().unwrap().lifecycle_status,
            "active"
        );
    }

    /// A database confirmed for one workspace and later bound to another is asked
    /// again: unbinding forgets the consent.
    #[tokio::test]
    async fn a_database_unbound_and_bound_elsewhere_is_asked_again() {
        let (svc, _dir, _pg) = rpc_svc(
            &[
                entry_row("tenant_acme", "Acme", "person-a"),
                entry_row("tenant_beta", "Beta", "person-b"),
            ],
            MEMBER_BOUND,
        )
        .await;
        bind_rpc(&svc, bind_request("tenant_acme", ""))
            .await
            .unwrap();
        CloudSyncServiceGrpc::confirm_first_sync(
            &svc,
            Request::new(ConfirmFirstSyncRequest::default()),
        )
        .await
        .unwrap();
        let ns = registry_ns(&svc, &svc.default_db_id).await;
        assert!(crate::sync_settings::get_sync_enabled(&ns).await.unwrap());

        bind_rpc(&svc, bind_request("", "")).await.unwrap();
        assert!(!crate::sync_settings::get_sync_enabled(&ns).await.unwrap());
        bind_rpc(&svc, bind_request("tenant_beta", ""))
            .await
            .unwrap();
        assert!(svc.first_sync.is_pending().await, "asked again for beta");
        assert_eq!(
            svc.status_rx.borrow().state,
            PbState::AwaitingFirstSyncConfirmation as i32
        );
        svc.deactivate_locked().await;
    }

    /// A refused re-bind ends the live session on that database too.
    #[tokio::test]
    async fn a_refused_rebind_ends_the_live_session() {
        let (svc, _dir, pg) = rpc_svc(
            &[entry_row("tenant_acme", "Acme", "person-a")],
            MEMBER_BOUND,
        )
        .await;
        bind_rpc(&svc, bind_request("tenant_acme", ""))
            .await
            .unwrap();
        pg.rpc("bind_identity", "200 OK", r#"{"outcome":"refused"}"#);
        bind_rpc(&svc, bind_request("tenant_acme", ""))
            .await
            .unwrap();
        let active = svc.active.lock().await;
        assert!(
            active.as_ref().is_none_or(|a| a.cancel.is_none()),
            "no session is left running"
        );
    }

    /// Discovery rows with an unknown source are not bound.
    #[tokio::test]
    async fn an_unknown_discovery_source_is_not_bound() {
        let mut row = entry_row("tenant_acme", "Acme", "person-a");
        row["source"] = serde_json::json!("mystery");
        let (svc, _dir, pg) = rpc_svc(&[row], MEMBER_BOUND).await;
        bind_rpc(&svc, bind_request("tenant_acme", ""))
            .await
            .unwrap_err();
        assert!(pg.rpc_calls("bind_identity").is_empty());
    }

    /// A failed call on a re-bind leaves nothing parked or running, and a stale
    /// confirmation cannot be used afterwards.
    #[tokio::test]
    async fn a_failed_rebind_call_clears_the_parked_launch_and_confirm_is_refused() {
        let (svc, _dir, pg) = rpc_svc(
            &[entry_row("tenant_acme", "Acme", "person-a")],
            MEMBER_BOUND,
        )
        .await;
        bind_rpc(&svc, bind_request("tenant_acme", ""))
            .await
            .unwrap();
        assert!(svc.first_sync.is_pending().await);
        pg.rpc("bind_identity", "500 Internal Server Error", "{}");
        bind_rpc(&svc, bind_request("tenant_acme", ""))
            .await
            .unwrap_err();
        assert!(!svc.first_sync.is_pending().await);
        assert!(svc
            .active
            .lock()
            .await
            .as_ref()
            .is_none_or(|a| a.cancel.is_none()));
        let err = CloudSyncServiceGrpc::confirm_first_sync(
            &svc,
            Request::new(ConfirmFirstSyncRequest::default()),
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
        let ns = registry_ns(&svc, &svc.default_db_id).await;
        assert!(!crate::sync_settings::get_sync_enabled(&ns).await.unwrap());
    }

    /// A consent flag left on an unbound database does not skip the prompt.
    #[tokio::test]
    async fn a_stale_consent_on_an_unbound_database_does_not_skip_the_prompt() {
        let (svc, _dir, _pg) = rpc_svc(
            &[entry_row("tenant_acme", "Acme", "person-a")],
            MEMBER_BOUND,
        )
        .await;
        let ns = registry_ns(&svc, &svc.default_db_id).await;
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        bind_rpc(&svc, bind_request("tenant_acme", ""))
            .await
            .unwrap();
        assert!(!crate::sync_settings::get_sync_enabled(&ns).await.unwrap());
        assert!(svc.first_sync.is_pending().await);
        svc.deactivate_locked().await;
    }

    /// Consent is per account: another account (or an unrecorded one) on the same
    /// workspace is asked again.
    #[tokio::test]
    async fn another_account_on_the_same_workspace_is_asked_again() {
        let (svc, _dir, _pg) = rpc_svc(
            &[entry_row("tenant_acme", "Acme", "person-a")],
            MEMBER_BOUND,
        )
        .await;
        let ns = registry_ns(&svc, &svc.default_db_id).await;
        bind_rpc(&svc, bind_request("tenant_acme", ""))
            .await
            .unwrap();
        CloudSyncServiceGrpc::confirm_first_sync(
            &svc,
            Request::new(ConfirmFirstSyncRequest::default()),
        )
        .await
        .unwrap();
        assert!(crate::sync_settings::get_sync_enabled(&ns).await.unwrap());

        // The same account again keeps its consent.
        bind_rpc(&svc, bind_request("tenant_acme", ""))
            .await
            .unwrap();
        assert!(crate::sync_settings::get_sync_enabled(&ns).await.unwrap());

        // A different account.
        svc.token_store
            .set(TokenEntry {
                access_token: crate::auth::fake_worker::jwt("uid-2", "bob@example.test"),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;
        bind_rpc(&svc, bind_request("tenant_acme", ""))
            .await
            .unwrap();
        assert!(!crate::sync_settings::get_sync_enabled(&ns).await.unwrap());
        assert!(svc.first_sync.is_pending().await);
        svc.deactivate_locked().await;

        // No recorded account at all (the state of a database whose binding was
        // forgotten while the settings node still names the workspace).
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        svc.sync_state.lock().await.clear_workspace_binding();
        bind_rpc(&svc, bind_request("tenant_acme", ""))
            .await
            .unwrap();
        assert!(!crate::sync_settings::get_sync_enabled(&ns).await.unwrap());
        svc.deactivate_locked().await;
    }

    /// A plain "Sign out" ends the session, not the binding: the same account signing
    /// in again to the same workspace on the same database keeps its first-sync
    /// consent, so the session starts with no confirmation. Another account after the
    /// sign-out, and an unbind, still ask.
    #[tokio::test]
    async fn a_plain_sign_out_and_sign_in_by_the_same_account_keeps_the_first_sync_consent() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let pg = postgrest_with(
            &[entry_row("tenant_acme", "Acme", "person-ws-1")],
            r#"{"outcome":"bound","person_node_id":"person-ws-1","status":"active","role":"member"}"#,
        )
        .await;
        let (svc, _dir, _pg) = svc_for_worker_with(&worker, "", pg).await;
        let ns = registry_ns(&svc, &svc.default_db_id).await;
        let asks = |svc: &CloudSyncSvc| {
            svc.status_rx.borrow().state == PbState::AwaitingFirstSyncConfirmation as i32
        };
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        assert!(svc.first_sync.is_pending().await, "the first bind asks");
        CloudSyncServiceGrpc::confirm_first_sync(
            &svc,
            Request::new(ConfirmFirstSyncRequest::default()),
        )
        .await
        .unwrap();

        for round in 0..2 {
            svc.do_sign_out().await;
            assert!(
                crate::sync_settings::get_sync_enabled(&ns).await.unwrap(),
                "round {round}: the sign-out keeps the consent"
            );
            legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
            assert!(
                crate::sync_settings::get_sync_enabled(&ns).await.unwrap(),
                "round {round}: the same account keeps its consent"
            );
            assert!(
                !svc.first_sync.is_pending().await,
                "round {round}: nothing to confirm"
            );
            assert!(!asks(&svc), "round {round}: no first-sync prompt");
        }

        // Another account after a plain sign-out is asked, and so is the first account
        // when it comes back after that one.
        for (sub, email) in [
            ("uid-2", "bob@example.test"),
            ("uid-1", "alice@example.test"),
        ] {
            svc.do_sign_out().await;
            worker.set_access_token(&crate::auth::fake_worker::jwt(sub, email));
            legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
            assert!(
                !crate::sync_settings::get_sync_enabled(&ns).await.unwrap(),
                "{sub}: another account than the last one is asked"
            );
            assert!(svc.first_sync.is_pending().await, "{sub}");
            assert!(asks(&svc), "{sub}");
            CloudSyncServiceGrpc::confirm_first_sync(
                &svc,
                Request::new(ConfirmFirstSyncRequest::default()),
            )
            .await
            .unwrap();
        }

        // "Sign out and unbind", then the same account: asked again.
        bind_rpc(&svc, bind_request("", "")).await.unwrap();
        svc.do_sign_out().await;
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();
        assert!(!crate::sync_settings::get_sync_enabled(&ns).await.unwrap());
        assert!(svc.first_sync.is_pending().await, "an unbind asks again");
        svc.deactivate_locked().await;
    }

    /// A confirmation cannot start a session that was cancelled, or one whose
    /// database is no longer bound to the parked workspace; sign-out drops it.
    #[tokio::test]
    async fn confirm_refuses_a_cancelled_session_an_unbound_database_and_after_sign_out() {
        // Cancelled session.
        let (svc, _dir, _pg) = rpc_svc(
            &[entry_row("tenant_acme", "Acme", "person-a")],
            MEMBER_BOUND,
        )
        .await;
        bind_rpc(&svc, bind_request("tenant_acme", ""))
            .await
            .unwrap();
        svc.session_registrar()
            .begin_local_only(svc.default_db_id.clone())
            .await;
        assert_eq!(
            CloudSyncServiceGrpc::confirm_first_sync(
                &svc,
                Request::new(ConfirmFirstSyncRequest::default())
            )
            .await
            .unwrap_err()
            .code(),
            tonic::Code::FailedPrecondition
        );
        let ns = registry_ns(&svc, &svc.default_db_id).await;
        assert!(!crate::sync_settings::get_sync_enabled(&ns).await.unwrap());

        // Database unbound behind the gate's back.
        let (svc, _dir, _pg) = rpc_svc(
            &[entry_row("tenant_acme", "Acme", "person-a")],
            MEMBER_BOUND,
        )
        .await;
        bind_rpc(&svc, bind_request("tenant_acme", ""))
            .await
            .unwrap();
        super::super::write_tenant_binding(&svc.manager, &svc.default_db_id, "", "", false)
            .await
            .unwrap();
        assert_eq!(
            CloudSyncServiceGrpc::confirm_first_sync(
                &svc,
                Request::new(ConfirmFirstSyncRequest::default())
            )
            .await
            .unwrap_err()
            .code(),
            tonic::Code::FailedPrecondition
        );
        svc.deactivate_locked().await;

        // Sign-out.
        let (svc, _dir, _pg) = rpc_svc(
            &[entry_row("tenant_acme", "Acme", "person-a")],
            MEMBER_BOUND,
        )
        .await;
        bind_rpc(&svc, bind_request("tenant_acme", ""))
            .await
            .unwrap();
        svc.do_sign_out().await;
        assert!(!svc.first_sync.is_pending().await);
        assert_eq!(
            CloudSyncServiceGrpc::confirm_first_sync(
                &svc,
                Request::new(ConfirmFirstSyncRequest::default())
            )
            .await
            .unwrap_err()
            .code(),
            tonic::Code::FailedPrecondition
        );
    }

    #[tokio::test]
    async fn bind_tenant_with_an_empty_schema_unbinds() {
        let (svc, _dir, _pg) = rpc_svc(
            &[entry_row("tenant_acme", "Acme", "person-ws-1")],
            MEMBER_BOUND,
        )
        .await;
        bind_rpc(&svc, bind_request("tenant_acme", ""))
            .await
            .unwrap();
        let resp = bind_rpc(&svc, bind_request("", ""))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(resp.outcome, BindOutcome::Unspecified as i32);
        let ns = registry_ns(&svc, &svc.default_db_id).await;
        assert!(crate::sync_settings::get_bound_tenant(&ns)
            .await
            .unwrap()
            .is_none());
        assert!(svc.sync_state.lock().await.bound_person_id().is_none());
        assert!(!svc.first_sync.is_pending().await);
        assert_eq!(
            crate::sync_settings::get_auth_status(&ns).await.unwrap(),
            crate::sync_settings::AUTH_LOCAL
        );
    }

    #[tokio::test]
    async fn bind_tenant_needs_a_session_and_a_person_that_matches_discovery() {
        let (svc, _dir, pg) = rpc_svc(
            &[entry_row("tenant_acme", "Acme", "person-ws-1")],
            MEMBER_BOUND,
        )
        .await;
        // A person other than discovery's is refused before bind_identity.
        let err = bind_rpc(&svc, bind_request("tenant_acme", "person-x"))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
        assert!(err.message().contains("does not match"), "{err}");
        assert!(pg.rpc_calls("bind_identity").is_empty());
        let ns = registry_ns(&svc, &svc.default_db_id).await;
        assert!(crate::sync_settings::get_bound_tenant(&ns)
            .await
            .unwrap()
            .is_none());

        // No session, no bind.
        svc.token_store.clear().await;
        let err = bind_rpc(&svc, bind_request("tenant_acme", ""))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
    }

    #[tokio::test]
    async fn the_owner_can_name_the_local_person_to_bind() {
        let (svc, _dir, pg) = rpc_svc(
            &[owner_row("tenant_acme", "Acme")],
            r#"{"outcome":"bound","status":"active","role":"owner"}"#,
        )
        .await;
        let ns = registry_ns(&svc, &svc.default_db_id).await;
        let local = super::super::bind::local_person(&ns)
            .await
            .unwrap()
            .unwrap();
        let resp = bind_rpc(&svc, bind_request("tenant_acme", &local.id))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(resp.person_node_id, local.id);
        let body = pg.rpc_calls("bind_identity")[0].json();
        assert_eq!(body["p_person"], local.id.as_str());
        assert!(body["p_person_fields"].is_object());
        svc.deactivate_locked().await;

        // A node that is not a local person is refused.
        let (svc, _dir, pg) = rpc_svc(
            &[owner_row("tenant_acme", "Acme")],
            r#"{"outcome":"bound","status":"active","role":"owner"}"#,
        )
        .await;
        let err = bind_rpc(&svc, bind_request("tenant_acme", "nope"))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
        assert!(pg.rpc_calls("bind_identity").is_empty());
    }

    #[tokio::test]
    async fn binding_refuses_a_malformed_workspace_name() {
        let (svc, _dir) = make_test_svc().await;
        for bad in ["public", "tenant_a b", "../x"] {
            let err = svc
                .bind_tenant(String::new(), bad.into(), "c".into())
                .await
                .expect_err("malformed");
            assert!(
                err.to_string().contains("not a valid workspace name"),
                "{bad}: {err}"
            );
        }
    }

    /// Two workspaces on one machine: two sign-ins through the same flow leave two
    /// independent keychain items, one per workspace.
    #[tokio::test]
    async fn two_workspaces_get_two_keychain_items() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, dir, _pg) = svc_for_worker(&worker, "").await;
        legacy_sign_in(&svc, &worker, "tenant_acme").await.unwrap();

        let second = svc
            .manager
            .create("Second".into(), Some(dir.path().join("second.db")))
            .await
            .unwrap();
        svc.activate(second.id.to_string()).await.unwrap();
        legacy_sign_in(&svc, &worker, "tenant_beta").await.unwrap();

        for schema in ["tenant_acme", "tenant_beta"] {
            assert!(
                crate::auth::session::load(&*svc.secrets.store_for(schema), &svc.config.user_id)
                    .is_some(),
                "item for {schema}"
            );
        }
        svc.deactivate_locked().await;
    }

    /// A rejected refresh (400/401/403/422) asks for a new sign-in and leaves the
    /// database usable as local: it is neither closed nor wiped.
    #[tokio::test]
    async fn a_rejected_refresh_asks_to_sign_in_again_and_the_database_stays_usable() {
        let worker = crate::auth::fake_worker::FakeWorker::start().await;
        let (svc, _dir) = svc_for_auth_at(&worker, "sync.test.invalid", "tenant_demo").await;
        let before = write_local_note(&svc.node_service, "written while signed in").await;
        assert_eq!(before, "written while signed in");

        for status in [
            "400 Bad Request",
            "401 Unauthorized",
            "403 Forbidden",
            "422 Unprocessable Entity",
        ] {
            worker.set_refresh_response(status, r#"{"error":"invalid_grant"}"#);
            let handles = svc.handles();
            handles
                .token_store
                .set(TokenEntry {
                    access_token: "old".into(),
                    refresh_token: Some("rt-dead".into()),
                    expires_at: Utc::now() + ChronoDuration::seconds(10),
                })
                .await;
            let outcome = handles
                .refresh_if_due(&svc.config.user_id)
                .await
                .expect("Supabase configured");
            assert!(
                matches!(outcome, Ok(RefreshOutcome::ReauthRequired)),
                "{status}: {outcome:?}"
            );
            // `TokenExpired`, not the service's initial `NeverAuthenticated`: the
            // refresh's own transition was kept.
            assert_eq!(
                *svc.auth_state_tx.borrow(),
                crate::auth::AuthState::ReauthRequired {
                    reason: crate::auth::ReauthReason::TokenExpired,
                },
                "{status}: sign in again"
            );
            // Local data is untouched and writable.
            let again = write_local_note(&svc.node_service, "still writable").await;
            assert_eq!(again, "still writable", "{status}");
        }
    }

    /// With no session and no network a database opens and works as local, and
    /// sign-in stays available.
    #[tokio::test]
    async fn a_signed_out_database_works_as_local_and_sign_in_is_available() {
        let (svc, dir) = make_test_svc().await;
        assert!(svc.token_store.current().await.is_none());
        assert_eq!(
            write_local_note(&svc.node_service, "offline").await,
            "offline"
        );

        // A second database opens and activates with no session either.
        let entry = svc
            .manager
            .create("Local".into(), Some(dir.path().join("offline.db")))
            .await
            .unwrap();
        let (synced, schema) = svc.activate(entry.id.to_string()).await.unwrap();
        assert!(
            !synced && schema.is_empty(),
            "local-only, no session needed"
        );

        // Sign-in is available (the environment is complete).
        assert!(svc.begin_signin().await.is_ok());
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
    /// file (the bind step writes through the session's own handle, not the
    /// boot one) — before the fix, `GetIdentity` always read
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
        // per-database sync-state file — what the bind step
        // does.
        let switched_state = svc.sync_state_of(&db_id).await.unwrap();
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

    /// A switched database has ONE live sync state: an unbind that runs while a session
    /// still holds the state must not be overwritten by that session's later save.
    #[tokio::test]
    async fn a_switched_databases_unbind_is_not_overwritten_by_the_sessions_late_save() {
        let (svc, dir) = make_test_svc().await;
        let entry = svc
            .manager
            .create("Ws".into(), Some(dir.path().join("ws.db")))
            .await
            .unwrap();
        let db_id = entry.id.to_string();

        let session = svc.sync_state_for(&db_id).await.unwrap();
        {
            let mut st = session.lock().await;
            st.set_bound_person_id("person-1", "uid-1");
            st.save().unwrap();
        }
        // Unbind: reaches the state through `sync_state_for`, as `unbind_locked` does.
        {
            let unbind = svc.sync_state_for(&db_id).await.unwrap();
            let mut st = unbind.lock().await;
            st.clear_bind_record();
            st.clear_workspace_binding();
            st.save().unwrap();
        }
        // The session's teardown saves its own handle afterwards.
        session.lock().await.save().unwrap();

        let on_disk = SyncStateManager::load(super::super::sync_state_path(
            &svc.state_root,
            &svc.config.user_id,
            &db_id,
        ))
        .unwrap();
        assert_eq!(
            on_disk.bound_person_id(),
            None,
            "the session's late save must not bring the unbound person back"
        );
        assert_eq!(svc.active_bound_person_id().await, None);
    }

    /// A database removed from the registry leaves no sync state behind: its cached state
    /// and its state files go on the next switch, and the active and boot databases stay.
    #[tokio::test]
    async fn a_removed_databases_sync_state_is_dropped_on_the_next_switch() {
        let (svc, dir) = make_test_svc().await;
        let gone = svc
            .manager
            .create("Gone".into(), Some(dir.path().join("gone.db")))
            .await
            .unwrap();
        let kept = svc
            .manager
            .create("Kept".into(), Some(dir.path().join("kept.db")))
            .await
            .unwrap();
        let (gone_id, kept_id) = (gone.id.to_string(), kept.id.to_string());
        let path_of =
            |id: &str| super::super::sync_state_path(&svc.state_root, &svc.config.user_id, id);
        for id in [&gone_id, &kept_id] {
            let st = svc.sync_state_for(id).await.unwrap();
            let mut st = st.lock().await;
            st.set_bound_person_id("person", "uid");
            st.save().unwrap();
        }
        let gone_live = svc.sync_state_for(&gone_id).await.unwrap();
        let kept_live = svc.sync_state_for(&kept_id).await.unwrap();
        assert!(path_of(&gone_id).exists() && path_of(&kept_id).exists());

        svc.manager.remove(&gone.id).await.unwrap();
        svc.activate(kept_id.clone()).await.unwrap();

        assert!(
            !path_of(&gone_id).exists(),
            "the removed database's state file is deleted"
        );
        assert!(
            path_of(&kept_id).exists(),
            "a registered database keeps its file"
        );
        assert!(
            Arc::ptr_eq(&kept_live, &svc.sync_state_for(&kept_id).await.unwrap()),
            "a registered database keeps its one live state"
        );
        assert!(
            !Arc::ptr_eq(
                &gone_live,
                &svc.states
                    .get(&gone_id, &dir.path().join("gone.db"))
                    .await
                    .unwrap()
            ),
            "the removed database's cached state is dropped"
        );
        assert!(
            svc.sync_state.lock().await.save().is_ok(),
            "the boot state is untouched"
        );
    }

    /// Switching databases while the first one's session runs ends exactly that session
    /// and nothing else: the outgoing cancel token fires, the new database becomes the
    /// active one, each database keeps its own live state (what the first recorded is not
    /// in the second, on disk or in memory), and switching back resumes on the same state.
    #[tokio::test]
    async fn switching_databases_mid_session_keeps_each_database_its_own_state() {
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
        let (a_id, b_id) = (a.id.to_string(), b.id.to_string());
        svc.bind_tenant(a_id.clone(), "tenant_a".into(), "c-a".into())
            .await
            .unwrap();
        svc.bind_tenant(b_id.clone(), "tenant_b".into(), "c-b".into())
            .await
            .unwrap();

        // Back to A: its session is the running one.
        svc.activate(a_id.clone()).await.unwrap();
        let a_cancel = svc
            .active
            .lock()
            .await
            .as_ref()
            .and_then(|s| s.cancel.clone())
            .expect("A runs a session");
        assert!(!a_cancel.is_cancelled());
        let a_state = svc.sync_state_for(&a_id).await.unwrap();
        {
            let mut st = a_state.lock().await;
            st.set_bound_person_id("person-a", "uid-a");
            st.advance_live_cursor(42);
            st.save().unwrap();
        }

        // Switch to B while A's session is live.
        let (synced, schema) = svc.activate(b_id.clone()).await.unwrap();
        assert!(synced);
        assert_eq!(schema, "tenant_b");
        assert!(a_cancel.is_cancelled(), "A's session ends on the switch");
        {
            let active = svc.active.lock().await;
            let active = active.as_ref().expect("B is active");
            assert_eq!(active.db_id, b_id);
            assert!(!active.cancel.as_ref().unwrap().is_cancelled());
        }
        let b_state = svc.sync_state_for(&b_id).await.unwrap();
        assert!(!Arc::ptr_eq(&a_state, &b_state));
        assert_eq!(b_state.lock().await.bound_person_id(), None);
        assert_ne!(b_state.lock().await.last_sync_cursor(), Some(42));
        let a_on_disk = SyncStateManager::load(super::super::sync_state_path(
            &svc.state_root,
            &svc.config.user_id,
            &a_id,
        ))
        .unwrap();
        assert_eq!(a_on_disk.bound_person_id(), Some("person-a"));
        assert_eq!(a_on_disk.last_sync_cursor(), Some(42));
        let a_ns = svc
            .manager
            .get_or_open(&a.id)
            .await
            .unwrap()
            .node_service_grpc
            .node_service();
        assert_eq!(
            crate::sync_settings::get_auth_status(&a_ns).await.unwrap(),
            crate::sync_settings::AUTH_LOCAL,
            "the switched-away database leaves the connected state"
        );

        // Back to A: a fresh session on the same live state.
        svc.activate(a_id.clone()).await.unwrap();
        assert!(Arc::ptr_eq(
            &a_state,
            &svc.sync_state_for(&a_id).await.unwrap()
        ));
        assert_eq!(a_state.lock().await.last_sync_cursor(), Some(42));
        svc.deactivate_locked().await;
    }

    /// Removing the registry entry of the database a session is running on must not pull
    /// its live state out from under that session.
    #[tokio::test]
    async fn the_active_databases_state_survives_a_prune() {
        let (svc, dir) = make_test_svc().await;
        let entry = svc
            .manager
            .create("Ws".into(), Some(dir.path().join("ws.db")))
            .await
            .unwrap();
        let id = entry.id.to_string();
        svc.activate(id.clone()).await.unwrap();
        let live = svc.sync_state_for(&id).await.unwrap();
        live.lock().await.save().unwrap();

        svc.manager.remove(&entry.id).await.unwrap();
        svc.prune_removed_database_state().await;

        assert!(Arc::ptr_eq(
            &live,
            &svc.states
                .get(&id, &dir.path().join("ws.db"))
                .await
                .unwrap()
        ));
        assert!(super::super::sync_state_path(&svc.state_root, &svc.config.user_id, &id).exists());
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

    /// The daemon starts at login with the app closed: the boot path resumes the
    /// saved session the way `main.rs` does, before the gRPC server is bound, and
    /// the orchestrator publishes the signed-in email while nothing is subscribed to
    /// the status stream. When the app opens afterwards, its status stream and
    /// `GetIdentity` both carry that email.
    #[tokio::test]
    async fn the_email_of_a_session_resumed_before_the_app_opens_reaches_the_app() {
        use tokio_stream::StreamExt;

        let auth = crate::auth::fake_worker::FakeWorker::start().await;
        let jwt = crate::auth::fake_worker::jwt("uid-alice", "alice@example.test");
        auth.set_refresh_response(
            "200 OK",
            &serde_json::json!({
                "access_token": jwt,
                "refresh_token": "rt-rotated",
                "expires_in": 3600,
            })
            .to_string(),
        );
        let (svc, _dir) = svc_for_auth_at(&auth, "http://127.0.0.1:1", "tenant_demo").await;
        crate::sync_settings::set_sync_enabled(&svc.node_service, true)
            .await
            .unwrap();
        let store = svc.secrets.store_for(&svc.config.schema);
        crate::auth::session::save(&*store, &svc.config.user_id, "rt-saved").unwrap();
        // The first status the resumed session publishes comes after it has published
        // the email. Watched on the status channel, so nothing subscribes to the email.
        let mut status = svc.status_rx.clone();
        status.borrow_and_update();

        resume_saved_session_at_boot(&svc).await;
        tokio::time::timeout(std::time::Duration::from_secs(10), status.changed())
            .await
            .expect("the resumed session publishes its status")
            .unwrap();
        assert_eq!(
            svc.token_store.current().await.unwrap().access_token,
            jwt,
            "precondition: the resume refreshed into the signed-in token"
        );

        // The app opens.
        let mut stream = svc
            .watch_sync_status(Request::new(WatchSyncStatusRequest {}))
            .await
            .unwrap()
            .into_inner();
        let ev = stream.next().await.unwrap().unwrap();
        assert_eq!(ev.user_email, "alice@example.test", "{ev:?}");
        assert_eq!(
            ev.workspace, "tenant_demo",
            "the resumed session reports the workspace it is on: {ev:?}"
        );
        let identity = svc
            .get_identity(Request::new(GetIdentityRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(identity.email, "alice@example.test");
        drop(stream);
        svc.deactivate_locked().await;
    }

    /// A session resumed at boot holds no access token until its first refresh, so nothing
    /// can be restored when it starts; once the refresh lands, the session takes back the
    /// signed-in person a sign-out cleared, for the account the database is bound for.
    #[tokio::test]
    async fn a_resumed_session_takes_its_person_back_after_the_first_refresh() {
        let auth = crate::auth::fake_worker::FakeWorker::start().await;
        let jwt = crate::auth::fake_worker::jwt("uid-alice", "alice@example.test");
        auth.set_refresh_response(
            "200 OK",
            &serde_json::json!({
                "access_token": jwt,
                "refresh_token": "rt-rotated",
                "expires_in": 3600,
            })
            .to_string(),
        );
        let (svc, _dir) = svc_for_auth_at(&auth, "http://127.0.0.1:1", "tenant_demo").await;
        crate::sync_settings::set_sync_enabled(&svc.node_service, true)
            .await
            .unwrap();
        {
            let mut st = svc.sync_state.lock().await;
            st.set_bound_person_id("person-alice", "uid-alice");
            st.clear_bound_person_id();
        }
        let store = svc.secrets.store_for(&svc.config.schema);
        crate::auth::session::save(&*store, &svc.config.user_id, "rt-saved").unwrap();

        resume_saved_session_at_boot(&svc).await;
        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            while svc.sync_state.lock().await.bound_person_id().is_none() {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the resumed session took its person back after the refresh");
        assert_eq!(
            svc.sync_state.lock().await.bound_person_id(),
            Some("person-alice")
        );
        svc.deactivate_locked().await;
    }

    /// Resume the session saved in `svc`'s keychain item the way `main.rs` does at
    /// daemon start: seed the saved refresh token, register the session and start it.
    async fn resume_saved_session_at_boot(svc: &CloudSyncSvc) {
        let store = svc.secrets.store_for(&svc.config.schema);
        let saved = crate::auth::session::load(&*store, &svc.config.user_id).expect("saved");
        let handles = svc.handles();
        super::super::seed_resumed_session(&handles, saved).await;
        start_session(svc, handles).await;
    }

    /// Register a session on `svc`'s boot database and start it on whatever the token
    /// store holds (its first sync already confirmed).
    async fn start_session(svc: &CloudSyncSvc, handles: super::super::OrchestratorHandles) {
        let child = svc
            .session_registrar()
            .begin(svc.default_db_id.clone(), svc.config.schema.clone())
            .await;
        let started = svc
            .first_sync_gate()
            .start_or_await(super::super::Launch {
                handles,
                node_service: svc.node_service.clone(),
                config: svc.config.clone(),
                child,
                user_email: String::new(),
            })
            .await;
        assert_eq!(started, super::super::first_sync::Started::Running);
    }

    /// A session whose workspace is recorded as removed drops the people lists cached from it
    /// as soon as it sees that, without anyone asking for them.
    #[tokio::test]
    async fn a_session_that_finds_its_workspace_removed_drops_the_cached_people_lists() {
        use nodespace_sync::state::WorkspaceTerminal;
        let auth = crate::auth::fake_worker::FakeWorker::start().await;
        let jwt = crate::auth::fake_worker::jwt("uid-alice", "alice@example.test");
        let (svc, _dir) = svc_for_auth_at(&auth, "http://127.0.0.1:1", "tenant_demo").await;
        crate::sync_settings::set_sync_enabled(&svc.node_service, true)
            .await
            .unwrap();
        svc.token_store
            .set(TokenEntry {
                access_token: jwt,
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::seconds(600),
            })
            .await;
        let db = svc.default_db_id.clone();
        let mut removed = SyncStateManager::load(super::super::sync_state_path(
            &svc.state_root,
            &svc.config.user_id,
            &db,
        ))
        .unwrap();
        removed.set_workspace_terminal(WorkspaceTerminal::Removed);
        removed.save().unwrap();
        membership_read_cache::record_people(
            &svc.state_root,
            "uid-alice",
            &db,
            "tenant_demo",
            "uid-alice",
            vec![],
            Utc::now(),
        )
        .unwrap();
        let cache = membership_read_cache::cache_path(&svc.state_root, "uid-alice", &db).unwrap();
        assert!(cache.exists());
        start_session(
            &svc,
            svc.handles_for(Arc::new(Mutex::new(removed)), svc.config.schema.clone()),
        )
        .await;
        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            while cache.exists() {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the session dropped the cached lists of the removed workspace");
    }

    /// A status a live session publishes (the catch-up, the socket's progress).
    fn is_live_session_status(ev: &SyncStatusEvent) -> bool {
        [PbState::Syncing, PbState::Connecting, PbState::Connected]
            .iter()
            .any(|s| *s as i32 == ev.state)
    }

    /// A session against a workspace that has not been upgraded for this version of Sync
    /// (a lower level, or no such function) does not start: the pill says so, and nothing
    /// is synced until the next recheck finds the workspace upgraded.
    #[tokio::test]
    async fn a_session_against_a_workspace_that_is_not_upgraded_parks_with_a_message() {
        for (status, body) in [
            ("200 OK", "2"),
            ("200 OK", "1"),
            ("200 OK", "0"),
            ("404 Not Found", r#"{"code":"PGRST202"}"#),
        ] {
            let auth = crate::auth::fake_worker::FakeWorker::start().await;
            let jwt = crate::auth::fake_worker::jwt("uid-alice", "alice@example.test");
            auth.set_typed_wire_level(status, body);
            let (svc, _dir) = svc_for_auth_at(&auth, "http://127.0.0.1:1", "tenant_demo").await;
            crate::sync_settings::set_sync_enabled(&svc.node_service, true)
                .await
                .unwrap();
            svc.token_store
                .set(TokenEntry {
                    access_token: jwt,
                    refresh_token: Some("rt-live".into()),
                    expires_at: Utc::now() + ChronoDuration::seconds(600),
                })
                .await;
            let mut status_rx = svc.status_rx.clone();
            status_rx.borrow_and_update();

            start_session(&svc, svc.handles()).await;
            let parked = wait_for_status(&mut status_rx, "the session parks", 15, |ev| {
                ev.state == PbState::Error as i32
                    && ev
                        .detail
                        .contains("has not been upgraded for this version of Sync")
            })
            .await;
            assert_eq!(
                parked.user_email, "alice@example.test",
                "{body}: {parked:?}"
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
            assert!(
                !is_live_session_status(&status_rx.borrow()),
                "{body}: the session did not go live: {:?}",
                *status_rx.borrow()
            );
        }
    }

    /// The daemon resumes a saved session at login before the network is up, so the
    /// first refresh fails transiently. The session waits for a token instead of
    /// starting on the seeded entry, which has no access token and so no email: once
    /// a retry succeeds, the session's statuses, the status stream and `GetIdentity`
    /// all carry the signed-in email.
    #[tokio::test]
    async fn a_resumed_session_whose_first_refresh_fails_transiently_reports_its_email() {
        use tokio_stream::StreamExt;

        let auth = crate::auth::fake_worker::FakeWorker::start().await;
        let jwt = crate::auth::fake_worker::jwt("uid-alice", "alice@example.test");
        auth.set_refresh_response("503 Service Unavailable", "{}");
        let (svc, _dir) = svc_for_auth_at(&auth, "http://127.0.0.1:1", "tenant_demo").await;
        crate::sync_settings::set_sync_enabled(&svc.node_service, true)
            .await
            .unwrap();
        let store = svc.secrets.store_for(&svc.config.schema);
        crate::auth::session::save(&*store, &svc.config.user_id, "rt-saved").unwrap();
        let mut status = svc.status_rx.clone();
        status.borrow_and_update();

        resume_saved_session_at_boot(&svc).await;
        // The first attempt is answered 503; the network is up for every later one.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while auth.refresh_requests().is_empty() {
            assert!(
                std::time::Instant::now() < deadline,
                "the resume tries to refresh"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        auth.set_refresh_response(
            "200 OK",
            &serde_json::json!({
                "access_token": jwt,
                "refresh_token": "rt-rotated",
                "expires_in": 3600,
            })
            .to_string(),
        );

        let live = tokio::time::timeout(std::time::Duration::from_secs(15), async {
            loop {
                status.changed().await.unwrap();
                let ev = status.borrow_and_update().clone();
                if is_live_session_status(&ev) {
                    return ev;
                }
            }
        })
        .await
        .expect("the session starts once the refresh succeeds");
        assert_eq!(live.user_email, "alice@example.test", "{live:?}");
        assert!(
            auth.refresh_requests().len() >= 2,
            "the refresh was retried before the session started"
        );
        assert_eq!(
            svc.token_store.current().await.unwrap().access_token,
            jwt,
            "the session runs on the refreshed token"
        );

        let mut stream = svc
            .watch_sync_status(Request::new(WatchSyncStatusRequest {}))
            .await
            .unwrap()
            .into_inner();
        let ev = stream.next().await.unwrap().unwrap();
        assert_eq!(ev.user_email, "alice@example.test", "{ev:?}");
        let identity = svc
            .get_identity(Request::new(GetIdentityRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(identity.email, "alice@example.test");
        drop(stream);
        svc.deactivate_locked().await;
    }

    /// While the refresh of a resumed session keeps failing transiently, the session
    /// does not start. It retries on the refresh gate's backoff and keeps the saved
    /// session, in memory and in the keychain: an outage says nothing about the token.
    #[tokio::test]
    async fn a_resumed_session_keeps_its_saved_token_and_retries_while_the_refresh_fails() {
        let auth = crate::auth::fake_worker::FakeWorker::start().await;
        auth.set_refresh_response("503 Service Unavailable", "{}");
        let (svc, _dir) = svc_for_auth_at(&auth, "http://127.0.0.1:1", "tenant_demo").await;
        crate::sync_settings::set_sync_enabled(&svc.node_service, true)
            .await
            .unwrap();
        let store = svc.secrets.store_for(&svc.config.schema);
        crate::auth::session::save(&*store, &svc.config.user_id, "rt-saved").unwrap();
        let status = svc.status_rx.clone();

        resume_saved_session_at_boot(&svc).await;
        // The gate waits 2s after a first transient failure, 4s after a second.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while auth.refresh_requests().len() < 2 {
            assert!(
                std::time::Instant::now() < deadline,
                "the refresh is retried while the session waits; requests: {}, status: {:?}",
                auth.refresh_requests().len(),
                *status.borrow()
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }

        assert!(
            !is_live_session_status(&status.borrow()),
            "no session starts without a token: {:?}",
            *status.borrow()
        );
        assert!(
            auth.refresh_requests()
                .iter()
                .all(|r| r["refresh_token"] == "rt-saved"),
            "every retry redeems the saved token"
        );
        let entry = svc
            .token_store
            .current()
            .await
            .expect("the saved session stays in memory");
        assert_eq!(entry.refresh_token.as_deref(), Some("rt-saved"));
        assert_eq!(
            crate::auth::session::load(&*store, &svc.config.user_id)
                .expect("the saved session stays in the keychain")
                .refresh_token,
            "rt-saved"
        );
        svc.deactivate_locked().await;
    }

    /// Supabase Auth rejects the refresh token while the session is live (revoked on the
    /// server, reuse detected, the account disabled). The session ends the way a
    /// rejection at its start ends it: the dead sign-in is dropped from the keychain and
    /// from memory, the email is cleared, and the status asks the person to sign in again.
    #[tokio::test]
    async fn a_refresh_token_rejected_during_a_live_session_ends_it_and_asks_to_sign_in_again() {
        let auth = crate::auth::fake_worker::FakeWorker::start().await;
        let jwt = crate::auth::fake_worker::jwt("uid-alice", "alice@example.test");
        // Supabase Auth is down when the session starts; the token still authenticates,
        // so the session starts on it and the in-session refresh renews it later.
        auth.set_refresh_response("503 Service Unavailable", "{}");
        let (svc, _dir) = svc_for_auth_at(&auth, "http://127.0.0.1:1", "tenant_demo").await;
        crate::sync_settings::set_sync_enabled(&svc.node_service, true)
            .await
            .unwrap();
        let store = svc.secrets.store_for(&svc.config.schema);
        crate::auth::session::save(&*store, &svc.config.user_id, "rt-live").unwrap();
        svc.token_store
            .set(TokenEntry {
                access_token: jwt,
                refresh_token: Some("rt-live".into()),
                expires_at: Utc::now() + ChronoDuration::seconds(60),
            })
            .await;
        let mut status = svc.status_rx.clone();
        status.borrow_and_update();

        start_session(&svc, svc.handles()).await;
        let live = tokio::time::timeout(std::time::Duration::from_secs(15), async {
            loop {
                status.changed().await.unwrap();
                let ev = status.borrow_and_update().clone();
                if is_live_session_status(&ev) {
                    return ev;
                }
            }
        })
        .await
        .expect("the session starts on the token that still authenticates");
        assert_eq!(live.user_email, "alice@example.test", "{live:?}");

        // The refresh token is revoked on the server.
        auth.set_refresh_response("400 Bad Request", r#"{"error":"invalid_grant"}"#);
        super::super::orchestrator::skip_to_the_in_session_refresh().await;

        let expired = tokio::time::timeout(std::time::Duration::from_secs(15), async {
            loop {
                let ev = status.borrow_and_update().clone();
                if ev.reason == PbReason::SessionExpired as i32 {
                    return ev;
                }
                status.changed().await.unwrap();
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "a rejected refresh asks the person to sign in again; status: {:?}, refresh requests: {}",
                *status.borrow(),
                auth.refresh_requests().len()
            )
        });
        assert_eq!(expired.state, PbState::AuthRequired as i32, "{expired:?}");
        assert_eq!(expired.user_email, "", "{expired:?}");
        assert!(
            auth.refresh_requests()
                .iter()
                .any(|r| r["refresh_token"] == "rt-live"),
            "the live session redeemed its refresh token"
        );
        assert!(
            svc.token_store.current().await.is_none(),
            "the dead token is gone from memory"
        );
        assert!(
            crate::auth::session::load(&*store, &svc.config.user_id).is_none(),
            "the dead sign-in is dropped from the keychain"
        );
        assert_eq!(svc.user_email_rx.borrow().as_str(), "");

        // It keeps asking while the loop waits for the sign-in.
        for wake in 0..8 {
            sit_out_one_loop_wait().await;
            let now = svc.status_rx.borrow().clone();
            assert_eq!(
                (now.state, now.reason),
                (
                    PbState::AuthRequired as i32,
                    PbReason::SessionExpired as i32
                ),
                "wait {wake}: still asks to sign in again: {now:?}"
            );
        }
        svc.deactivate_locked().await;
    }

    /// `TriggerSync` refreshes the live session's token, and Supabase Auth rejects the
    /// refresh token: the refresh empties the token store outside the session. The
    /// session ends at once the way an in-session rejection ends it (the dead sign-in
    /// dropped, the email cleared, "Sign in again"), instead of running on with its old
    /// email and live status until its own refresh time, and then on with no way to
    /// renew its token.
    #[tokio::test]
    async fn a_refresh_token_rejected_by_trigger_sync_ends_the_live_session() {
        let auth = crate::auth::fake_worker::FakeWorker::start().await;
        let jwt = crate::auth::fake_worker::jwt("uid-alice", "alice@example.test");
        // Supabase Auth is down when the session starts; the token still authenticates,
        // so the session starts on it, and its own refresh waits half a minute.
        auth.set_refresh_response("503 Service Unavailable", "{}");
        let (svc, _dir) = svc_for_auth_at(&auth, "http://127.0.0.1:1", "tenant_demo").await;
        crate::sync_settings::set_sync_enabled(&svc.node_service, true)
            .await
            .unwrap();
        let store = svc.secrets.store_for(&svc.config.schema);
        crate::auth::session::save(&*store, &svc.config.user_id, "rt-live").unwrap();
        svc.token_store
            .set(TokenEntry {
                access_token: jwt,
                refresh_token: Some("rt-live".into()),
                expires_at: Utc::now() + ChronoDuration::seconds(60),
            })
            .await;
        let mut status = svc.status_rx.clone();
        status.borrow_and_update();

        start_session(&svc, svc.handles()).await;
        let live = wait_for_status(&mut status, "the session starts", 15, |ev| {
            is_live_session_status(ev) && !ev.user_email.is_empty()
        })
        .await;
        assert_eq!(live.user_email, "alice@example.test", "{live:?}");

        // The refresh token is revoked on the server, and the app asks for a sync. The
        // failed refresh at the session start holds the gate for two seconds.
        auth.set_refresh_response("400 Bad Request", r#"{"error":"invalid_grant"}"#);
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            match svc.trigger_sync(Request::new(TriggerSyncRequest {})).await {
                Err(e) if e.code() == tonic::Code::Unauthenticated => break,
                Err(e)
                    if e.code() == tonic::Code::Unavailable
                        && std::time::Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                other => panic!("TriggerSync reaches Supabase Auth: {other:?}"),
            }
        }
        assert!(svc.token_store.current().await.is_none());

        let expired = wait_for_status(
            &mut status,
            "the session ends as expired at once",
            10,
            |ev| ev.reason == PbReason::SessionExpired as i32,
        )
        .await;
        assert_eq!(expired.state, PbState::AuthRequired as i32, "{expired:?}");
        assert_eq!(expired.user_email, "", "{expired:?}");
        assert_eq!(svc.user_email_rx.borrow().as_str(), "");
        assert!(
            crate::auth::session::load(&*store, &svc.config.user_id).is_none(),
            "the dead sign-in is dropped from the keychain"
        );
        svc.deactivate_locked().await;
    }

    /// A sign-out empties the token store of a live session too, and the in-session
    /// refresh stops the live service when it sees that. The session still ends signed
    /// out, never read as an expired sign-in: the sign-out cancels it under the
    /// transition lock the expiry has to take.
    #[tokio::test]
    async fn a_sign_out_during_a_live_session_is_not_read_as_an_expired_sign_in() {
        let auth = crate::auth::fake_worker::FakeWorker::start().await;
        let jwt = crate::auth::fake_worker::jwt("uid-alice", "alice@example.test");
        let (svc, _dir) = svc_for_auth_at(&auth, "http://127.0.0.1:1", "tenant_demo").await;
        crate::sync_settings::set_sync_enabled(&svc.node_service, true)
            .await
            .unwrap();
        let store = svc.secrets.store_for(&svc.config.schema);
        crate::auth::session::save(&*store, &svc.config.user_id, "rt-live").unwrap();
        svc.token_store
            .set(TokenEntry {
                access_token: jwt,
                refresh_token: Some("rt-live".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;
        let mut status = svc.status_rx.clone();
        status.borrow_and_update();
        start_session(&svc, svc.handles()).await;
        wait_for_status(&mut status, "the session starts", 15, |ev| {
            is_live_session_status(ev) && !ev.user_email.is_empty()
        })
        .await;

        svc.do_sign_out().await;

        for wake in 0..3 {
            sit_out_one_loop_wait().await;
            let now = svc.status_rx.borrow().clone();
            assert_eq!(
                (now.state, now.reason, now.detail.as_str()),
                (
                    PbState::AuthRequired as i32,
                    PbReason::Unspecified as i32,
                    "signed out"
                ),
                "wait {wake}: signed out, not asked to sign in again: {now:?}"
            );
            assert_eq!(svc.user_email_rx.borrow().as_str(), "");
        }
        assert!(auth.refresh_requests().is_empty(), "nothing was refreshed");
    }

    /// The first status on `status` that `pred` accepts, waiting up to `secs`.
    async fn wait_for_status(
        status: &mut tokio::sync::watch::Receiver<SyncStatusEvent>,
        what: &str,
        secs: u64,
        pred: impl Fn(&SyncStatusEvent) -> bool,
    ) -> SyncStatusEvent {
        let found = tokio::time::timeout(Duration::from_secs(secs), async {
            loop {
                let ev = status.borrow_and_update().clone();
                if pred(&ev) {
                    return ev;
                }
                if status.changed().await.is_err() {
                    return ev;
                }
            }
        })
        .await;
        match found {
            Ok(ev) if pred(&ev) => ev,
            _ => panic!("{what}; status: {:?}", *status.borrow()),
        }
    }

    /// Move tokio's clock past one wait of the orchestrator loop (the backoff after an
    /// expiry, or a Step 1 wake, both at most the 60s cap), then let the loop run. Only
    /// in-memory work runs while the clock is paused, so no HTTP timeout fires early.
    /// Needs a current-thread runtime.
    async fn sit_out_one_loop_wait() {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(61)).await;
        tokio::time::resume();
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
    }

    /// Wait until the session that reports on `status` has ended: its loop has returned
    /// and dropped the sender.
    async fn wait_for_the_session_to_end(
        status: &mut tokio::sync::watch::Receiver<SyncStatusEvent>,
    ) {
        tokio::time::timeout(Duration::from_secs(15), async {
            while status.changed().await.is_ok() {}
        })
        .await
        .expect("the cancelled session ends");
    }

    /// A saved sign-in that Supabase Auth rejects at start asks the person to sign in
    /// again, and keeps asking while the loop waits for the sign-in: its wakes report
    /// nothing new, so "Sign in again" does not turn into a plain signed-out view.
    #[tokio::test]
    async fn a_rejected_saved_sign_in_keeps_asking_to_sign_in_again_while_the_loop_waits() {
        let auth = crate::auth::fake_worker::FakeWorker::start().await;
        auth.set_refresh_response("400 Bad Request", r#"{"error":"invalid_grant"}"#);
        let (svc, _dir) = svc_for_auth_at(&auth, "http://127.0.0.1:1", "tenant_demo").await;
        crate::sync_settings::set_sync_enabled(&svc.node_service, true)
            .await
            .unwrap();
        let store = svc.secrets.store_for(&svc.config.schema);
        crate::auth::session::save(&*store, &svc.config.user_id, "rt-dead").unwrap();
        let mut status = svc.status_rx.clone();
        status.borrow_and_update();

        resume_saved_session_at_boot(&svc).await;
        let expired = wait_for_status(
            &mut status,
            "the rejection asks to sign in again",
            10,
            |ev| ev.reason == PbReason::SessionExpired as i32,
        )
        .await;
        assert_eq!(expired.state, PbState::AuthRequired as i32, "{expired:?}");
        assert!(
            crate::auth::session::load(&*store, &svc.config.user_id).is_none(),
            "the dead sign-in is dropped from the keychain"
        );

        // The backoff after the expiry, then the wait's wakes up to the backoff cap.
        for wake in 0..8 {
            sit_out_one_loop_wait().await;
            let now = svc.status_rx.borrow().clone();
            assert_eq!(
                (now.state, now.reason),
                (
                    PbState::AuthRequired as i32,
                    PbReason::SessionExpired as i32
                ),
                "wait {wake}: still asks to sign in again: {now:?}"
            );
        }
        let mut stream = svc
            .watch_sync_status(Request::new(WatchSyncStatusRequest {}))
            .await
            .unwrap()
            .into_inner();
        let ev = stream.next().await.unwrap().unwrap();
        assert_eq!(ev.reason, PbReason::SessionExpired as i32, "{ev:?}");
        assert_eq!(ev.user_email, "", "{ev:?}");
        drop(stream);
        svc.deactivate_locked().await;
    }

    /// A sign-in that fails while the loop waits after an expiry keeps its message: the
    /// loop's wakes do not put a signed-out status over it.
    #[tokio::test]
    async fn a_sign_in_that_fails_after_an_expiry_keeps_its_message_while_the_loop_waits() {
        let auth = crate::auth::fake_worker::FakeWorker::start().await;
        auth.set_refresh_response("400 Bad Request", r#"{"error":"invalid_grant"}"#);
        let (svc, _dir) = svc_for_auth_at(&auth, "http://127.0.0.1:1", "tenant_demo").await;
        crate::sync_settings::set_sync_enabled(&svc.node_service, true)
            .await
            .unwrap();
        let store = svc.secrets.store_for(&svc.config.schema);
        crate::auth::session::save(&*store, &svc.config.user_id, "rt-dead").unwrap();
        let mut status = svc.status_rx.clone();
        status.borrow_and_update();
        resume_saved_session_at_boot(&svc).await;
        wait_for_status(
            &mut status,
            "the rejection asks to sign in again",
            10,
            |ev| ev.reason == PbReason::SessionExpired as i32,
        )
        .await;

        // The person signs in again, and the browser cannot be opened.
        svc.start_signin("attempt-1".into(), String::new(), |_| {
            Err(anyhow!("the browser could not be opened"))
        })
        .await
        .unwrap();
        wait_for_status(&mut status, "the failed sign-in is reported", 10, |ev| {
            ev.reason == PbReason::SignInFailed as i32
        })
        .await;

        for wake in 0..8 {
            sit_out_one_loop_wait().await;
            let now = svc.status_rx.borrow().clone();
            assert_eq!(
                (now.state, now.reason),
                (PbState::Error as i32, PbReason::SignInFailed as i32),
                "wait {wake}: the failure stays on screen: {now:?}"
            );
        }
        svc.deactivate_locked().await;
    }

    /// A refresh rejected outside the loop (here `TriggerSync`) empties the token store
    /// without ending the session as expired. When the loop then finds no token, nobody
    /// is signed in, and the status stream stops stamping the old address.
    #[tokio::test]
    async fn the_loop_clears_the_email_when_it_finds_the_token_store_empty() {
        let auth = crate::auth::fake_worker::FakeWorker::start().await;
        let (svc, _dir) = svc_for_auth_at(&auth, "http://127.0.0.1:1", "tenant_demo").await;
        crate::sync_settings::set_sync_enabled(&svc.node_service, true)
            .await
            .unwrap();
        // The session that ran had published its address.
        let _ = svc.user_email_tx.send("alice@example.test".into());
        let _ = svc.workspace_tx.send("tenant_demo".into());
        svc.token_store
            .set(TokenEntry {
                access_token: crate::auth::fake_worker::jwt("uid-alice", "alice@example.test"),
                refresh_token: Some("rt-dead".into()),
                expires_at: Utc::now() + ChronoDuration::seconds(60),
            })
            .await;
        auth.set_refresh_response("400 Bad Request", r#"{"error":"invalid_grant"}"#);
        let err = svc
            .trigger_sync(Request::new(TriggerSyncRequest {}))
            .await
            .expect_err("the refresh is rejected");
        assert_eq!(err.code(), tonic::Code::Unauthenticated, "{err:?}");
        assert!(
            svc.token_store.current().await.is_none(),
            "precondition: the rejected refresh emptied the token store"
        );
        let mut status = svc.status_rx.clone();
        status.borrow_and_update();

        start_session(&svc, svc.handles()).await;
        wait_for_status(&mut status, "the loop waits for a sign-in", 10, |ev| {
            ev.state == PbState::AuthRequired as i32
        })
        .await;
        assert_eq!(svc.user_email_rx.borrow().as_str(), "");
        let mut stream = svc
            .watch_sync_status(Request::new(WatchSyncStatusRequest {}))
            .await
            .unwrap()
            .into_inner();
        let ev = stream.next().await.unwrap().unwrap();
        assert_eq!(ev.user_email, "", "{ev:?}");
        assert_eq!(
            ev.workspace, "",
            "the old workspace is not stamped on later events: {ev:?}"
        );
        drop(stream);
        svc.deactivate_locked().await;
    }

    /// A Supabase stand-in that answers every request `404` at once, except a request
    /// whose first line contains `held` (an RPC a starting session makes right before it
    /// publishes its address), which it holds until [`HeldRequest::release`] is
    /// cancelled.
    struct HeldRequest {
        url: String,
        arrived: Arc<tokio::sync::Notify>,
        release: CancellationToken,
        task: tokio::task::JoinHandle<()>,
    }

    impl Drop for HeldRequest {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    impl HeldRequest {
        async fn start(held: &'static str) -> Self {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
            let arrived = Arc::new(tokio::sync::Notify::new());
            let release = CancellationToken::new();
            let (on_arrival, released) = (arrived.clone(), release.clone());
            let task = tokio::spawn(async move {
                while let Ok((mut sock, _)) = listener.accept().await {
                    let (on_arrival, released) = (on_arrival.clone(), released.clone());
                    tokio::spawn(async move {
                        let mut buf = Vec::new();
                        let mut chunk = [0u8; 2048];
                        while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
                            match sock.read(&mut chunk).await {
                                Ok(0) | Err(_) => return,
                                Ok(n) => buf.extend_from_slice(&chunk[..n]),
                            }
                        }
                        let head = String::from_utf8_lossy(&buf);
                        if head.lines().next().unwrap_or("").contains(held) {
                            on_arrival.notify_one();
                            released.cancelled().await;
                        }
                        let _ = sock
                            .write_all(
                                b"HTTP/1.1 404 Not Found\r\nContent-Type: application/json\r\n\
                                  Content-Length: 2\r\nConnection: close\r\n\r\n{}",
                            )
                            .await;
                        let _ = sock.flush().await;
                    });
                }
            });
            Self {
                url,
                arrived,
                release,
                task,
            }
        }
    }

    /// Start a session for alice on `svc`'s boot database against `server`, sign out
    /// while `server` holds the request the session makes right before it publishes its
    /// address, then let the session go on until it ends. Returns the email left behind.
    async fn sign_out_while_a_session_starts(svc: &CloudSyncSvc, server: &HeldRequest) -> String {
        super::super::write_tenant_binding(
            &svc.manager,
            &svc.default_db_id,
            "tenant_demo",
            "c-existing",
            false,
        )
        .await
        .unwrap();
        svc.token_store
            .set(TokenEntry {
                access_token: crate::auth::fake_worker::jwt("uid-alice", "alice@example.test"),
                refresh_token: Some("rt-live".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;
        // The session reports on a channel of its own, so its end can be seen.
        let (session_status_tx, mut session_status) =
            tokio::sync::watch::channel(SyncStatusEvent::default());
        let child = svc
            .session_registrar()
            .begin(svc.default_db_id.clone(), svc.config.schema.clone())
            .await;
        super::super::spawn_orchestrator(
            svc.handles(),
            svc.node_service.clone(),
            svc.config.clone(),
            session_status_tx,
            child,
        );
        tokio::time::timeout(Duration::from_secs(15), server.arrived.notified())
            .await
            .expect("the session reaches the request it makes before publishing its address");

        svc.do_sign_out().await;
        assert_eq!(svc.user_email_rx.borrow().as_str(), "");
        server.release.cancel();
        wait_for_the_session_to_end(&mut session_status).await;
        let left = svc.user_email_rx.borrow().clone();
        left
    }

    /// A Sync config whose Supabase is `server`, for the workspace `tenant_demo`.
    fn config_for(server: &HeldRequest) -> super::super::SyncConfig {
        let mut config = make_test_config();
        config.base_url = server.url.clone();
        config.schema = "tenant_demo".into();
        config
    }

    /// A sign-out that lands while a session is starting, between its token read and
    /// the moment it publishes its address, leaves no email behind: the address the
    /// cancelled session writes afterwards is dropped.
    #[tokio::test]
    async fn a_sign_out_while_a_session_starts_leaves_no_email() {
        // The typed-wire probe comes right before the session publishes its address.
        let server = HeldRequest::start("typed_wire_level").await;
        let (svc, _dir) = make_test_svc_with(config_for(&server)).await;
        assert_eq!(
            sign_out_while_a_session_starts(&svc, &server).await,
            "",
            "the cancelled session's address is not left behind"
        );
    }

    /// The same for a session that starts on a suspended workspace: the address it
    /// reports with the suspension, written after the sign-out, is dropped.
    #[tokio::test]
    async fn a_sign_out_while_a_suspended_session_starts_leaves_no_email() {
        // A suspension recorded earlier stands while the status read fails, and that
        // read comes right before the session reports the suspension with its address.
        let server = HeldRequest::start("my_tenant_memberships").await;
        let (svc, _dir) = make_test_svc_with(config_for(&server)).await;
        {
            let mut st = svc.sync_state.lock().await;
            st.set_workspace_terminal(nodespace_sync::state::WorkspaceTerminal::Suspended);
            st.save().unwrap();
        }
        assert_eq!(
            sign_out_while_a_session_starts(&svc, &server).await,
            "",
            "the cancelled session's address is not left behind"
        );
    }

    /// Ending a session whose refresh token was rejected waits for a sign-in, sign-out
    /// or database switch in progress (each holds the transition lock for its whole
    /// change), so it never interleaves with one; then it ends.
    #[tokio::test]
    async fn a_rejected_session_ends_only_after_a_transition_in_progress() {
        let auth = crate::auth::fake_worker::FakeWorker::start().await;
        auth.set_refresh_response("400 Bad Request", r#"{"error":"invalid_grant"}"#);
        let (svc, _dir) = svc_for_auth_at(&auth, "http://127.0.0.1:1", "tenant_demo").await;
        crate::sync_settings::set_sync_enabled(&svc.node_service, true)
            .await
            .unwrap();
        let store = svc.secrets.store_for(&svc.config.schema);
        crate::auth::session::save(&*store, &svc.config.user_id, "rt-dead").unwrap();
        let mut status = svc.status_rx.clone();
        status.borrow_and_update();

        let transition = svc.transition_lock.clone().lock_owned().await;
        resume_saved_session_at_boot(&svc).await;
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while auth.refresh_requests().is_empty() {
            assert!(
                std::time::Instant::now() < deadline,
                "the resumed session redeems its token"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // Long enough for the rejection to be answered and acted on.
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(
            crate::auth::session::load(&*store, &svc.config.user_id).is_some(),
            "nothing is ended while the transition runs"
        );
        assert_ne!(
            svc.status_rx.borrow().reason,
            PbReason::SessionExpired as i32,
            "{:?}",
            *svc.status_rx.borrow()
        );

        drop(transition);
        wait_for_status(&mut status, "then the session ends as expired", 10, |ev| {
            ev.reason == PbReason::SessionExpired as i32
        })
        .await;
        assert!(crate::auth::session::load(&*store, &svc.config.user_id).is_none());
        svc.deactivate_locked().await;
    }

    /// A session that writes its address between a sign-out's first clear of the email
    /// and the moment the sign-out cancels it does not leave it behind: the sign-out
    /// clears the email again once the session is cancelled, and the session's writes
    /// after that are dropped.
    #[tokio::test]
    async fn a_sign_out_clears_an_email_its_session_wrote_before_the_cancel() {
        let (svc, _dir) = make_test_svc().await;
        let child = svc
            .session_registrar()
            .begin(svc.default_db_id.clone(), "tenant_demo".into())
            .await;
        let email_tx = svc.handles().user_email_tx;
        // The session keeps writing its address the way the loop does, once more after it
        // sees the cancel.
        let writer = tokio::spawn(async move {
            loop {
                let ended = child.is_cancelled();
                super::super::orchestrator::publish_session_email(
                    &email_tx,
                    &child,
                    "alice@example.test".into(),
                );
                if ended {
                    return;
                }
                tokio::task::yield_now().await;
            }
        });

        svc.do_sign_out().await;
        writer.await.unwrap();

        assert_eq!(svc.user_email_rx.borrow().as_str(), "");
    }

    /// Supabase Auth rejects a saved refresh token while a browser sign-in finishes
    /// during that refresh: the new sign-in stands. The session the rejection belonged to
    /// ends, and the new sign-in's keychain item, email and token are kept.
    #[tokio::test]
    async fn a_sign_in_that_finishes_during_a_rejected_refresh_keeps_its_saved_session() {
        let worker = Arc::new(crate::auth::fake_worker::FakeWorker::start().await);
        let (svc, _dir, _pg) =
            svc_for_worker_with(&worker, "tenant_demo", default_postgrest().await).await;
        let store = svc.secrets.store_for("tenant_demo");
        crate::auth::session::save(&*store, &svc.config.user_id, "rt-dead").unwrap();
        // The resumed session redeems its saved token at the fake's Supabase Auth route,
        // which holds the answer.
        worker.hold_refresh();
        let mut handles = svc.handles();
        handles.supabase_url = worker.url.clone();
        let saved = crate::auth::session::load(&*store, &svc.config.user_id).unwrap();
        super::super::seed_resumed_session(&handles, saved).await;
        let (session_status_tx, mut session_status) =
            tokio::sync::watch::channel(SyncStatusEvent::default());
        let child = svc
            .session_registrar()
            .begin(svc.default_db_id.clone(), "tenant_demo".into())
            .await;
        super::super::spawn_orchestrator(
            handles,
            svc.node_service.clone(),
            svc.config.clone(),
            session_status_tx,
            child,
        );
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while worker.refresh_requests().is_empty() {
            assert!(
                std::time::Instant::now() < deadline,
                "the resumed session redeems its token"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // The person signs in in the browser while that refresh is in flight.
        legacy_sign_in(&svc, &worker, "tenant_demo").await.unwrap();
        let signed_in = svc.token_store.current().await.expect("signed in");
        assert_eq!(
            crate::auth::session::load(&*store, &svc.config.user_id)
                .expect("the sign-in is saved")
                .refresh_token,
            "refresh-1"
        );
        assert_eq!(svc.user_email_rx.borrow().as_str(), "alice@example.test");

        // Then Supabase Auth answers the old refresh: the saved token is dead.
        worker.set_refresh_response("400 Bad Request", r#"{"error":"invalid_grant"}"#);
        worker.release_refresh();
        wait_for_the_session_to_end(&mut session_status).await;

        assert_eq!(
            crate::auth::session::load(&*store, &svc.config.user_id)
                .map(|s| s.refresh_token)
                .as_deref(),
            Some("refresh-1"),
            "the new sign-in's keychain item stays"
        );
        assert_eq!(svc.user_email_rx.borrow().as_str(), "alice@example.test");
        assert_eq!(
            svc.token_store.current().await.map(|t| t.access_token),
            Some(signed_in.access_token),
            "the new sign-in's token stays"
        );
        svc.deactivate_locked().await;
    }

    /// A token that ends the loop's wait for a sign-in starts its session on the base
    /// backoff, not on the one the wait's wakes grew to the cap: after that session ends,
    /// the loop is back within seconds, not a minute later. (The token lands without the
    /// session being replaced, as a sign-in that keeps the loop would.)
    #[tokio::test]
    async fn a_token_that_ends_the_wait_starts_its_session_on_the_base_backoff() {
        let auth = crate::auth::fake_worker::FakeWorker::start().await;
        auth.set_refresh_response("400 Bad Request", r#"{"error":"invalid_grant"}"#);
        let (svc, _dir) = svc_for_auth_at(&auth, "http://127.0.0.1:1", "tenant_demo").await;
        crate::sync_settings::set_sync_enabled(&svc.node_service, true)
            .await
            .unwrap();
        let mut status = svc.status_rx.clone();
        status.borrow_and_update();
        start_session(&svc, svc.handles()).await;
        wait_for_status(&mut status, "the loop waits for a sign-in", 10, |ev| {
            ev.state == PbState::AuthRequired as i32
        })
        .await;
        // The wait's wakes grow the backoff to its cap.
        for _ in 0..8 {
            sit_out_one_loop_wait().await;
        }

        // A token lands; its refresh is rejected, so its session ends at once as expired.
        let due = |refresh: &str| TokenEntry {
            access_token: String::new(),
            refresh_token: Some(refresh.into()),
            expires_at: Utc::now(),
        };
        svc.token_store.set(due("rt-first")).await;
        wait_for_status(
            &mut status,
            "the rejected token ends its session",
            10,
            |ev| ev.reason == PbReason::SessionExpired as i32,
        )
        .await;
        assert_eq!(auth.refresh_requests().len(), 1);

        // Another token lands while the loop sits out its backoff after that session.
        svc.token_store.set(due("rt-second")).await;
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(3)).await;
        tokio::time::resume();
        // Far less than the 60s cap the old backoff would still be waiting out.
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while auth.refresh_requests().len() < 2 {
            assert!(
                std::time::Instant::now() < deadline,
                "the loop takes the next token after the base backoff"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(auth.refresh_requests()[1]["refresh_token"], "rt-second");
        svc.deactivate_locked().await;
    }

    /// The app was open, then closed, and the session ended while no status stream
    /// was open (a sign-out from the CLI): the next time the app opens it reads no
    /// email, not the address of the session that ended.
    #[tokio::test]
    async fn a_sign_out_while_the_app_is_closed_clears_the_email_the_app_reads_next() {
        use tokio_stream::StreamExt;

        let (svc, _dir) = make_test_svc().await;
        let open = svc
            .watch_sync_status(Request::new(WatchSyncStatusRequest {}))
            .await
            .unwrap()
            .into_inner();
        // What the orchestrator publishes on connect.
        let _ = svc
            .handles()
            .user_email_tx
            .send("alice@example.test".into());
        // The app closes.
        drop(open);

        svc.do_sign_out().await;

        let mut reopened = svc
            .watch_sync_status(Request::new(WatchSyncStatusRequest {}))
            .await
            .unwrap()
            .into_inner();
        let ev = reopened.next().await.unwrap().unwrap();
        assert_eq!(ev.user_email, "", "{ev:?}");
        let identity = svc
            .get_identity(Request::new(GetIdentityRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(identity.email, "");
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

    // --- Collection admin (plumbing): OpenCollectionToEveryone and
    // GetCollectionAdminState, against the mock PostgREST. ---

    /// A signed-in service whose cloud is a mock serving `routes`.
    async fn svc_with_cloud(
        routes: Vec<(&'static str, &'static str, String)>,
    ) -> (
        CloudSyncSvc,
        mpsc::UnboundedReceiver<String>,
        tempfile::TempDir,
    ) {
        let (base, rx) = mock_postgrest_routes(routes).await;
        let (mut svc, dir) = make_test_svc().await;
        svc.config.base_url = base;
        svc.token_store
            .set(TokenEntry {
                access_token: "jwt-abc".into(),
                refresh_token: Some("rt".into()),
                expires_at: Utc::now() + ChronoDuration::hours(1),
            })
            .await;
        (svc, rx, dir)
    }

    fn open_req(id: &str) -> Request<OpenCollectionToEveryoneRequest> {
        Request::new(OpenCollectionToEveryoneRequest {
            collection_id: id.into(),
        })
    }

    fn probe_req(id: &str) -> Request<GetCollectionAdminStateRequest> {
        Request::new(GetCollectionAdminStateRequest {
            collection_id: id.into(),
        })
    }

    fn refusal_body(code: &str, hint: Option<&str>) -> String {
        let mut v = serde_json::json!({"code": code, "message": "not authorized to open collection coll-1"});
        if let Some(h) = hint {
            v["hint"] = h.into();
        }
        v.to_string()
    }

    #[tokio::test]
    async fn open_collection_to_everyone_calls_the_cloud_rpc_with_the_collection() {
        let (svc, mut rx, _dir) = svc_with_cloud(vec![(
            "open_collection_to_everyone",
            "204 No Content",
            String::new(),
        )])
        .await;
        let ack = svc
            .open_collection_to_everyone(open_req("coll-1"))
            .await
            .expect("opens")
            .into_inner();
        assert_eq!(ack.detail, "ok");
        let req = rx.recv().await.unwrap();
        assert!(
            req.starts_with("POST /rest/v1/rpc/open_collection_to_everyone "),
            "{req}"
        );
        assert!(req.contains(r#""p_collection":"coll-1""#), "{req}");
    }

    #[tokio::test]
    async fn open_collection_to_everyone_rejects_an_empty_id_before_any_call() {
        let (svc, mut rx, _dir) = svc_with_cloud(vec![]).await;
        let err = svc
            .open_collection_to_everyone(open_req("  "))
            .await
            .expect_err("empty id");
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(rx.try_recv().is_err(), "no request reached the cloud");
    }

    #[tokio::test]
    async fn open_collection_to_everyone_maps_the_refusal_marker_to_permission_denied() {
        // The marker with its SQLSTATE, and the marker alone (the stable part).
        for code in ["42501", "P0001"] {
            let (svc, _rx, _dir) = svc_with_cloud(vec![(
                "open_collection_to_everyone",
                "403 Forbidden",
                refusal_body(code, Some("access_refused")),
            )])
            .await;
            let err = svc
                .open_collection_to_everyone(open_req("coll-1"))
                .await
                .expect_err("refused");
            assert_eq!(err.code(), tonic::Code::PermissionDenied, "code {code}");
            assert_eq!(err.message(), "not authorized to open collection coll-1");
        }
    }

    /// The refusal's own hint reaches the client on the status, whatever the gRPC code it maps
    /// to: the app tells the refusals apart by it instead of by the database's wording.
    #[tokio::test]
    async fn a_refusal_hint_is_carried_on_the_status_for_every_mapped_code() {
        // The plugin reads this literal (its tests send it); the two crates share no code.
        assert_eq!(super::REFUSAL_HINT_METADATA_KEY, "x-nodespace-refusal-hint");
        for (http, code, hint, expected_code) in [
            (
                "403 Forbidden",
                "42501",
                "access_refused",
                tonic::Code::PermissionDenied,
            ),
            (
                "403 Forbidden",
                "42501",
                "private_collection_owner",
                tonic::Code::PermissionDenied,
            ),
            (
                "400 Bad Request",
                "23514",
                "last_member",
                tonic::Code::FailedPrecondition,
            ),
            (
                "400 Bad Request",
                "23514",
                "last_admin",
                tonic::Code::FailedPrecondition,
            ),
            (
                "400 Bad Request",
                "23514",
                "holds_chat_nodes",
                tonic::Code::FailedPrecondition,
            ),
            // Opening a private collection to everyone is refused with 42501 (the marker's
            // SQLSTATE), so a hint replacing the marker on that refusal maps like it.
            (
                "403 Forbidden",
                "42501",
                "private_collection_open",
                tonic::Code::PermissionDenied,
            ),
            (
                "400 Bad Request",
                "23514",
                "private_collection_member",
                tonic::Code::FailedPrecondition,
            ),
        ] {
            let (svc, _rx, _dir) = svc_with_cloud(vec![(
                "open_collection_to_everyone",
                http,
                refusal_body(code, Some(hint)),
            )])
            .await;
            let err = svc
                .open_collection_to_everyone(open_req("coll-1"))
                .await
                .expect_err("refused");
            assert_eq!(err.code(), expected_code, "{code} {hint}");
            assert_eq!(
                err.metadata()
                    .get(super::REFUSAL_HINT_METADATA_KEY)
                    .and_then(|v| v.to_str().ok()),
                Some(hint),
                "{code} {hint}"
            );
        }
    }

    /// The token cap is exact: a hint of 64 bytes is carried, one byte more is not.
    #[tokio::test]
    async fn a_hint_of_exactly_the_cap_is_carried() {
        let at_cap = "a".repeat(64);
        let mixed = format!("{}_0", "z".repeat(62));
        for hint in [at_cap, mixed] {
            assert_eq!(hint.len(), 64);
            let (svc, _rx, _dir) = svc_with_cloud(vec![(
                "open_collection_to_everyone",
                "400 Bad Request",
                refusal_body("23514", Some(&hint)),
            )])
            .await;
            let err = svc
                .open_collection_to_everyone(open_req("coll-1"))
                .await
                .expect_err("refused");
            assert_eq!(
                err.metadata()
                    .get(super::REFUSAL_HINT_METADATA_KEY)
                    .and_then(|v| v.to_str().ok()),
                Some(hint.as_str())
            );
        }
    }

    /// Only a stable hint token is carried: free text, an empty or over-long value, a hint that is
    /// not a string and a refusal without a hint leave the status without the key, and a refusal
    /// that is told by its SQLSTATE alone is unchanged.
    #[tokio::test]
    async fn only_a_stable_hint_token_is_carried() {
        let long = "a".repeat(65);
        for hint in [
            serde_json::json!("Perhaps you meant something else"),
            serde_json::json!("Last_Member"),
            serde_json::json!("last-member"),
            serde_json::json!("last\u{0}member"),
            serde_json::json!(""),
            serde_json::json!(long),
            serde_json::json!(["last_member"]),
            serde_json::Value::Null,
        ] {
            let body = serde_json::json!({
                "code": "23514", "message": "cannot remove the last member", "hint": hint
            })
            .to_string();
            let (svc, _rx, _dir) = svc_with_cloud(vec![(
                "open_collection_to_everyone",
                "400 Bad Request",
                body,
            )])
            .await;
            let err = svc
                .open_collection_to_everyone(open_req("coll-1"))
                .await
                .expect_err("refused");
            assert_eq!(err.code(), tonic::Code::FailedPrecondition, "{hint}");
            assert!(
                err.metadata()
                    .get(super::REFUSAL_HINT_METADATA_KEY)
                    .is_none(),
                "{hint}"
            );
        }
        let (svc, _rx, _dir) = svc_with_cloud(vec![(
            "open_collection_to_everyone",
            "400 Bad Request",
            refusal_body("23514", None),
        )])
        .await;
        let err = svc
            .open_collection_to_everyone(open_req("coll-1"))
            .await
            .expect_err("refused");
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
        assert!(err
            .metadata()
            .get(super::REFUSAL_HINT_METADATA_KEY)
            .is_none());
    }

    /// The owner rule's hint is a refusal of the caller's standing whatever SQLSTATE carries it,
    /// like the access marker; a free-text hint beside 42501 is still PERMISSION_DENIED by its
    /// SQLSTATE and carries no key.
    #[tokio::test]
    async fn the_owner_rule_hint_is_permission_denied_whatever_the_sqlstate() {
        let (svc, _rx, _dir) = svc_with_cloud(vec![(
            "open_collection_to_everyone",
            "400 Bad Request",
            refusal_body("P0001", Some("private_collection_owner")),
        )])
        .await;
        let err = svc
            .open_collection_to_everyone(open_req("coll-1"))
            .await
            .expect_err("refused");
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
        assert_eq!(
            err.metadata()
                .get(super::REFUSAL_HINT_METADATA_KEY)
                .and_then(|v| v.to_str().ok()),
            Some("private_collection_owner")
        );
    }

    #[tokio::test]
    async fn a_failure_without_the_marker_is_not_a_refusal() {
        // A 5xx is retryable, never a refusal; an unrecognised 4xx is an internal fault.
        for (line, want) in [
            ("500 Internal Server Error", tonic::Code::Unavailable),
            ("400 Bad Request", tonic::Code::Internal),
        ] {
            let (svc, _rx, _dir) = svc_with_cloud(vec![(
                "open_collection_to_everyone",
                line,
                refusal_body("XX000", Some("something_else")),
            )])
            .await;
            let err = svc
                .open_collection_to_everyone(open_req("coll-1"))
                .await
                .expect_err("fails");
            assert_eq!(err.code(), want, "{line}");
        }
    }

    #[tokio::test]
    async fn open_collection_to_everyone_keeps_the_chat_collection_message() {
        let body = serde_json::json!({
            "code": "23514",
            "message": "collection coll-1 holds chat nodes and cannot be opened to everyone"
        })
        .to_string();
        let (svc, _rx, _dir) = svc_with_cloud(vec![(
            "open_collection_to_everyone",
            "400 Bad Request",
            body,
        )])
        .await;
        let err = svc
            .open_collection_to_everyone(open_req("coll-1"))
            .await
            .expect_err("refused");
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
        assert!(err.message().contains("holds chat nodes"));
    }

    #[tokio::test]
    async fn open_collection_to_everyone_on_an_old_tenant_is_unimplemented() {
        let body = serde_json::json!({
            "code": "PGRST202",
            "message": "Could not find the function tenant_demo.open_collection_to_everyone(p_collection) in the schema cache"
        })
        .to_string();
        let (svc, _rx, _dir) =
            svc_with_cloud(vec![("open_collection_to_everyone", "404 Not Found", body)]).await;
        let err = svc
            .open_collection_to_everyone(open_req("coll-1"))
            .await
            .expect_err("not deployed");
        assert_eq!(err.code(), tonic::Code::Unimplemented);
    }

    #[tokio::test]
    async fn open_collection_to_everyone_needs_a_session() {
        let (svc, _dir) = make_test_svc().await;
        let err = svc
            .open_collection_to_everyone(open_req("coll-1"))
            .await
            .expect_err("signed out");
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
    }

    const PROBE_ROW: &str = r#"[{"caller_is_admin":true,"has_active_admin":false,"is_restricted":true,"is_private":false,"caller_may_restrict":true,"caller_is_backstop":false}]"#;

    #[tokio::test]
    async fn collection_admin_state_maps_every_flag_of_the_probe_row() {
        let (svc, mut rx, _dir) = svc_with_cloud(vec![(
            "collection_admin_state",
            "200 OK",
            PROBE_ROW.to_string(),
        )])
        .await;
        let s = svc
            .get_collection_admin_state(probe_req("coll-1"))
            .await
            .expect("probe")
            .into_inner();
        // Six distinct values, so a swapped pair of fields cannot pass.
        assert!(s.caller_is_admin);
        assert!(!s.has_active_admin);
        assert!(s.is_restricted);
        assert!(!s.is_private);
        assert!(s.caller_may_restrict);
        assert!(!s.caller_is_backstop);
        let req = rx.recv().await.unwrap();
        assert!(
            req.starts_with("POST /rest/v1/rpc/collection_admin_state "),
            "{req}"
        );
        assert!(req.contains(r#""p_collection":"coll-1""#), "{req}");
    }

    /// Each flag alone: a swap of any two fields cannot pass.
    #[tokio::test]
    async fn collection_admin_state_maps_each_flag_on_its_own() {
        let keys = [
            "caller_is_admin",
            "has_active_admin",
            "is_restricted",
            "is_private",
            "caller_may_restrict",
            "caller_is_backstop",
        ];
        for on in keys {
            let mut row = serde_json::Map::new();
            for k in keys {
                row.insert(k.into(), (k == on).into());
            }
            let body = serde_json::Value::Array(vec![row.into()]).to_string();
            let (svc, _rx, _dir) =
                svc_with_cloud(vec![("collection_admin_state", "200 OK", body)]).await;
            let s = svc
                .get_collection_admin_state(probe_req("c"))
                .await
                .unwrap()
                .into_inner();
            let got = [
                s.caller_is_admin,
                s.has_active_admin,
                s.is_restricted,
                s.is_private,
                s.caller_may_restrict,
                s.caller_is_backstop,
            ];
            let want: Vec<bool> = keys.iter().map(|k| *k == on).collect();
            assert_eq!(got.to_vec(), want, "only {on} is set");
        }
    }

    #[tokio::test]
    async fn collection_admin_state_rejects_a_row_that_is_not_the_probe_shape() {
        // No row, an incomplete row, a non-boolean flag: unknown must not read as "no".
        for body in [
            "[]",
            r#"[{"caller_is_admin":true}]"#,
            r#"[{"caller_is_admin":"yes","has_active_admin":false,"is_restricted":true,"is_private":false,"caller_may_restrict":true,"caller_is_backstop":false}]"#,
            "{}",
        ] {
            let (svc, _rx, _dir) =
                svc_with_cloud(vec![("collection_admin_state", "200 OK", body.to_string())]).await;
            let err = svc
                .get_collection_admin_state(probe_req("c"))
                .await
                .expect_err(body);
            assert_eq!(err.code(), tonic::Code::Internal, "{body}");
        }
    }

    #[tokio::test]
    async fn collection_admin_state_on_an_old_tenant_is_unimplemented_and_a_refusal_is_denied() {
        let body =
            serde_json::json!({"code": "PGRST202", "message": "Could not find the function"})
                .to_string();
        let (svc, _rx, _dir) =
            svc_with_cloud(vec![("collection_admin_state", "404 Not Found", body)]).await;
        let err = svc
            .get_collection_admin_state(probe_req("c"))
            .await
            .expect_err("old");
        assert_eq!(err.code(), tonic::Code::Unimplemented);

        let (svc, _rx, _dir) = svc_with_cloud(vec![(
            "collection_admin_state",
            "403 Forbidden",
            refusal_body("42501", Some("access_refused")),
        )])
        .await;
        let err = svc
            .get_collection_admin_state(probe_req("c"))
            .await
            .expect_err("refused");
        assert_eq!(err.code(), tonic::Code::PermissionDenied);

        let (svc, mut rx, _dir) = svc_with_cloud(vec![]).await;
        let err = svc
            .get_collection_admin_state(probe_req(" "))
            .await
            .expect_err("empty");
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(rx.try_recv().is_err());
    }

    /// ListMembers is unchanged: the roster still answers without touching the probe.
    #[tokio::test]
    async fn list_members_does_not_call_the_probe() {
        let (res, mut rx) = list_members_with_gate("200 OK", "true").await;
        res.expect("roster");
        let mut paths = vec![];
        while let Ok(r) = rx.try_recv() {
            paths.push(r);
        }
        assert!(
            paths.iter().all(|p| !p.contains("collection_admin_state")),
            "{paths:?}"
        );
    }

    /// A deliberate stop ends both of this service's own streams: their senders live in
    /// the service, which tonic holds until the drain finishes, so a stream that ignored
    /// the stop would hold Quit open until the watchdog forced the exit. A stream opened
    /// after the stop ends at once.
    #[tokio::test]
    async fn the_status_and_conflict_streams_end_when_the_daemon_stops_serving() {
        use tokio_stream::StreamExt;

        let serving_ended = tokio_util::sync::CancellationToken::new();
        let (svc, _dir) = make_test_svc().await;
        let svc = svc.with_serving_ended(serving_ended.clone());
        let mut status = svc
            .watch_sync_status(Request::new(WatchSyncStatusRequest {}))
            .await
            .unwrap()
            .into_inner();
        let mut conflicts = svc
            .watch_conflicts(Request::new(WatchConflictsRequest {}))
            .await
            .unwrap()
            .into_inner();
        // The status stream replays the current value, then both idle open.
        assert!(status.next().await.is_some());
        let idle = std::time::Duration::from_millis(200);
        assert!(tokio::time::timeout(idle, status.next()).await.is_err());
        assert!(tokio::time::timeout(idle, conflicts.next()).await.is_err());

        serving_ended.cancel();
        let five = std::time::Duration::from_secs(5);
        assert!(tokio::time::timeout(five, status.next())
            .await
            .expect("the status stream ends")
            .is_none());
        assert!(tokio::time::timeout(five, conflicts.next())
            .await
            .expect("the conflict stream ends")
            .is_none());

        let mut late = svc
            .watch_conflicts(Request::new(WatchConflictsRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert!(tokio::time::timeout(five, late.next())
            .await
            .expect("a stream opened after the stop ends")
            .is_none());
    }

    /// The conflict notification reaches an app subscribed through the gRPC stream:
    /// a journal built on the channel the orchestrator handles carry, recording an
    /// edit, produces one `ConflictNotification` with the node, the cause and the
    /// detection time. The channel belongs to the daemon, so a stream opened BEFORE
    /// the session's journal exists still receives it.
    #[tokio::test]
    async fn watch_conflicts_streams_a_notification_per_superseded_edit() {
        use crate::pb::conflict_notification::Cause;
        use nodespace_sync::conflict_journal::{ConflictCause, ConflictJournal, SupersededEdit};
        use tokio_stream::StreamExt;

        let (svc, dir) = make_test_svc().await;
        let mut stream = svc
            .watch_conflicts(Request::new(WatchConflictsRequest {}))
            .await
            .unwrap()
            .into_inner();

        // What `run_orchestrator_loop` does for a session.
        let journal =
            ConflictJournal::for_user(dir.path(), "alice", svc.handles().conflict_tx.clone());
        let edit = SupersededEdit::new("node-1", ConflictCause::Rls);
        journal.record(&edit).unwrap();
        journal
            .record(&SupersededEdit::new("node-2", ConflictCause::DeleteWins))
            .unwrap();

        let first = tokio::time::timeout(std::time::Duration::from_secs(5), stream.next())
            .await
            .expect("a notification arrives")
            .expect("stream open")
            .unwrap();
        assert_eq!(first.node_id, "node-1");
        assert_eq!(first.cause, Cause::Rls as i32);
        assert_eq!(first.detected_at, edit.detected_at.to_rfc3339());
        let second = stream.next().await.unwrap().unwrap();
        assert_eq!(second.node_id, "node-2");
        assert_eq!(second.cause, Cause::DeleteWins as i32);
    }

    /// `ListSavedCopies` answers from the journal file of the daemon's user under the state
    /// root with no session at all (a fresh service is signed out), lists both kinds newest
    /// first, passes the limit through and reports the total.
    #[tokio::test]
    async fn list_saved_copies_reads_the_journal_with_no_session() {
        use nodespace_sync::conflict_journal::{
            notice_channel, ConflictCause, ConflictJournal, SupersededEdit,
        };

        let (svc, dir) = make_test_svc().await;
        let empty = svc
            .list_saved_copies(Request::new(ListSavedCopiesRequest { limit: 0 }))
            .await
            .unwrap()
            .into_inner();
        assert!(empty.copies.is_empty());
        assert_eq!(empty.total, 0);

        // `make_test_svc` runs as user "alice" with `dir` as its state root.
        let journal = ConflictJournal::for_user(dir.path(), "alice", notice_channel());
        let mut first = SupersededEdit::new("n1", ConflictCause::Occ).losing(
            Some("first line\nmore".into()),
            None,
            None,
        );
        first.detected_at = chrono::DateTime::from_timestamp(100, 0).unwrap();
        let mut second = SupersededEdit::new("n2", ConflictCause::DeleteWins);
        second.detected_at = chrono::DateTime::from_timestamp(200, 0).unwrap();
        journal.record(&first).unwrap();
        journal.record(&second).unwrap();
        // Another user's journal in the same root is not listed.
        ConflictJournal::for_user(dir.path(), "bob", notice_channel())
            .record(&SupersededEdit::new("other", ConflictCause::Rls))
            .unwrap();

        let all = svc
            .list_saved_copies(Request::new(ListSavedCopiesRequest { limit: 0 }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(all.total, 2);
        assert_eq!(
            all.copies
                .iter()
                .map(|c| c.node_id.as_str())
                .collect::<Vec<_>>(),
            vec!["n2", "n1"]
        );
        let c = &all.copies[1];
        assert_eq!(c.kind, "superseded_edit");
        assert_eq!(c.cause, "occ");
        assert_eq!(c.text, "first line\nmore");
        assert_eq!(c.title, "first line");
        assert_eq!(c.when, first.detected_at.to_rfc3339());

        let one = svc
            .list_saved_copies(Request::new(ListSavedCopiesRequest { limit: 1 }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(one.copies.len(), 1);
        assert_eq!(one.total, 2);
    }

    /// A superseded-edit copy whose text the note still holds says nothing the note
    /// does not, so the list leaves it out (records written before the cause was fixed
    /// stay on disk). A copy of text the note no longer has, a copy of a note that is gone
    /// and every other cause stay.
    #[tokio::test]
    async fn list_saved_copies_leaves_out_copies_of_text_the_note_still_has() {
        use nodespace_sync::conflict_journal::{
            notice_channel, ConflictCause, ConflictJournal, SupersededEdit,
        };

        let (svc, dir) = make_test_svc().await;
        let ns = registry_ns(&svc, &svc.default_db_id).await;
        let mut ids = Vec::new();
        for text in ["still here", "was changed since"] {
            ids.push(
                ns.create_node(nodespace_core::Node::new(
                    "text".into(),
                    text.into(),
                    serde_json::json!({}),
                ))
                .await
                .unwrap(),
            );
        }
        let journal = ConflictJournal::for_user(dir.path(), "alice", notice_channel());
        let record = |id: &str, cause, text: &str, secs: i64| {
            let mut e = SupersededEdit::new(id, cause).losing(Some(text.into()), None, None);
            e.detected_at = chrono::DateTime::from_timestamp(secs, 0).unwrap();
            journal.record(&e).unwrap();
        };
        record(&ids[0], ConflictCause::Occ, "still here", 100); // same text: left out
        record(&ids[1], ConflictCause::Occ, "an older text", 200); // note changed: kept
        record("gone", ConflictCause::Occ, "was deleted", 300); // note gone: kept
        record(&ids[0], ConflictCause::DeleteWins, "still here", 400); // other cause: kept

        let list = svc
            .list_saved_copies(Request::new(ListSavedCopiesRequest { limit: 0 }))
            .await
            .unwrap()
            .into_inner();
        let texts: Vec<_> = list.copies.iter().map(|c| c.text.as_str()).collect();
        assert_eq!(texts, vec!["still here", "was deleted", "an older text"]);
        assert_eq!(
            list.total, 3,
            "the total does not count what the list left out"
        );

        // The limit applies to what is shown.
        let one = svc
            .list_saved_copies(Request::new(ListSavedCopiesRequest { limit: 1 }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(one.copies.len(), 1);
    }

    /// The refused relationships of the active database come back with the first line of
    /// each end that is on this device; dismissing one, then all, takes them off the list
    /// and wakes the status watchers, and changes no node and no relationship.
    #[tokio::test]
    async fn refused_relationships_are_listed_and_dismissed_on_this_device_only() {
        use nodespace_sync::state::TypedEdge;

        let (svc, _dir) = make_test_svc().await;
        let ns = registry_ns(&svc, &svc.default_db_id).await;
        let from = ns
            .create_node(nodespace_core::Node::new(
                "text".into(),
                "\nA spec\nmore text".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        let state = svc.sync_state_of(&svc.default_db_id).await.unwrap();
        {
            let mut st = state.lock().await;
            st.set_typed_edge(&TypedEdge::refused(
                &from,
                "not-here",
                "tasks",
                "not accepted",
            ));
            st.set_typed_edge(&TypedEdge::refused(
                &from,
                "other",
                "blocks",
                "not accepted",
            ));
        }
        let mut status = svc.status_tx.subscribe();
        status.borrow_and_update();

        let list = svc
            .list_refused_relationships(Request::new(ListRefusedRelationshipsRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(list.total, 2);
        let first = &list.relationships[0];
        assert_eq!(
            (
                first.rel_type.as_str(),
                first.from_id.as_str(),
                first.to_id.as_str(),
                first.from_title.as_str(),
                first.to_title.as_str(),
                first.reason.as_str()
            ),
            (
                "tasks",
                from.as_str(),
                "not-here",
                "A spec",
                "",
                "not accepted"
            )
        );

        let one = svc
            .dismiss_refused_relationship(Request::new(DismissRefusedRelationshipRequest {
                edge_id: first.edge_id.clone(),
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(one.dismissed);
        assert!(status.has_changed().unwrap(), "the notice is read again");
        status.borrow_and_update();
        let again = svc
            .dismiss_refused_relationship(Request::new(DismissRefusedRelationshipRequest {
                edge_id: first.edge_id.clone(),
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(!again.dismissed);
        assert!(!status.has_changed().unwrap());
        let left = svc
            .list_refused_relationships(Request::new(ListRefusedRelationshipsRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(left.total, 1);
        assert_eq!(left.relationships[0].rel_type, "blocks");

        let all = svc
            .dismiss_all_refused_relationships(Request::new(
                DismissAllRefusedRelationshipsRequest {},
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(all.dismissed, 1);
        assert!(status.has_changed().unwrap());
        let none = svc
            .list_refused_relationships(Request::new(ListRefusedRelationshipsRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!((none.total, none.relationships.len()), (0, 0));

        // The records and the graph are as they were.
        let st = state.lock().await;
        assert_eq!(
            st.typed_edges_in(nodespace_sync::state::TypedEdgeState::Refused)
                .len(),
            2
        );
        assert!(st.status_notice().is_none());
        drop(st);
        assert_eq!(
            ns.get_node(&from).await.unwrap().unwrap().content,
            "\nA spec\nmore text"
        );

        let empty = svc
            .dismiss_refused_relationship(Request::new(DismissRefusedRelationshipRequest {
                edge_id: String::new(),
            }))
            .await
            .unwrap_err();
        assert_eq!(empty.code(), tonic::Code::InvalidArgument);
    }

    /// A built-in root yielded to the workspace's row at first contact keeps the person's
    /// text on the device while the workspace holds its own. The copy of that text matches
    /// the note, but it is the only sign the text is not shared, so the list shows it while
    /// the root is held back, and hides it again once a push confirms the row.
    #[tokio::test]
    async fn list_saved_copies_shows_the_copy_of_a_root_held_back_at_first_contact() {
        use nodespace_sync::conflict_journal::{
            notice_channel, ConflictCause, ConflictJournal, SupersededEdit,
        };

        let (svc, dir) = make_test_svc().await;
        let ns = registry_ns(&svc, &svc.default_db_id).await;
        let id = ns
            .create_node(nodespace_core::Node::new(
                "text".into(),
                "the person's edit".into(),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        let journal = ConflictJournal::for_user(dir.path(), "alice", notice_channel());
        journal
            .record(&SupersededEdit::new(&id, ConflictCause::Occ).losing(
                Some("the person's edit".into()),
                None,
                None,
            ))
            .unwrap();
        let shown = |svc: &CloudSyncSvc| {
            let svc = svc.clone();
            async move {
                svc.list_saved_copies(Request::new(ListSavedCopiesRequest { limit: 0 }))
                    .await
                    .unwrap()
                    .into_inner()
                    .copies
                    .len()
            }
        };
        assert_eq!(shown(&svc).await, 0, "no hold recorded: the copy is hidden");

        let state = svc.sync_state_of(&svc.default_db_id).await.unwrap();
        {
            let mut st = state.lock().await;
            st.confirm_local(&id, 1);
            st.record_first_contact_base(&id, 1, 2, "the workspace's row".into(), 3);
        }
        assert_eq!(
            shown(&svc).await,
            1,
            "the root is held back: the copy is shown"
        );

        state.lock().await.confirm_local(&id, 3);
        assert_eq!(
            shown(&svc).await,
            0,
            "a push confirmed the row: hidden again"
        );
    }

    /// The hide filter runs before the list caps, so copies of text the note still
    /// has cannot fill the window (the newest records here are more than the cap, all of
    /// them hidden) and the total subtracts every hidden copy, not only those in the window.
    #[tokio::test]
    async fn list_saved_copies_hidden_copies_do_not_fill_the_window() {
        use nodespace_sync::conflict_journal::{
            notice_channel, ConflictCause, ConflictJournal, SupersededEdit, SAVED_COPIES_MAX_LIMIT,
        };

        let (svc, dir) = make_test_svc().await;
        let ns = registry_ns(&svc, &svc.default_db_id).await;
        let journal = ConflictJournal::for_user(dir.path(), "alice", notice_channel());
        let record = |id: &str, text: &str, secs: i64| {
            let mut e =
                SupersededEdit::new(id, ConflictCause::Occ).losing(Some(text.into()), None, None);
            e.detected_at = chrono::DateTime::from_timestamp(secs, 0).unwrap();
            journal.record(&e).unwrap();
        };
        // Two older copies worth showing, then more newer hidden ones than the cap.
        record("gone-1", "kept one", 1);
        record("gone-2", "kept two", 2);
        let hidden = SAVED_COPIES_MAX_LIMIT + 10;
        // Each hidden copy is of its own note (the journal skips exact repeats per note).
        for i in 0..hidden {
            let id = ns
                .create_node(nodespace_core::Node::new(
                    "text".into(),
                    "same".into(),
                    serde_json::json!({}),
                ))
                .await
                .unwrap();
            record(&id, "same", 10 + i as i64);
        }

        for limit in [0u32, 1_000_000] {
            let list = svc
                .list_saved_copies(Request::new(ListSavedCopiesRequest { limit }))
                .await
                .unwrap()
                .into_inner();
            let texts: Vec<_> = list.copies.iter().map(|c| c.text.as_str()).collect();
            assert_eq!(texts, vec!["kept two", "kept one"], "limit {limit}");
            assert_eq!(
                list.total, 2,
                "limit {limit}: hidden copies are all counted"
            );
        }
    }

    /// Each cause maps to its own wire value.
    #[test]
    fn conflict_cause_maps_to_distinct_wire_values() {
        use crate::pb::conflict_notification::Cause;
        use nodespace_sync::conflict_journal::{ConflictCause, ConflictNotice};
        let wire = |cause| {
            conflict_notice_to_pb(&ConflictNotice {
                node_id: "n".into(),
                cause,
                detected_at: Utc::now(),
            })
            .cause
        };
        assert_eq!(wire(ConflictCause::Occ), Cause::Occ as i32);
        assert_eq!(wire(ConflictCause::DeleteWins), Cause::DeleteWins as i32);
        assert_eq!(wire(ConflictCause::Rls), Cause::Rls as i32);
        assert_eq!(
            wire(ConflictCause::UnsyncedAtRemoval),
            Cause::UnsyncedAtRemoval as i32
        );
        assert_eq!(
            wire(ConflictCause::PushedEditLost),
            Cause::PushedEditLost as i32
        );
    }

    async fn list_id(svc: &CloudSyncSvc, node: &str) -> String {
        svc.list_saved_copies(Request::new(ListSavedCopiesRequest { limit: 0 }))
            .await
            .unwrap()
            .into_inner()
            .copies
            .into_iter()
            .find(|c| c.node_id == node)
            .unwrap()
            .entry_id
    }

    /// The person deletes one Saved copy and then clears the rest: signed out, through the
    /// same RPCs the app calls. Only the named entry goes first; another user's journal in
    /// the same root is untouched; a missing entry is not an error.
    #[tokio::test]
    async fn saved_copies_can_be_deleted_one_by_one_and_cleared_with_no_session() {
        use nodespace_sync::conflict_journal::{
            notice_channel, ConflictCause, ConflictJournal, SupersededEdit,
        };

        let (svc, dir) = make_test_svc().await;
        let journal = ConflictJournal::for_user(dir.path(), "alice", notice_channel());
        for (id, secs) in [("n1", 100), ("n2", 200), ("n3", 300)] {
            let mut e = SupersededEdit::new(id, ConflictCause::PushedEditLost).losing(
                Some(format!("text of {id}")),
                None,
                None,
            );
            e.detected_at = chrono::DateTime::from_timestamp(secs, 0).unwrap();
            journal.record(&e).unwrap();
        }
        let bob = ConflictJournal::for_user(dir.path(), "bob", notice_channel());
        bob.record(&SupersededEdit::new("other", ConflictCause::Rls))
            .unwrap();

        let listed = svc
            .list_saved_copies(Request::new(ListSavedCopiesRequest { limit: 0 }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(listed.copies.len(), 3);
        assert_eq!(listed.copies[0].cause, "pushed_edit_lost");
        let middle = listed.copies[1].clone();
        assert_eq!(middle.node_id, "n2");
        assert!(!middle.entry_id.is_empty());

        let deleted = svc
            .delete_saved_copy(Request::new(DeleteSavedCopyRequest {
                entry_id: middle.entry_id.clone(),
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(deleted.removed, 1);
        let again = svc
            .delete_saved_copy(Request::new(DeleteSavedCopyRequest {
                entry_id: middle.entry_id,
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(again.removed, 0);
        let nodes: Vec<_> = journal.read_all().into_iter().map(|e| e.node_id).collect();
        assert_eq!(nodes, vec!["n1", "n3"]);

        // A copy of an unfinished delete is refused, with words the app can show.
        journal.protect("tombstone:r", ["n1".to_string()]).unwrap();
        let held = list_id(&svc, "n1").await;
        let busy = svc
            .delete_saved_copy(Request::new(DeleteSavedCopyRequest { entry_id: held }))
            .await
            .unwrap_err();
        assert_eq!(busy.code(), tonic::Code::FailedPrecondition);
        assert_eq!(busy.message(), STILL_NEEDED_MESSAGE);
        journal.release("tombstone:r");

        let refused = svc
            .delete_saved_copy(Request::new(DeleteSavedCopyRequest {
                entry_id: String::new(),
            }))
            .await
            .unwrap_err();
        assert_eq!(refused.code(), tonic::Code::InvalidArgument);

        let cleared = svc
            .clear_saved_copies(Request::new(ClearSavedCopiesRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(cleared.removed, 2);
        assert!(journal.read_all().is_empty());
        assert_eq!(bob.read_all().len(), 1, "another user's copies stay");
        let empty = svc
            .list_saved_copies(Request::new(ListSavedCopiesRequest { limit: 0 }))
            .await
            .unwrap()
            .into_inner();
        assert!(empty.copies.is_empty());
    }

    /// `PrepareForUpdate` ends the live session, waits while it finishes the change it was
    /// sending, saves what it recorded, and lets no session start again in this process.
    #[tokio::test]
    async fn prepare_for_update_waits_for_the_session_and_saves_what_it_recorded() {
        let (svc, _dir) = make_test_svc().await;
        // The database that syncs is bound, so resuming it starts a session.
        let id = svc
            .manager
            .resolve_database_id(Some(svc.default_db_id.as_str()))
            .await
            .unwrap();
        let ns = svc
            .manager
            .get_or_open(&id)
            .await
            .unwrap()
            .node_service_grpc
            .node_service();
        crate::sync_settings::set_bound_tenant(&ns, "tenant_demo", "c-demo")
            .await
            .unwrap();
        let session = svc
            .session_registrar()
            .begin(svc.default_db_id.clone(), "tenant_demo".into())
            .await;
        {
            // A session that, once cancelled, finishes its last change and parks a delete it
            // had not sent, in memory only: the prepare's save writes it.
            let (session, state) = (session.clone(), svc.sync_state.clone());
            svc.update_gate.spawn(async move {
                session.cancelled().await;
                tokio::time::sleep(Duration::from_millis(150)).await;
                state.lock().await.mark_pending_delete("owed-delete");
            });
        }
        let answer = svc
            .prepare_for_update(Request::new(PrepareForUpdateRequest {
                timeout_secs: 10,
                hold_secs: 0,
            }))
            .await
            .expect("prepare answers")
            .into_inner();
        assert!(session.is_cancelled(), "the live session was ended");
        assert!(answer.drained, "the session ended within the limit");
        assert!(answer.saved);
        assert!(
            answer.waited_ms >= 150,
            "it waited for the change in flight"
        );
        let path = svc.sync_state.lock().await.file_path().to_path_buf();
        let reloaded = SyncStateManager::load(path).expect("the state file reads back");
        assert!(reloaded
            .pending_deletes()
            .contains(&"owed-delete".to_string()));
        // No session runs in this process any more.
        let later = svc
            .session_registrar()
            .begin(svc.default_db_id.clone(), "tenant_demo".into())
            .await;
        assert!(
            later.is_cancelled(),
            "a session that begins while paused ends at once"
        );
        assert_eq!(
            svc.status_tx.borrow().detail,
            super::super::update_gate::PAUSED_DETAIL
        );
        // The update did not happen: a release ends the pause, and a session may run again.
        let released = svc
            .release_update_hold(Request::new(ReleaseUpdateHoldRequest {}))
            .await
            .expect("release answers")
            .into_inner();
        assert!(released.released);
        assert_eq!(
            svc.active.lock().await.as_ref().map(|a| a.db_id.clone()),
            Some(svc.default_db_id.clone()),
            "the database that was syncing is active again"
        );
        assert!(
            svc.active
                .lock()
                .await
                .as_ref()
                .and_then(|a| a.cancel.clone())
                .is_none_or(|c| !c.is_cancelled()),
            "not the session that was cancelled as it began while paused"
        );
        assert!(
            svc.active
                .lock()
                .await
                .as_ref()
                .is_some_and(|a| a.cancel.is_some()),
            "a session was started for the bound database"
        );
        assert_ne!(
            svc.status_tx.borrow().detail,
            super::super::update_gate::PAUSED_DETAIL
        );
        let again = svc
            .session_registrar()
            .begin(svc.default_db_id.clone(), "tenant_demo".into())
            .await;
        assert!(!again.is_cancelled(), "sync runs again after the release");
        let twice = svc
            .release_update_hold(Request::new(ReleaseUpdateHoldRequest {}))
            .await
            .expect("release answers")
            .into_inner();
        assert!(!twice.released, "nothing was paused any more");
        svc.deactivate_locked().await;
    }

    #[tokio::test]
    async fn an_update_pause_ends_by_itself_after_its_hold() {
        let (svc, _dir) = make_test_svc().await;
        svc.prepare_for_update(Request::new(PrepareForUpdateRequest {
            timeout_secs: 1,
            hold_secs: 1,
        }))
        .await
        .expect("prepare answers");
        let paused = svc
            .session_registrar()
            .begin(svc.default_db_id.clone(), "tenant_demo".into())
            .await;
        assert!(paused.is_cancelled());
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let resumed = svc
            .session_registrar()
            .begin(svc.default_db_id.clone(), "tenant_demo".into())
            .await;
        assert!(
            !resumed.is_cancelled(),
            "the pause ended by itself after its hold"
        );
    }

    #[tokio::test]
    async fn prepare_for_update_reports_a_session_that_did_not_end_in_time() {
        let (svc, _dir) = make_test_svc().await;
        svc.update_gate.spawn(std::future::pending());
        let answer = svc
            .prepare_for_update(Request::new(PrepareForUpdateRequest {
                timeout_secs: 1,
                hold_secs: 0,
            }))
            .await
            .expect("prepare answers")
            .into_inner();
        assert!(!answer.drained);
        assert!(answer.saved, "the states are saved either way");
        assert!(answer.waited_ms >= 1000);
    }
}
