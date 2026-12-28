//! The first-sync confirmation (ADR-096 section 5, "First sync needs confirmation").
//!
//! Binding a workspace never pushes the person's local content until the person
//! confirms. A freshly bound database therefore does not start its sync session:
//! the session's launch data is parked here, the status stream reports
//! `AWAITING_FIRST_SYNC_CONFIRMATION` with the workspace name and the number of
//! nodes the first push would share, and `ConfirmFirstSync` starts the session
//! with `sync_enabled` set.
//!
//! When the database being published is the owner's own existing one, the same
//! confirmation also attributes the work in it: a local database records no
//! author, and everything in the database an owner publishes was written by that
//! owner. The prompt then carries the owner's name and email to prefill a form,
//! `ConfirmFirstSync` must carry them back, and the confirmation saves them on the
//! owner's person and fills every blank author with that person before the session
//! starts, so nothing is sent unattributed. A new empty database and a member's
//! joined database are never filled.
//!
//! Declining or closing the prompt is not calling `ConfirmFirstSync`: the database
//! stays bound, nothing is pushed, and the prompt comes back the next time the
//! daemon starts the session.

use std::sync::Arc;

use nodespace_core::{NodeService, NodeUpdate};
use nodespace_sync::state::SyncStateManager;
use serde_json::{json, Value};
use tokio::sync::{watch, Mutex};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use super::{spawn_orchestrator, OrchestratorHandles, SyncConfig};
use crate::pb::sync_status_event::State as PbState;
use crate::pb::{FirstSyncPrompt, OwnerDetails, SyncStatusEvent};

/// Everything `spawn_orchestrator` needs, held until the person confirms.
pub struct Launch {
    pub handles: OrchestratorHandles,
    pub node_service: Arc<NodeService>,
    pub config: SyncConfig,
    /// The session's cancel token (from `SessionRegistrar::begin`).
    pub child: CancellationToken,
    /// The signed-in person's email for the status event; empty when unknown.
    pub user_email: String,
}

struct Pending {
    launch: Launch,
}

/// Why a confirmation could not start the session.
#[derive(Debug, PartialEq, Eq)]
pub enum ConfirmError {
    /// No first sync is waiting for confirmation.
    NothingPending,
    /// The session that was waiting ended (sign-out, a database switch): the
    /// person has to sign in again.
    SessionEnded,
    /// The consent flag could not be written, or the owner's attribution failed.
    Failed(String),
    /// This confirmation attributes existing work to the owner and the first name,
    /// last name or email is missing or not an address. Nothing was changed and the
    /// confirmation is still waiting.
    DetailsRequired(String),
}

/// What `start_or_await` did.
#[derive(Debug, PartialEq, Eq)]
pub enum Started {
    /// The database had already been confirmed: the session is running.
    Running,
    /// The session is held for the person's confirmation.
    AwaitingConfirmation,
}

/// An unreadable consent flag means NOT confirmed: the safe direction is to ask.
fn flag_means_confirmed<E: std::fmt::Display>(flag: Result<bool, E>) -> bool {
    flag.unwrap_or_else(|e| {
        warn!(error = %e, "first sync: reading sync_enabled failed; asking for confirmation");
        false
    })
}

/// Whether confirming this launch publishes the owner's own existing database: the
/// person the session is signed in as is the database's own (local) person. A member's
/// database holds a seeded person that is never the one they are bound to, and a
/// database a sign-in creates is confirmed at bind and never waits here.
async fn publishes_owners_database(ns: &NodeService, sync_state: &Mutex<SyncStateManager>) -> bool {
    let bound = sync_state
        .lock()
        .await
        .bound_person_id()
        .map(str::to_string);
    let local = super::bind::local_person(ns).await.ok().flatten();
    matches!((bound, local), (Some(bound), Some(local)) if bound == local.id)
}

fn person_text(person: &nodespace_core::Node, key: &str) -> String {
    person
        .properties
        .get("person")
        .and_then(|p| p.get(key))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

/// What the form is prefilled with: the name and email the owner's person already
/// holds, and the signed-in email when the person has none.
async fn owner_prefill(ns: &NodeService, signed_in_email: &str) -> OwnerDetails {
    let person = super::bind::local_person(ns).await.ok().flatten();
    let held = |key: &str| {
        person
            .as_ref()
            .map(|p| person_text(p, key))
            .unwrap_or_default()
    };
    let email = held("email");
    OwnerDetails {
        first_name: held("first_name"),
        last_name: held("last_name"),
        email: if email.is_empty() {
            signed_in_email.to_string()
        } else {
            email
        },
    }
}

/// The details the person gave, trimmed, or why they cannot be used. All three are
/// required, and the email must look like an address (core's person rule).
pub(crate) fn checked_details(given: Option<&OwnerDetails>) -> Result<OwnerDetails, String> {
    let Some(given) = given else {
        return Err("Enter your first name, last name and email to continue.".to_string());
    };
    let details = OwnerDetails {
        first_name: given.first_name.trim().to_string(),
        last_name: given.last_name.trim().to_string(),
        email: given.email.trim().to_string(),
    };
    if details.first_name.is_empty() {
        return Err("Enter your first name to continue.".to_string());
    }
    if details.last_name.is_empty() {
        return Err("Enter your last name to continue.".to_string());
    }
    if details.email.is_empty() {
        return Err("Enter your email to continue.".to_string());
    }
    if !(details.email.contains('@') && details.email.contains('.')) {
        return Err("Enter a valid email address.".to_string());
    }
    Ok(details)
}

/// Save the owner's details on their person and link every blank author to them.
/// Run once, after the owner confirmed and before the session sends anything; a second
/// run finds nothing blank. The person edit is the database's own bookkeeping, so it
/// names no author.
pub(crate) async fn attribute_existing_work(
    ns: &Arc<NodeService>,
    sync_state: &Mutex<SyncStateManager>,
    details: &OwnerDetails,
) -> anyhow::Result<nodespace_core::db::FilledAuthors> {
    let person = sync_state
        .lock()
        .await
        .bound_person_id()
        .map(str::to_string)
        .ok_or_else(|| anyhow::anyhow!("no person is bound to this database"))?;
    let local = crate::write_author::as_the_daemon(ns);
    let node = local
        .get_node(&person)
        .await?
        .ok_or_else(|| anyhow::anyhow!("the owner's person is gone"))?;
    let unchanged = person_text(&node, "first_name") == details.first_name
        && person_text(&node, "last_name") == details.last_name
        && person_text(&node, "email") == details.email;
    if !unchanged {
        local
            .update_node(
                &person,
                node.version,
                NodeUpdate::new().with_properties(json!({ "person": {
                    "first_name": details.first_name,
                    "last_name": details.last_name,
                    "email": details.email,
                }})),
            )
            .await?;
    }
    Ok(ns.fill_blank_authors(&person).await?)
}

/// The parked launch of an unconfirmed first sync, shared by every path that
/// would start a session (sign-in, database switch, daemon start).
#[derive(Clone)]
pub struct FirstSyncGate {
    pending: Arc<Mutex<Option<Pending>>>,
    status_tx: watch::Sender<SyncStatusEvent>,
}

impl FirstSyncGate {
    pub fn new(status_tx: watch::Sender<SyncStatusEvent>) -> Self {
        Self {
            pending: Arc::new(Mutex::new(None)),
            status_tx,
        }
    }

    /// Start the session when the database's first sync is already confirmed
    /// (`sync_enabled`); otherwise park it and ask. An unreadable flag counts as
    /// unconfirmed: the safe direction is to withhold.
    pub async fn start_or_await(&self, launch: Launch) -> Started {
        let confirmed = flag_means_confirmed(
            crate::sync_settings::get_sync_enabled(&launch.node_service).await,
        );
        if confirmed {
            self.pending.lock().await.take();
            spawn_orchestrator(
                launch.handles,
                launch.node_service,
                launch.config,
                self.status_tx.clone(),
                launch.child,
            );
            return Started::Running;
        }

        let workspace_name = launch
            .handles
            .sync_state
            .lock()
            .await
            .workspace_name()
            .map(str::to_string)
            .unwrap_or_else(|| launch.config.schema.clone());
        let node_count = match super::bind::count_nodes_to_share(
            &launch.node_service,
            &launch.handles.sync_state,
        )
        .await
        {
            Ok(n) => n,
            Err(e) => {
                warn!(error = %e, "first sync: counting the nodes to share failed");
                0
            }
        };
        let owner_details =
            if publishes_owners_database(&launch.node_service, &launch.handles.sync_state).await {
                Some(owner_prefill(&launch.node_service, &launch.user_email).await)
            } else {
                None
            };
        let _ = self.status_tx.send(SyncStatusEvent {
            state: PbState::AwaitingFirstSyncConfirmation as i32,
            detail: format!("Confirm the first sync of {workspace_name}"),
            user_email: launch.user_email.clone(),
            first_sync: Some(FirstSyncPrompt {
                workspace_name,
                node_count,
                owner_details,
            }),
            ..Default::default()
        });
        info!(
            node_count,
            "first sync: waiting for the person's confirmation; nothing is pushed"
        );
        *self.pending.lock().await = Some(Pending { launch });
        Started::AwaitingConfirmation
    }

    /// The person confirmed: opt the database into pushing and start its session.
    /// When the confirmation publishes the owner's own database, `details` (their name
    /// and email) are required and every blank author is linked to them first.
    pub async fn confirm(&self, details: Option<&OwnerDetails>) -> Result<(), ConfirmError> {
        let mut slot = self.pending.lock().await;
        let Some(parked) = slot.as_ref() else {
            return Err(ConfirmError::NothingPending);
        };
        let attributing = publishes_owners_database(
            &parked.launch.node_service,
            &parked.launch.handles.sync_state,
        )
        .await;
        let checked = if attributing {
            Some(checked_details(details).map_err(ConfirmError::DetailsRequired)?)
        } else {
            None
        };
        let Some(pending) = slot.take() else {
            return Err(ConfirmError::NothingPending);
        };
        let still_bound = matches!(
            crate::sync_settings::get_bound_tenant(&pending.launch.node_service).await,
            Ok(Some((schema, _))) if schema == pending.launch.config.schema
        );
        if pending.launch.child.is_cancelled() || !still_bound {
            return Err(ConfirmError::SessionEnded);
        }
        if let Some(details) = &checked {
            // Before anything is sent. A failure leaves the confirmation waiting.
            if let Err(e) = attribute_existing_work(
                &pending.launch.node_service,
                &pending.launch.handles.sync_state,
                details,
            )
            .await
            {
                let msg = format!("{e:#}");
                *slot = Some(pending);
                return Err(ConfirmError::Failed(msg));
            }
        }
        if let Err(e) =
            crate::sync_settings::set_sync_enabled(&pending.launch.node_service, true).await
        {
            let msg = e.to_string();
            *slot = Some(pending);
            return Err(ConfirmError::Failed(msg));
        }
        let Launch {
            handles,
            node_service,
            config,
            child,
            ..
        } = pending.launch;
        spawn_orchestrator(handles, node_service, config, self.status_tx.clone(), child);
        Ok(())
    }

    /// Forget a parked first sync (sign-out, a database switch, an unbind).
    pub async fn clear(&self) {
        self.pending.lock().await.take();
    }

    /// Is a first sync waiting for confirmation?
    pub async fn is_pending(&self) -> bool {
        self.pending.lock().await.is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unreadable_consent_flag_is_not_confirmed() {
        assert!(flag_means_confirmed::<String>(Ok(true)));
        assert!(!flag_means_confirmed::<String>(Ok(false)));
        assert!(!flag_means_confirmed(Err("db closed".to_string())));
    }
}
