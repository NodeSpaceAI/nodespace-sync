//! The AI-chat policy at run time (ADR-085 §2, §4, §5).
//!
//! While a sync session is live one task keeps the daemon's view of the member's "Sync
//! AI chats" setting true to the cloud row:
//!
//! - it READS the row when the session connects and then every [`POLL_INTERVAL`] (the
//!   table is not published to Realtime), publishing the value to every chat gate. A row
//!   that cannot be read leaves the gates blocking (fail-closed);
//! - it makes sure the member's private collection exists in the cloud (the cloud gate
//!   accepts a chat only inside one) and records its id;
//! - on every change to ON (from off or from unread) it records the chats created in
//!   this database, fetches every chat row the member can see without the pull cursor,
//!   applies them through the normal pull path, and kicks the push sweep, which uploads
//!   the chats that were created here.
//!
//! The setter (`SetChatSync`) and the getter live in the gRPC service, but the work is
//! done HERE, on the live session's own sync state: the service sends a command through
//! [`ChatPolicyHub`] and waits for the answer. With no live session there is no task to
//! take the command, and the call fails with "not connected" without touching anything.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context};
use nodespace_core::NodeService;
use nodespace_sync::chat_policy::{ChatGate, SettingState};
use nodespace_sync::chat_sync::{
    ensure_private_collection, fetch_chat_rows, lift_chats_to_root, record_local_chats,
    uploadable_chats, verify_private_collection, ChatRows, PreferenceClient, PreferenceError,
};
use nodespace_sync::echo::EchoGuard;
use nodespace_sync::pull::supabase::RemoteApply;
use nodespace_sync::push::postgrest::{PostgrestConfig, PostgrestWriter};
use nodespace_sync::state::SyncStateManager;
use tokio::sync::{mpsc, oneshot, watch, Mutex};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use super::apply::{apply_change, EdgeCache, OrderCache};
use super::identity::jwt_subject;
use super::SyncConfig;

/// How often the cloud row is read while the session is live.
pub const POLL_INTERVAL: Duration = Duration::from_secs(60);

/// How soon a failed step is tried again.
pub const RETRY_INTERVAL: Duration = Duration::from_secs(15);

/// How soon a failed check of the recorded private collection is tried again.
const VERIFY_BACKOFF: Duration = Duration::from_secs(300);

/// How often a check that keeps failing is reported.
const VERIFY_WARN_EVERY: Duration = Duration::from_secs(1800);

/// How long a getter or setter waits for the live session's task to answer. A setter
/// makes up to three cloud calls of 30 s each at worst, so the wait is longer.
const COMMAND_TIMEOUT: Duration = Duration::from_secs(100);

/// The longest the setter's cloud write can take (one request with a 30 s timeout), with
/// margin: the write may start only this long before the caller's wait ends.
const WRITE_BUDGET: Duration = Duration::from_secs(35);

/// What the getter and setter report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatSyncSnapshot {
    pub value: SettingState,
    /// Chats created in this database and not yet in the cloud: what switching on
    /// uploads first (ADR-085 §5).
    pub upload_count: u64,
    /// Is the member's private collection ready?
    pub collection_ready: bool,
    pub workspace_name: String,
}

/// Why a setter or getter did not complete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChatSyncError {
    /// No live, confirmed session to act through.
    NotConnected,
    /// The session did not answer in time. A switch whose cloud write could no longer
    /// finish inside the wait is not written at all, and a command whose caller gave up
    /// is dropped, not run later; the setting is as it was.
    TimedOut,
    /// Switching on needs the person to confirm the number of chats to upload; `count`
    /// is the number now.
    ConfirmationRequired { count: u64 },
    /// The cloud or the network refused or failed; nothing changed.
    Cloud { permission: bool, message: String },
    /// Something local failed; nothing was written to the cloud.
    Local(String),
}

enum Command {
    Get {
        reply: oneshot::Sender<ChatSyncSnapshot>,
    },
    Set {
        enabled: bool,
        confirmed_upload_count: u64,
        /// The last instant the cloud write may start: after it the caller's own wait
        /// ([`COMMAND_TIMEOUT`]) could end before the write does.
        write_by: tokio::time::Instant,
        reply: oneshot::Sender<Result<ChatSyncSnapshot, ChatSyncError>>,
    },
}

type CommandSlot = Arc<std::sync::Mutex<Option<mpsc::Sender<Command>>>>;

/// The doorway between the gRPC service and the live session's policy task. One per
/// daemon; the single active session's task registers itself while it runs.
#[derive(Clone, Default)]
pub struct ChatPolicyHub {
    slot: CommandSlot,
}

/// Registration of one task; dropping it (the task ended or was aborted) closes the door.
struct Registration {
    slot: CommandSlot,
    sender: mpsc::Sender<Command>,
}

impl Drop for Registration {
    fn drop(&mut self) {
        if let Ok(mut slot) = self.slot.lock() {
            // Only close the door this registration opened: a newer task may have
            // registered already.
            if slot.as_ref().is_some_and(|s| s.same_channel(&self.sender)) {
                *slot = None;
            }
        }
    }
}

impl ChatPolicyHub {
    fn register(&self) -> (mpsc::Receiver<Command>, Registration) {
        let (tx, rx) = mpsc::channel(4);
        if let Ok(mut slot) = self.slot.lock() {
            *slot = Some(tx.clone());
        }
        (
            rx,
            Registration {
                slot: self.slot.clone(),
                sender: tx,
            },
        )
    }

    fn sender(&self) -> Option<mpsc::Sender<Command>> {
        self.slot.lock().ok().and_then(|s| s.clone())
    }

    /// Send one command and wait for its answer, all within [`COMMAND_TIMEOUT`]. A command
    /// whose caller gave up is dropped by the task instead of being run late.
    async fn ask<T>(
        &self,
        make: impl FnOnce(oneshot::Sender<T>) -> Command,
    ) -> Result<T, ChatSyncError> {
        let tx = self.sender().ok_or(ChatSyncError::NotConnected)?;
        let (reply, rx) = oneshot::channel();
        let exchange = async {
            tx.send(make(reply))
                .await
                .map_err(|_| ChatSyncError::NotConnected)?;
            rx.await.map_err(|_| ChatSyncError::NotConnected)
        };
        tokio::time::timeout(COMMAND_TIMEOUT, exchange)
            .await
            .map_err(|_| ChatSyncError::TimedOut)?
    }

    /// The current setting and what switching on would upload.
    pub async fn get(&self) -> Result<ChatSyncSnapshot, ChatSyncError> {
        self.ask(|reply| Command::Get { reply }).await
    }

    /// Switch the setting. Turning it on needs `confirmed_upload_count` to equal the
    /// number of chats the first upload would send.
    pub async fn set(
        &self,
        enabled: bool,
        confirmed_upload_count: u64,
    ) -> Result<ChatSyncSnapshot, ChatSyncError> {
        let write_by = tokio::time::Instant::now() + COMMAND_TIMEOUT - WRITE_BUDGET;
        self.ask(|reply| Command::Set {
            enabled,
            confirmed_upload_count,
            write_by,
            reply,
        })
        .await?
    }
}

/// A session is about to build its gates: whatever an earlier session read, or an earlier
/// identity on this database, is forgotten. Every gate starts unread (blocking) and the
/// policy task's first successful read is what opens it.
pub(super) async fn begin_session(sync_state: &Arc<Mutex<SyncStateManager>>) {
    sync_state.lock().await.set_sync_ai_chats_unreadable();
}

/// Everything the policy task needs from the session.
pub struct ChatPolicyTask {
    pub config: SyncConfig,
    pub sync_state: Arc<Mutex<SyncStateManager>>,
    /// The database's store, tagged as the sync service so applied rows are not echoed.
    pub local: Arc<NodeService>,
    pub gate: ChatGate,
    pub echo: Arc<EchoGuard>,
    /// The live access token (rotated by the in-session refresh).
    pub token_rx: watch::Receiver<String>,
    pub hub: ChatPolicyHub,
    /// Bumped to run the push sweep now.
    pub sweep_kick: watch::Sender<u64>,
    pub cancel: CancellationToken,
    /// What the workspace accepts on the wire; the private collection goes in under the
    /// name it accepts.
    pub typed_wire: nodespace_sync::typed_wire::TypedWire,
}

/// What one read of the cloud row concluded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Read {
    On,
    Off,
    /// Could not be read: the gates block.
    Unreadable,
}

impl ChatPolicyTask {
    fn jwt(&self) -> String {
        self.token_rx.borrow().clone()
    }

    fn client(&self) -> Result<PreferenceClient, PreferenceError> {
        PreferenceClient::new(
            &self.config.base_url,
            &self.config.anon_key,
            &self.config.schema,
        )
    }

    fn writer(&self) -> PostgrestWriter {
        PostgrestWriter::new(
            PostgrestConfig::new(
                self.config.base_url.clone(),
                self.config.anon_key.clone(),
                self.config.schema.clone(),
            )
            .with_typed_wire(self.typed_wire.clone()),
            self.echo.clone(),
        )
        .with_chat_gate(self.gate.clone())
        .with_built_in_gate(nodespace_sync::built_in_policy::BuiltInGate::new(
            self.local.clone(),
        ))
    }

    /// Read the member's row and publish the value to every gate. Any failure leaves
    /// the gates blocking.
    pub async fn refresh(&self) -> Read {
        let jwt = self.jwt();
        let Some(uid) = jwt_subject(&jwt) else {
            self.sync_state.lock().await.set_sync_ai_chats_unreadable();
            return Read::Unreadable;
        };
        let read = match self.client() {
            Ok(client) => client.read(&jwt, &uid).await,
            Err(e) => Err(e),
        };
        match read {
            Ok(on) => {
                let mut st = self.sync_state.lock().await;
                let changed = st.sync_ai_chats() != Some(on);
                st.set_sync_ai_chats(on);
                if changed {
                    if let Err(e) = st.save() {
                        warn!(error = %e, "chat policy: saving the cached setting failed");
                    }
                }
                if on {
                    Read::On
                } else {
                    Read::Off
                }
            }
            Err(e) => {
                if !super::note_if_jwt_expired(&self.sync_state, &e.to_string()).await {
                    warn!(error = %e, "chat policy: the setting cannot be read; chats stay on the device");
                }
                self.sync_state.lock().await.set_sync_ai_chats_unreadable();
                Read::Unreadable
            }
        }
    }

    /// Create (or find) the member's private collection in the cloud and record it.
    /// A no-op once recorded or when this database has not bound a person yet.
    pub async fn ensure_collection(&self) -> anyhow::Result<()> {
        if self.gate.private_collection().is_some() {
            return Ok(());
        }
        // Until the workspace reports the type family the collection is not created
        // (it could be open to every member there). That is a wait, not a failure: the
        // probe runs once per session, so there is nothing to retry before then.
        if !self.typed_wire.is_upgraded() {
            return Ok(());
        }
        // Nothing is written to the workspace before the person agreed to sync: the
        // collection waits for the consent flag like every other push.
        if !crate::sync_settings::get_sync_enabled(&self.local)
            .await
            .unwrap_or(false)
        {
            return Ok(());
        }
        let Some(person) = self
            .sync_state
            .lock()
            .await
            .bound_person_id()
            .map(str::to_string)
        else {
            return Ok(());
        };
        let owner = self
            .local
            .get_node(&person)
            .await
            .ok()
            .flatten()
            .map(|n| n.content)
            .unwrap_or_default();
        let jwt = self.jwt();
        let uid = jwt_subject(&jwt).context("the session token names no user")?;
        let reader = self.client().map_err(|e| anyhow!("{e}"))?;
        let id = ensure_private_collection(&self.writer(), &reader, &jwt, &uid, &person, &owner)
            .await
            .context("create the private collection")?;
        let mut st = self.sync_state.lock().await;
        st.chat_sync_setting().set_private_collection(Some(&id));
        st.save().context("save the private collection id")?;
        info!(collection = %id, "chat policy: the private collection is ready");
        Ok(())
    }

    /// Check once that the recorded private collection is still a collection of this
    /// member's, and repair its type if another type crept in. A no-op when none is
    /// recorded, no person is bound or the workspace is not known to be typed.
    /// Returns `true` when the collection was checked, `false` when there was nothing to
    /// check or it was not the time (no collection recorded, the workspace not typed,
    /// sync not agreed to, or no usable session token).
    pub async fn verify_collection(&self) -> anyhow::Result<bool> {
        if self.gate.private_collection().is_none() || !self.typed_wire.is_upgraded() {
            return Ok(false);
        }
        if !crate::sync_settings::get_sync_enabled(&self.local)
            .await
            .unwrap_or(false)
        {
            return Ok(false);
        }
        let Some(person) = self
            .sync_state
            .lock()
            .await
            .bound_person_id()
            .map(str::to_string)
        else {
            return Ok(false);
        };
        let jwt = self.jwt();
        let Some(uid) = jwt_subject(&jwt) else {
            return Ok(false);
        };
        let reader = self.client().map_err(|e| anyhow!("{e}"))?;
        verify_private_collection(&self.writer(), &reader, &jwt, &uid, &person).await?;
        Ok(true)
    }

    /// Fetch every chat row the member can see, without the cursor, and apply it
    /// through the normal pull path.
    pub async fn fetch_and_apply(&self) -> anyhow::Result<usize> {
        let rows: ChatRows = fetch_chat_rows(
            &self.config.base_url,
            &self.config.anon_key,
            &self.config.schema,
            &self.jwt(),
        )
        .await?;
        apply_chat_rows(&self.local, &self.sync_state, &self.gate, rows).await
    }

    /// The switch-on work: record the chats created here, fetch and apply the cloud's
    /// chats. The push sweep is kicked by the caller once this succeeds.
    async fn on_switched_on(&self) -> anyhow::Result<()> {
        let recorded = record_local_chats(&self.local, &self.sync_state)
            .await
            .context("record the chats created in this database")?;
        let applied = self.fetch_and_apply().await?;
        info!(recorded, applied, "chat policy: chat sync is on");
        Ok(())
    }

    /// The current setting and what switching on would upload.
    async fn snapshot(&self) -> ChatSyncSnapshot {
        let upload_count = match uploadable_chats(&self.local, &self.sync_state).await {
            Ok(chats) => chats.len() as u64,
            Err(e) => {
                warn!(error = %e, "chat policy: counting the chats to upload failed");
                0
            }
        };
        ChatSyncSnapshot {
            value: self.gate.setting().state(),
            upload_count,
            // Ready means chats can be sent now: the collection is recorded AND the
            // workspace has reported the type family (the writer holds chats back until
            // it has, and the recorded id is trusted until `verify_collection` runs).
            collection_ready: self.gate.private_collection().is_some()
                && self.typed_wire.is_upgraded(),
            workspace_name: self
                .sync_state
                .lock()
                .await
                .workspace_name()
                .map(str::to_string)
                .unwrap_or_else(|| self.config.schema.clone()),
        }
    }

    /// Has the person not consented to sync yet?
    async fn sync_enabled_missing(&self) -> bool {
        !crate::sync_settings::get_sync_enabled(&self.local)
            .await
            .unwrap_or(false)
    }

    /// A failed row write. A switch-off had blocked the gates for the write; an off or
    /// unreadable setting is put back as it was, so it never becomes on. A prior on is NOT
    /// put back on trust: an error does not say whether the write landed (a timeout or a
    /// dropped connection after the commit), so the gates stay blocked and the row is read
    /// at once; they reopen only if it still reads on.
    async fn restore_after_failed_write(
        &self,
        enabled: bool,
        before: SettingState,
        e: PreferenceError,
    ) -> ChatSyncError {
        if !enabled {
            match before {
                SettingState::Off => self.sync_state.lock().await.set_sync_ai_chats(false),
                SettingState::Unknown => {
                    self.sync_state.lock().await.set_sync_ai_chats_unreadable()
                }
                SettingState::On => {
                    self.sync_state.lock().await.set_sync_ai_chats_unreadable();
                    self.refresh().await;
                }
            }
        }
        ChatSyncError::Cloud {
            permission: matches!(&e, PreferenceError::Status { status, .. } if *status == 401 || *status == 403),
            message: e.to_string(),
        }
    }

    /// Switch the setting (ADR-085 §4). The cloud row is written only after everything
    /// that can fail locally has passed and, for ON, the person confirmed the upload.
    /// When the write fails an off or unreadable setting is put back as it was; a prior on
    /// stays blocked unless the next refresh finds it on. A write whose response failed
    /// may still have landed, and that refresh settles it.
    ///
    /// `still_wanted` is asked right before the cloud write: when the caller has given up
    /// or the wait would end before the write could, nothing is written and the setting
    /// stays as it was, so a caller told `TimedOut` never finds the change made anyway.
    async fn set(
        &self,
        enabled: bool,
        confirmed_upload_count: u64,
        still_wanted: impl Fn() -> bool,
    ) -> Result<ChatSyncSnapshot, ChatSyncError> {
        let jwt = self.jwt();
        let uid = jwt_subject(&jwt).ok_or(ChatSyncError::NotConnected)?;
        let mut chats_to_lift = Vec::new();
        let before = self.gate.setting().state();
        if enabled {
            if self.gate.allows_chats() {
                return Ok(self.snapshot().await);
            }
            if self.sync_enabled_missing().await {
                return Err(ChatSyncError::NotConnected);
            }
            record_local_chats(&self.local, &self.sync_state)
                .await
                .map_err(|e| ChatSyncError::Local(format!("{e:#}")))?;
            let chats = uploadable_chats(&self.local, &self.sync_state)
                .await
                .map_err(|e| ChatSyncError::Local(format!("{e:#}")))?;
            let count = chats.len() as u64;
            if confirmed_upload_count != count {
                return Err(ChatSyncError::ConfirmationRequired { count });
            }
            self.ensure_collection()
                .await
                .map_err(|e| ChatSyncError::Cloud {
                    permission: false,
                    message: format!("{e:#}"),
                })?;
            if self.gate.private_collection().is_none() || !self.typed_wire.is_upgraded() {
                return Err(ChatSyncError::Local(
                    if self.typed_wire.is_upgraded() {
                        "this database has not bound a person to the workspace yet"
                    } else {
                        "the workspace has not reported that it restricts private collections yet"
                    }
                    .to_string(),
                ));
            }
            chats_to_lift = chats;
        } else {
            // Stop at once: the gates block while the row is being written. If the write
            // fails they go back to off or unreadable as before; a prior on reopens only
            // if the next refresh finds the row on.
            self.sync_state.lock().await.set_sync_ai_chats_unreadable();
        }
        let client = match self.client() {
            Ok(c) => c,
            Err(e) => return Err(self.restore_after_failed_write(enabled, before, e).await),
        };
        if !still_wanted() {
            // Nothing was written: put the gates back as they were (a prior on is read
            // again, as after a write that failed).
            let gave_up = PreferenceError::Transport("the caller stopped waiting".into());
            self.restore_after_failed_write(enabled, before, gave_up)
                .await;
            return Err(ChatSyncError::TimedOut);
        }
        if let Err(e) = client.write(&jwt, &uid, enabled).await {
            return Err(self.restore_after_failed_write(enabled, before, e).await);
        }
        {
            let mut st = self.sync_state.lock().await;
            st.set_sync_ai_chats(enabled);
            if let Err(e) = st.save() {
                warn!(error = %e, "chat policy: saving the cached setting failed");
            }
        }
        // The row is written: file the chats at the root (only a root holds a member_of
        // edge). A failure here leaves the chats where they are and is retried by the
        // next switch-on; it does not undo the setting.
        if let Err(e) = lift_chats_to_root(&self.local, &chats_to_lift).await {
            warn!(error = %format!("{e:#}"), "chat policy: moving chats to the root failed");
        }
        Ok(self.snapshot().await)
    }

    /// The task body. Returns when cancelled.
    pub async fn run(self) {
        let (mut commands, _registration) = self.hub.register();
        // Unread at start whatever the cell holds, so a value that is already ON (the
        // setter ran before this session connected) still owes the switch-on fetch.
        let mut previous = SettingState::Unknown;
        let mut switch_on_owed = false;
        let mut recorded_once = false;
        let mut sweep_owed = false;
        let mut untyped_noted = false;
        let mut untyped_passes = 0u32;
        let mut untyped_waiting_noted = false;
        let mut collection_verified = false;
        let mut next_verify: Option<tokio::time::Instant> = None;
        let mut last_verify_warn: Option<tokio::time::Instant> = None;
        // Consecutive failed switch-on passes: the pause between them grows (as the
        // type-family wait does) and the failure is reported rarely, not every pass.
        let mut switch_on_failures: u32 = 0;
        let mut last_switch_on_warn: Option<tokio::time::Instant> = None;
        loop {
            if self.cancel.is_cancelled() {
                return;
            }
            let read = self.refresh().await;
            let state = self.gate.setting().state();
            if state == SettingState::On && previous != SettingState::On {
                switch_on_owed = true;
            }
            if state != SettingState::On || previous != SettingState::On {
                // A toggle starts the switch-on backoff over.
                switch_on_failures = 0;
                last_switch_on_warn = None;
            }
            // An unreadable pass counts: chat changes from the cloud were dropped while the
            // setting could not be read, so coming back to on owes the fetch again.
            previous = state;
            let mut retry = read == Read::Unreadable;
            let mut untyped_wait: Option<Duration> = None;

            // The private collection is created for every member at their first
            // session (ADR-085 §2), whatever the setting says.
            let had_collection = self.gate.private_collection().is_some();
            if let Err(e) = self.ensure_collection().await {
                warn!(error = %e, "chat policy: the private collection is not ready");
                retry = true;
            }
            if !self.typed_wire.is_upgraded() {
                if !untyped_noted {
                    untyped_noted = true;
                    info!("chat policy: the workspace has not reported the type family; the private collection waits for it");
                }
            } else if !had_collection && self.gate.private_collection().is_some() {
                // Created or checked by `ensure_collection` in this very pass.
                collection_verified = true;
            } else if !collection_verified
                && self.gate.private_collection().is_some()
                && next_verify.is_none_or(|t| tokio::time::Instant::now() >= t)
            {
                match self.verify_collection().await {
                    Ok(done) => collection_verified = done,
                    Err(e) => {
                        // A check that keeps failing is tried again at a slow pace and
                        // reported rarely; chats stay gated on the recorded collection.
                        let now = tokio::time::Instant::now();
                        next_verify = Some(now + VERIFY_BACKOFF);
                        if last_verify_warn.is_none_or(|t| now >= t + VERIFY_WARN_EVERY) {
                            last_verify_warn = Some(now);
                            warn!(error = %e, "chat policy: the private collection could not be checked");
                        }
                    }
                }
            }
            if !had_collection && self.gate.private_collection().is_some() {
                // Chats that were waiting for a collection can go now.
                sweep_owed = true;
            }

            // Record what was created here before any switch-on can need it.
            if !recorded_once {
                match record_local_chats(&self.local, &self.sync_state).await {
                    Ok(_) => recorded_once = true,
                    Err(e) => {
                        warn!(error = %e, "chat policy: recording local chats failed");
                        retry = true;
                    }
                }
            }

            if state == SettingState::On && self.gate.private_collection().is_some() {
                if switch_on_owed {
                    match self.on_switched_on().await {
                        Ok(()) => {
                            switch_on_owed = false;
                            switch_on_failures = 0;
                            sweep_owed = true;
                        }
                        Err(e) => {
                            switch_on_failures = switch_on_failures.saturating_add(1);
                            let now = tokio::time::Instant::now();
                            if last_switch_on_warn.is_none_or(|t| now >= t + VERIFY_WARN_EVERY) {
                                last_switch_on_warn = Some(now);
                                warn!(error = %format!("{e:#}"), "chat policy: switching on is not complete; trying again");
                            } else {
                                debug!(error = %format!("{e:#}"), "chat policy: switching on is not complete; trying again");
                            }
                            // `switch_on_owed` stays set: the grown pause below applies
                            // to this failure only, not to other steps' retries.
                        }
                    }
                }
                // The writer holds an admitted chat back until the workspace has reported
                // its type family, so a kick before that sends nothing and would be spent:
                // the sweep stays owed until the probe has answered. The collection id
                // recorded by an earlier session is trusted until `verify_collection`
                // has run in this one (the writer's own typed check is what protects the
                // first seconds).
                if sweep_owed && !switch_on_owed && self.typed_wire.is_upgraded() {
                    // Upload what is owed.
                    self.sweep_kick.send_modify(|g| *g = g.wrapping_add(1));
                    sweep_owed = false;
                }
                if self.typed_wire.is_upgraded() {
                    untyped_passes = 0;
                } else {
                    // Check again soon instead of waiting out the poll interval, and
                    // back off when the workspace never answers (an old schema).
                    untyped_passes = untyped_passes.saturating_add(1);
                    untyped_wait = Some(untyped_recheck_interval(untyped_passes));
                    if !untyped_waiting_noted {
                        untyped_waiting_noted = true;
                        info!("chat policy: chats wait for the workspace to report the type family; checking again with a growing pause");
                    }
                }
            } else if retry_for_missing_collection(state, self.typed_wire.is_upgraded()) {
                retry = true;
            }

            let wait = pass_wait(retry, switch_on_owed, switch_on_failures, untyped_wait);
            tokio::select! {
                _ = self.cancel.cancelled() => return,
                command = commands.recv() => match command {
                    Some(Command::Get { reply }) => {
                        if !reply.is_closed() {
                            let _ = reply.send(self.snapshot().await);
                        }
                    }
                    Some(Command::Set { enabled, confirmed_upload_count, write_by, reply }) => {
                        // A caller that gave up is not answered late with a change.
                        if !reply.is_closed() {
                            let result = self
                                .set(enabled, confirmed_upload_count, || {
                                    !reply.is_closed() && tokio::time::Instant::now() < write_by
                                })
                                .await;
                            let _ = reply.send(result);
                        }
                    }
                    None => return,
                },
                _ = tokio::time::sleep(wait) => {}
            }
        }
    }
}

/// The pause before the next pass. Another step's failure (`retry`) keeps the fixed
/// [`RETRY_INTERVAL`]; only a switch-on that keeps failing grows its own pause.
fn pass_wait(
    retry: bool,
    switch_on_owed: bool,
    switch_on_failures: u32,
    untyped_wait: Option<Duration>,
) -> Duration {
    if retry {
        RETRY_INTERVAL
    } else if switch_on_owed {
        if switch_on_failures == 0 {
            RETRY_INTERVAL
        } else {
            untyped_recheck_interval(switch_on_failures)
        }
    } else {
        untyped_wait.unwrap_or(POLL_INTERVAL)
    }
}

/// How long to wait before asking again whether the workspace has reported its type
/// family, after `passes` consecutive passes that found it had not: every
/// [`RETRY_INTERVAL`] for the first few (the probe normally answers within seconds of
/// connecting), then every minute, then every five minutes for a workspace that never
/// answers.
pub(crate) fn untyped_recheck_interval(passes: u32) -> Duration {
    match passes {
        0..=4 => RETRY_INTERVAL,
        5..=14 => Duration::from_secs(60),
        _ => Duration::from_secs(300),
    }
}

/// With chat sync on and no private collection yet: should the task try again soon? Not
/// while the workspace has not reported the type family: that is settled once per
/// session, so the normal cadence applies instead of a retry every few seconds.
fn retry_for_missing_collection(state: SettingState, typed: bool) -> bool {
    state == SettingState::On && typed
}

/// Apply fetched chat rows: the rows first, then the edges that touch them. Marks the
/// rows that converged as synced, like the reconnect replay does. Returns how many node
/// rows were applied.
pub(super) async fn apply_chat_rows(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    gate: &ChatGate,
    rows: ChatRows,
) -> anyhow::Result<usize> {
    if rows.is_empty() {
        return Ok(0);
    }
    let pending_edges = Arc::new(Mutex::new(Default::default()));
    let order_cache: OrderCache = Arc::new(Mutex::new(
        EdgeCache::persistent(sync_state)
            .await
            .with_chat_gate(gate.clone()),
    ));
    let apply_gate = sync_state.lock().await.apply_gate();
    let _step = apply_gate.lock().await;
    let _burst = ns.begin_batch_emit();
    let mut applied = 0usize;
    for change in rows.nodes {
        let synced = change.synced_node();
        let id = change.id().to_string();
        let result = apply_change(ns, &pending_edges, &order_cache, change)
            .await
            .map_err(|()| anyhow!("applying chat row {id} failed"))?;
        if let (Some((sid, cloud_v)), true) = (synced, result.converged) {
            // A row written here is marked at the version it landed at; a row that
            // already held the cloud's content is marked at its own version, so an
            // unchanged chat row is not taken for never synced and pushed back.
            let local_v = result.local_version.or(result.held_version);
            if let Some(local_v) = local_v {
                sync_state.lock().await.mark_synced(
                    &sid,
                    nodespace_sync::pull::supabase::synced_mark_version(
                        local_v.max(0) as u64,
                        cloud_v,
                    ),
                );
            }
        }
        applied += 1;
    }
    for change in rows.rels {
        let id = change.id().to_string();
        if let RemoteApply::RelUpsert { .. } = &change {
            apply_change(ns, &pending_edges, &order_cache, change)
                .await
                .map_err(|()| anyhow!("applying chat edge {id} failed"))?;
        }
    }
    Ok(applied)
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_grown_pause_applies_to_switch_on_failures_only() {
        // Another step failing keeps the fixed pause, whatever the switch-on did.
        assert_eq!(pass_wait(true, true, 9, None), RETRY_INTERVAL);
        assert_eq!(pass_wait(true, false, 0, None), RETRY_INTERVAL);
        // A switch-on that keeps failing grows its own pause.
        assert_eq!(pass_wait(false, true, 0, None), RETRY_INTERVAL);
        assert_eq!(pass_wait(false, true, 1, None), RETRY_INTERVAL);
        assert_eq!(pass_wait(false, true, 6, None), Duration::from_secs(60));
        assert_eq!(pass_wait(false, true, 20, None), Duration::from_secs(300));
        // Nothing owed: the poll interval (or the type-family wait).
        assert_eq!(pass_wait(false, false, 0, None), POLL_INTERVAL);
        assert_eq!(
            pass_wait(false, false, 0, Some(Duration::from_secs(5))),
            Duration::from_secs(5)
        );
    }

    use super::*;
    use nodespace_core::{CreateNodeParams, InsertPositionOwned, SqliteStore};
    use nodespace_sync::chat_sync::private_collection_id;
    use std::sync::Mutex as StdMutex;

    const PERSON: &str = "pppppppp-0000-0000-0000-000000000001";
    const UID: &str = "11111111-2222-3333-4444-555555555555";
    const PAGE: &str = "bbbbbbbb-0000-0000-0000-000000000001";
    const CHAT: &str = "cccccccc-0000-0000-0000-000000000001";
    const MSG: &str = "cccccccc-0000-0000-0000-000000000002";

    type Seen = Arc<StdMutex<Vec<(String, String, String)>>>;
    type Script = Arc<dyn Fn(&str, &str) -> (u16, String) + Send + Sync>;

    /// A scripted stand-in cloud: one request per connection, answers chosen by
    /// `(method, path)`. Returns its base URL and every request seen, in order.
    async fn scripted(script: Script) -> (String, Seen) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen: Seen = Arc::new(StdMutex::new(Vec::new()));
        let seen_srv = seen.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let script = script.clone();
                let seen = seen_srv.clone();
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
                    let len = head
                        .lines()
                        .find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            k.eq_ignore_ascii_case("content-length")
                                .then(|| v.trim().parse::<usize>().ok())?
                        })
                        .unwrap_or(0);
                    while buf.len() < head_end + len {
                        match sock.read(&mut tmp).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => buf.extend_from_slice(&tmp[..n]),
                        }
                    }
                    let mut line = head.lines().next().unwrap_or("").split_whitespace();
                    let method = line.next().unwrap_or("").to_string();
                    let path = line.next().unwrap_or("").to_string();
                    let body = String::from_utf8_lossy(&buf[head_end..]).to_string();
                    seen.lock()
                        .unwrap()
                        .push((method.clone(), path.clone(), body));
                    let (status, resp) = script(&method, &path);
                    let out = format!(
                        "HTTP/1.1 {status} Scripted\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp}",
                        resp.len()
                    );
                    let _ = sock.write_all(out.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        (format!("http://{addr}"), seen)
    }

    fn jwt() -> String {
        use base64::Engine as _;
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(format!(r#"{{"sub":"{UID}","role":"authenticated"}}"#));
        format!("hdr.{payload}.sig")
    }

    fn config(base: &str) -> SyncConfig {
        SyncConfig {
            base_url: base.to_string(),
            anon_key: "anon".into(),
            schema: "tenant_test".into(),
            collection: String::new(),
            user_id: "alice".into(),
            worker_host: "sync.test.invalid".into(),
            #[cfg(debug_assertions)]
            access_token: String::new(),
        }
    }

    /// A store holding a page and one chat (with a message) filed under the page.
    async fn store_with_a_chat(dir: &std::path::Path) -> Arc<NodeService> {
        let mut store = Arc::new(SqliteStore::new(dir.join("db")).await.unwrap());
        let ns = Arc::new(NodeService::new(&mut store).await.unwrap());
        for (id, ty, parent) in [
            (PAGE, "text", None),
            (CHAT, "ai-chat-native", Some(PAGE)),
            (MSG, "ai-chat-message", Some(CHAT)),
        ] {
            ns.create_node_with_parent(CreateNodeParams {
                id: Some(id.to_string()),
                node_type: ty.to_string(),
                content: "x".into(),
                parent_id: parent.map(str::to_string),
                position: InsertPositionOwned::End,
                properties: if ty == "ai-chat-native" {
                    serde_json::json!({ "agent": "nodespace" })
                } else {
                    serde_json::json!({})
                },
                lifecycle_status: None,
            })
            .await
            .unwrap();
        }
        ns
    }

    struct Fixture {
        task: ChatPolicyTask,
        seen: Seen,
        sweep_rx: watch::Receiver<u64>,
        _dir: tempfile::TempDir,
    }

    /// A policy task over a bound database holding one chat, against `script`.
    async fn fixture(script: Script) -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        let ns = store_with_a_chat(dir.path()).await;
        // The person agreed to sync (the first-sync confirmation set the flag).
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        let (base, seen) = scripted(script).await;
        let sync_state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        sync_state.lock().await.set_bound_person_id(PERSON, UID);
        let gate = ChatGate::new(sync_state.lock().await.chat_sync_setting(), ns.clone());
        let (_token_tx, token_rx) = watch::channel(jwt());
        let (sweep_kick, sweep_rx) = watch::channel(0u64);
        let task = ChatPolicyTask {
            config: config(&base),
            sync_state,
            local: ns,
            gate,
            echo: Arc::new(EchoGuard::new()),
            token_rx,
            hub: ChatPolicyHub::default(),
            sweep_kick,
            cancel: CancellationToken::new(),
            typed_wire: nodespace_sync::typed_wire::TypedWire::with_level(
                nodespace_sync::typed_wire::REQUIRED_LEVEL,
            ),
        };
        // Keep the token sender alive for the test by leaking nothing: the receiver
        // holds the last value after the sender drops.
        Fixture {
            task,
            seen,
            sweep_rx,
            _dir: dir,
        }
    }

    /// A cloud that accepts everything and answers the preference read with `pref`.
    fn cloud_with_pref(pref: &'static str) -> Script {
        Arc::new(move |method, path| {
            if method == "GET" && path.starts_with("/rest/v1/member_sync_preferences") {
                (200, pref.to_string())
            } else if method == "GET" {
                (200, "[]".to_string())
            } else {
                (201, String::new())
            }
        })
    }

    /// Wait for the spawned task to open its door.
    async fn registered(hub: &ChatPolicyHub) {
        for _ in 0..500 {
            if hub.sender().is_some() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the policy task never registered");
    }

    fn requests_to(seen: &Seen, needle: &str) -> Vec<(String, String, String)> {
        seen.lock()
            .unwrap()
            .iter()
            .filter(|(_, p, _)| p.contains(needle))
            .cloned()
            .collect()
    }

    /// The cloud row is the source of truth: a read publishes its value to the gate, and
    /// a row that cannot be read blocks chats even when a cached "on" is on disk.
    #[tokio::test]
    async fn the_cloud_value_is_published_and_an_unreadable_row_blocks_chats() {
        let script_pref = Arc::new(StdMutex::new((
            200u16,
            r#"[{"sync_ai_chats":true}]"#.to_string(),
        )));
        let shared = script_pref.clone();
        let script: Script = Arc::new(move |_, _| shared.lock().unwrap().clone());
        let f = fixture(script).await;
        // A cached "on" from an earlier session does nothing by itself.
        f.task.sync_state.lock().await.set_sync_ai_chats(true);
        f.task.gate.setting().set_unreadable();
        assert!(!f.task.gate.allows_chats());

        assert_eq!(f.task.refresh().await, Read::On);
        assert!(f.task.gate.allows_chats());

        *script_pref.lock().unwrap() = (200, "[]".to_string());
        assert_eq!(f.task.refresh().await, Read::Off, "no row is off");
        assert!(!f.task.gate.allows_chats());

        *script_pref.lock().unwrap() = (200, r#"[{"sync_ai_chats":true}]"#.to_string());
        assert_eq!(f.task.refresh().await, Read::On);
        *script_pref.lock().unwrap() = (500, "{}".to_string());
        assert_eq!(f.task.refresh().await, Read::Unreadable);
        assert!(
            !f.task.gate.allows_chats(),
            "an unreadable row blocks although the last read was on and the cache says on"
        );
        assert_eq!(
            f.task.sync_state.lock().await.sync_ai_chats(),
            Some(true),
            "the cache is only for display"
        );
    }

    /// No session token subject: nothing can be read, so chats stay blocked.
    #[tokio::test]
    async fn a_token_without_a_subject_blocks_chats() {
        let mut f = fixture(cloud_with_pref(r#"[{"sync_ai_chats":true}]"#)).await;
        let (_tx, rx) = watch::channel("not-a-jwt".to_string());
        f.task.token_rx = rx;
        assert_eq!(f.task.refresh().await, Read::Unreadable);
        assert!(!f.task.gate.allows_chats());
    }

    /// The private collection is created once for the bound person and recorded.
    #[tokio::test]
    async fn the_private_collection_is_created_for_the_bound_person_and_recorded() {
        let f = fixture(cloud_with_pref("[]")).await;
        assert!(f.task.gate.private_collection().is_none());
        f.task.ensure_collection().await.unwrap();
        let expected = private_collection_id(PERSON);
        assert_eq!(
            f.task.gate.private_collection().as_deref(),
            Some(expected.as_str())
        );
        let inserts: Vec<_> = requests_to(&f.seen, "/rest/v1/nodes")
            .into_iter()
            .filter(|r| r.0 == "POST")
            .collect();
        assert_eq!(inserts.len(), 1);
        assert!(inserts[0].2.contains(&expected));
        // Saved with the sync state, and not created again.
        f.task.ensure_collection().await.unwrap();
        assert_eq!(
            requests_to(&f.seen, "/rest/v1/nodes")
                .iter()
                .filter(|r| r.0 == "POST")
                .count(),
            1
        );
        let st = f.task.sync_state.lock().await;
        assert_eq!(
            st.data().private_collection_id.as_deref(),
            Some(expected.as_str())
        );
    }

    /// The owner the private collection names is the person this database is bound to,
    /// read from the sync state: another person node in the database, or in the
    /// workspace, never becomes the owner. The row is typed for what the workspace
    /// accepts.
    #[tokio::test]
    async fn the_private_collection_is_owned_by_the_bound_person_and_waits_for_a_typed_workspace() {
        for level in [0, nodespace_sync::typed_wire::REQUIRED_LEVEL] {
            let f = fixture(cloud_with_pref("[]")).await;
            f.task.typed_wire.set_level(level);
            // Another person in the same database, created after the bind.
            f.task
                .local
                .create_node(nodespace_core::Node::new(
                    "person".into(),
                    String::new(),
                    serde_json::json!({ "first_name": "Someone Else" }),
                ))
                .await
                .unwrap();
            if level == 0 {
                // Fail closed: nothing is sent until the workspace reports the type
                // family, and the collection is not recorded as ready.
                assert!(f.task.ensure_collection().await.is_ok());
                assert!(f.seen.lock().unwrap().is_empty());
                assert!(f.task.gate.private_collection().is_none());
                continue;
            }
            f.task.ensure_collection().await.unwrap();

            let inserts: Vec<_> = requests_to(&f.seen, "/rest/v1/nodes")
                .into_iter()
                .filter(|r| r.0 == "POST")
                .collect();
            assert_eq!(inserts.len(), 1);
            let body: serde_json::Value = serde_json::from_str(&inserts[0].2).unwrap();
            assert_eq!(body["properties"]["collection"]["owner_person_id"], PERSON);
            assert_eq!(body["node_type"], "collection");
        }
    }

    /// A private collection recorded by an earlier session is checked again: a row of
    /// the wrong type is retyped (once), and nothing is sent when it is fine.
    #[tokio::test]
    async fn a_recorded_private_collection_of_the_wrong_type_is_repaired() {
        let row = format!(
            r#"[{{"node_type":"text","version":3,"created_by":"{UID}","is_deleted":false,"properties":{{"collection":{{"owner_person_id":"{PERSON}"}}}}}}]"#
        );
        let f = fixture(Arc::new(move |method, path| {
            if method == "GET" && path.contains("id=eq.") {
                (200, row.clone())
            } else if method == "PATCH" {
                (200, r#"[{"version":4}]"#.to_string())
            } else {
                (200, "[]".to_string())
            }
        }))
        .await;
        f.task
            .sync_state
            .lock()
            .await
            .chat_sync_setting()
            .set_private_collection(Some(&private_collection_id(PERSON)));
        // Not known to be typed: nothing is read or written.
        f.task.typed_wire.set_level(0);
        assert!(!f.task.verify_collection().await.unwrap());
        assert!(f.seen.lock().unwrap().is_empty());
        // Sync not agreed to: nothing is read either.
        crate::sync_settings::set_sync_enabled(&f.task.local, false)
            .await
            .unwrap();
        f.task
            .typed_wire
            .set_level(nodespace_sync::typed_wire::REQUIRED_LEVEL);
        assert!(!f.task.verify_collection().await.unwrap());
        assert!(f.seen.lock().unwrap().is_empty());
        crate::sync_settings::set_sync_enabled(&f.task.local, true)
            .await
            .unwrap();
        assert!(f.task.verify_collection().await.unwrap());
        let patches: Vec<_> = requests_to(&f.seen, "/rest/v1/nodes")
            .into_iter()
            .filter(|r| r.0 == "PATCH")
            .collect();
        assert_eq!(patches.len(), 1);
        assert!(
            patches[0].2.contains(r#""node_type":"collection""#),
            "{}",
            patches[0].2
        );
    }

    /// While the workspace is not typed the task waits at its normal cadence: no 15 second
    /// retry, which would warn on every pass for the rest of the session.
    #[test]
    fn a_missing_collection_is_retried_only_on_a_typed_workspace() {
        assert!(retry_for_missing_collection(SettingState::On, true));
        assert!(!retry_for_missing_collection(SettingState::On, false));
        assert!(!retry_for_missing_collection(SettingState::Off, true));
    }

    /// The re-check while the workspace is untyped backs off: quick at first, then a
    /// minute, then five minutes, never shorter than the normal retry.
    #[test]
    fn the_untyped_recheck_backs_off() {
        assert_eq!(untyped_recheck_interval(1), RETRY_INTERVAL);
        assert_eq!(untyped_recheck_interval(4), RETRY_INTERVAL);
        assert_eq!(untyped_recheck_interval(5), Duration::from_secs(60));
        assert_eq!(untyped_recheck_interval(14), Duration::from_secs(60));
        assert_eq!(untyped_recheck_interval(15), Duration::from_secs(300));
        assert_eq!(untyped_recheck_interval(u32::MAX), Duration::from_secs(300));
    }

    /// Before a person is bound there is nobody to own the collection: nothing is sent.
    #[tokio::test]
    async fn no_private_collection_is_created_before_a_person_is_bound() {
        let f = fixture(cloud_with_pref("[]")).await;
        f.task.sync_state.lock().await.clear_bound_person_id();
        f.task.ensure_collection().await.unwrap();
        assert!(f.task.gate.private_collection().is_none());
        assert!(f.seen.lock().unwrap().is_empty());
    }

    /// Turning on needs the confirmed count; nothing is written to the cloud until it
    /// matches, and the preference row is written only after the private collection is
    /// ready and the chats are filed at the root.
    #[tokio::test]
    async fn turning_on_needs_the_confirmed_count_and_writes_the_row_last() {
        let f = fixture(cloud_with_pref("[]")).await;
        // Wrong number: refused, with the true number, and nothing at all was sent.
        let err = f.task.set(true, 0, || true).await.unwrap_err();
        assert_eq!(err, ChatSyncError::ConfirmationRequired { count: 1 });
        assert!(
            f.seen.lock().unwrap().is_empty(),
            "no request before the confirmation"
        );
        assert!(!f.task.gate.allows_chats());

        let snapshot = f.task.set(true, 1, || true).await.unwrap();
        assert_eq!(snapshot.value, SettingState::On);
        assert!(snapshot.collection_ready);
        assert!(f.task.gate.allows_chats());
        // Order: the collection first, the preference row last.
        let order: Vec<String> = f
            .seen
            .lock()
            .unwrap()
            .iter()
            .map(|(m, p, _)| format!("{m} {p}"))
            .collect();
        let coll = order
            .iter()
            .position(|r| r.starts_with("POST /rest/v1/nodes"))
            .expect("the collection was created");
        let pref = order
            .iter()
            .position(|r| r.starts_with("POST /rest/v1/member_sync_preferences"))
            .expect("the row was written");
        assert!(coll < pref, "{order:?}");
        let body = requests_to(&f.seen, "member_sync_preferences")[0].2.clone();
        assert!(
            body.contains(r#""sync_ai_chats":true"#) && body.contains(UID),
            "{body}"
        );
        // The chat that sat under a page is at the root, ready to be filed.
        assert!(f.task.local.get_parent(CHAT).await.unwrap().is_none());
    }

    /// A refused row leaves the setting off, with the cloud's refusal as the error.
    #[tokio::test]
    async fn a_failed_write_leaves_the_setting_off() {
        let script: Script = Arc::new(|method, path| {
            if path.starts_with("/rest/v1/member_sync_preferences") && method == "POST" {
                (403, r#"{"code":"42501"}"#.to_string())
            } else if method == "GET" {
                (200, "[]".to_string())
            } else {
                (201, String::new())
            }
        });
        let f = fixture(script).await;
        let err = f.task.set(true, 1, || true).await.unwrap_err();
        assert!(
            matches!(
                err,
                ChatSyncError::Cloud {
                    permission: true,
                    ..
                }
            ),
            "{err:?}"
        );
        assert!(!f.task.gate.allows_chats());
        assert_ne!(f.task.sync_state.lock().await.sync_ai_chats(), Some(true));
        assert!(
            f.task.local.get_parent(CHAT).await.unwrap().is_some(),
            "a refused write leaves the person's tree as it was"
        );
    }

    /// Nothing is written to the workspace before the person agreed to sync: the private
    /// collection waits for the consent flag.
    #[tokio::test]
    async fn the_private_collection_waits_for_the_consent_flag() {
        let f = fixture(cloud_with_pref("[]")).await;
        crate::sync_settings::set_sync_enabled(&f.task.local, false)
            .await
            .unwrap();
        f.task.ensure_collection().await.unwrap();
        assert!(f.task.gate.private_collection().is_none());
        assert!(
            f.seen.lock().unwrap().is_empty(),
            "no request before consent"
        );
        assert_eq!(
            f.task.set(true, 1, || true).await.unwrap_err(),
            ChatSyncError::NotConnected,
            "the setter does not run before consent either"
        );
        assert!(requests_to(&f.seen, "member_sync_preferences").is_empty());
    }

    /// A new connection forgets what an earlier one read: a stale ON (or an earlier
    /// identity's) blocks chats until this connection's own read.
    #[tokio::test]
    async fn a_new_session_starts_with_the_gates_unread() {
        let f = fixture(cloud_with_pref("[]")).await;
        f.task.sync_state.lock().await.set_sync_ai_chats(true);
        assert!(f.task.gate.allows_chats());
        begin_session(&f.task.sync_state).await;
        assert!(!f.task.gate.allows_chats());
        assert_eq!(f.task.gate.setting().state(), SettingState::Unknown);
        // The orchestrator does it before it builds any gate, and when signed out.
        let src = include_str!("orchestrator.rs");
        let begin = src
            .find("chat_sync::begin_session(&handles.sync_state)")
            .unwrap();
        let gate = src.find("let chat_gate = ChatGate::new(").unwrap();
        assert!(
            begin < gate,
            "the reset comes before the connection's gates exist"
        );
        assert!(
            src.matches("chat_sync::begin_session(").count() >= 2,
            "also when signed out"
        );
    }

    /// Turning off blocks the gates while the row is written. A write that failed without
    /// landing leaves the row on, which the follow-up read reports, so the gates reopen.
    #[tokio::test]
    async fn turning_off_blocks_during_the_write_and_a_refused_write_reopens_after_the_read() {
        let gate_cell: Arc<StdMutex<Option<ChatGate>>> = Arc::new(StdMutex::new(None));
        let during: Arc<StdMutex<Option<bool>>> = Arc::new(StdMutex::new(None));
        let (cell, seen_during) = (gate_cell.clone(), during.clone());
        let script: Script = Arc::new(move |method, path| {
            if path.starts_with("/rest/v1/member_sync_preferences") && method == "POST" {
                if let Some(g) = cell.lock().unwrap().as_ref() {
                    *seen_during.lock().unwrap() = Some(g.allows_chats());
                }
                (500, "{}".to_string())
            } else if path.starts_with("/rest/v1/member_sync_preferences") {
                (200, r#"[{"sync_ai_chats":true}]"#.to_string())
            } else {
                (200, "[]".to_string())
            }
        });
        let f = fixture(script).await;
        *gate_cell.lock().unwrap() = Some(f.task.gate.clone());
        f.task.sync_state.lock().await.set_sync_ai_chats(true);
        let reads_before = requests_to(&f.seen, "member_sync_preferences").len();
        assert!(f.task.set(false, 0, || true).await.is_err());
        let after = requests_to(&f.seen, "member_sync_preferences");
        assert_eq!(
            after.len() - reads_before,
            2,
            "one write, then one read of the row before the gates reopen: {after:?}"
        );
        assert_eq!(after.last().unwrap().0, "GET");
        assert_eq!(
            *during.lock().unwrap(),
            Some(false),
            "blocked while the row was written"
        );
        assert!(
            f.task.gate.allows_chats(),
            "the row still reads on, so the gates reopen"
        );
    }

    /// An error does not say the write failed to land: when the row turned out off, a
    /// prior on is not put back, so chats do not keep flowing while the person believes
    /// the setting is on.
    #[tokio::test]
    async fn a_failed_turn_off_write_that_landed_keeps_the_gates_blocked() {
        let landed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = landed.clone();
        let script: Script = Arc::new(move |method, path| {
            if path.starts_with("/rest/v1/member_sync_preferences") && method == "POST" {
                flag.store(true, std::sync::atomic::Ordering::SeqCst);
                (500, "{}".to_string())
            } else if path.starts_with("/rest/v1/member_sync_preferences") {
                let on = !flag.load(std::sync::atomic::Ordering::SeqCst);
                (200, format!(r#"[{{"sync_ai_chats":{on}}}]"#))
            } else {
                (200, "[]".to_string())
            }
        });
        let f = fixture(script).await;
        f.task.sync_state.lock().await.set_sync_ai_chats(true);
        assert!(f.task.set(false, 0, || true).await.is_err());
        assert!(!f.task.gate.allows_chats(), "the row is off: stays blocked");
        assert_eq!(f.task.gate.setting().state(), SettingState::Off);
    }

    /// A caller that is gone (or whose wait would end before the write could) by the time
    /// the write is due causes no write, and the setting is as it was.
    #[tokio::test]
    async fn a_switch_whose_caller_is_gone_before_the_write_writes_nothing() {
        let posts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = posts.clone();
        let script: Script = Arc::new(move |method, path| {
            if path.starts_with("/rest/v1/member_sync_preferences") && method == "POST" {
                counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                (201, String::new())
            } else if path.starts_with("/rest/v1/member_sync_preferences") {
                (200, r#"[{"sync_ai_chats":true}]"#.to_string())
            } else {
                (200, "[]".to_string())
            }
        });
        let f = fixture(script).await;
        f.task.sync_state.lock().await.set_sync_ai_chats(true);
        let err = f.task.set(false, 0, || false).await.unwrap_err();
        assert_eq!(err, ChatSyncError::TimedOut);
        assert_eq!(posts.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_eq!(f.task.gate.setting().state(), SettingState::On);
        assert!(f.task.gate.allows_chats());
    }

    /// A failed turn-off write puts back the state the setting had, so a setting that
    /// was off or unreadable never becomes on.
    #[tokio::test]
    async fn a_failed_turn_off_write_never_turns_chats_on() {
        for start in [SettingState::Off, SettingState::Unknown] {
            let script: Script = Arc::new(|method, path| {
                if path.starts_with("/rest/v1/member_sync_preferences") && method == "POST" {
                    (500, "{}".to_string())
                } else {
                    (200, "[]".to_string())
                }
            });
            let f = fixture(script).await;
            {
                let mut st = f.task.sync_state.lock().await;
                match start {
                    SettingState::Off => st.set_sync_ai_chats(false),
                    _ => st.set_sync_ai_chats_unreadable(),
                }
            }
            assert!(f.task.set(false, 0, || true).await.is_err());
            assert!(!f.task.gate.allows_chats(), "{start:?} stays blocked");
            assert_eq!(f.task.gate.setting().state(), start);
        }
    }

    /// A setter whose caller gave up is dropped, not run later.
    #[tokio::test]
    async fn a_command_whose_caller_gave_up_is_not_run() {
        let mut f = fixture(cloud_with_pref("[]")).await;
        let hub = f.task.hub.clone();
        f.task.hub = hub.clone();
        let (reply, rx) = oneshot::channel();
        drop(rx);
        let cancel = f.task.cancel.clone();
        let seen = f.seen.clone();
        let handle = tokio::spawn(f.task.run());
        registered(&hub).await;
        let tx = hub.sender().unwrap();
        tx.send(Command::Set {
            enabled: true,
            confirmed_upload_count: 1,
            write_by: tokio::time::Instant::now() + Duration::from_secs(60),
            reply,
        })
        .await
        .unwrap();
        // A later command is answered, so the abandoned one has been passed over.
        let snapshot = hub.get().await.unwrap();
        assert_eq!(snapshot.value, SettingState::Off);
        cancel.cancel();
        let _ = handle.await;
        assert!(requests_to(&seen, "member_sync_preferences")
            .iter()
            .all(|r| r.0 == "GET"));
    }

    /// The task's own check before the write: a switch whose deadline for starting the
    /// write has passed is answered `TimedOut` and writes nothing, though its caller is
    /// still waiting.
    #[tokio::test]
    async fn a_switch_past_its_write_deadline_is_not_written_and_says_timed_out() {
        let mut f = fixture(cloud_with_pref(r#"[{"sync_ai_chats":true}]"#)).await;
        let hub = f.task.hub.clone();
        f.task.hub = hub.clone();
        f.task.sync_state.lock().await.set_sync_ai_chats(true);
        let cancel = f.task.cancel.clone();
        let seen = f.seen.clone();
        let handle = tokio::spawn(f.task.run());
        registered(&hub).await;
        let (reply, rx) = oneshot::channel();
        let write_by = tokio::time::Instant::now();
        hub.sender()
            .unwrap()
            .send(Command::Set {
                enabled: false,
                confirmed_upload_count: 0,
                write_by,
                reply,
            })
            .await
            .unwrap();
        let answer = rx.await.expect("the task answers a waiting caller");
        assert_eq!(answer.unwrap_err(), ChatSyncError::TimedOut);
        cancel.cancel();
        let _ = handle.await;
        assert!(
            requests_to(&seen, "member_sync_preferences")
                .iter()
                .all(|r| r.0 == "GET"),
            "no write was sent"
        );
    }

    /// Turning off writes the row; a failed write keeps it on and says so.
    #[tokio::test]
    async fn turning_off_writes_the_row_and_a_failed_write_keeps_it_on() {
        let fail = Arc::new(StdMutex::new(false));
        let shared = fail.clone();
        let script: Script = Arc::new(move |method, path| {
            if path.starts_with("/rest/v1/member_sync_preferences") && method == "POST" {
                if *shared.lock().unwrap() {
                    (500, "{}".to_string())
                } else {
                    (201, String::new())
                }
            } else if method == "GET" && path.starts_with("/rest/v1/member_sync_preferences") {
                (200, r#"[{"sync_ai_chats":true}]"#.to_string())
            } else if method == "GET" {
                (200, "[]".to_string())
            } else {
                (201, String::new())
            }
        });
        let f = fixture(script).await;
        f.task.sync_state.lock().await.set_sync_ai_chats(true);
        *fail.lock().unwrap() = true;
        let err = f.task.set(false, 0, || true).await.unwrap_err();
        assert!(matches!(err, ChatSyncError::Cloud { .. }), "{err:?}");
        assert!(f.task.gate.allows_chats(), "the row still reads on");
        *fail.lock().unwrap() = false;
        let snapshot = f.task.set(false, 0, || true).await.unwrap();
        assert_eq!(snapshot.value, SettingState::Off);
        assert!(!f.task.gate.allows_chats());
        let writes = requests_to(&f.seen, "member_sync_preferences");
        assert!(writes
            .last()
            .unwrap()
            .2
            .contains(r#""sync_ai_chats":false"#));
    }

    /// The session's task serves the setter and getter through the hub; with no task
    /// there is nothing to act through and nothing changes.
    #[tokio::test]
    async fn the_hub_reaches_the_live_task_and_reports_not_connected_without_one() {
        let hub = ChatPolicyHub::default();
        assert_eq!(hub.get().await.unwrap_err(), ChatSyncError::NotConnected);
        assert_eq!(
            hub.set(true, 0).await.unwrap_err(),
            ChatSyncError::NotConnected
        );

        let mut f = fixture(cloud_with_pref("[]")).await;
        f.task.hub = hub.clone();
        let cancel = f.task.cancel.clone();
        let handle = tokio::spawn(f.task.run());
        registered(&hub).await;
        let snapshot = hub.get().await.unwrap();
        assert_eq!(snapshot.value, SettingState::Off);
        assert_eq!(snapshot.upload_count, 1);
        assert_eq!(
            hub.set(true, 5).await.unwrap_err(),
            ChatSyncError::ConfirmationRequired { count: 1 }
        );
        let on = hub.set(true, 1).await.unwrap();
        assert_eq!(on.value, SettingState::On);
        cancel.cancel();
        let _ = handle.await;
        assert_eq!(
            hub.get().await.unwrap_err(),
            ChatSyncError::NotConnected,
            "the door closes with the task"
        );
    }

    /// A recorded private collection from an earlier session does not make the setting
    /// ready while this session's workspace has not reported the type family: the
    /// snapshot says not ready, turning on is refused before the row is written and
    /// before any chat is lifted, and the setting stays off.
    #[tokio::test]
    async fn a_recorded_collection_is_not_ready_while_the_workspace_is_untyped() {
        let f = fixture(cloud_with_pref("[]")).await;
        f.task.typed_wire.set_level(0);
        f.task
            .gate
            .setting()
            .set_private_collection(Some(&private_collection_id(PERSON)));
        let snapshot = f.task.snapshot().await;
        assert!(!snapshot.collection_ready, "recorded but untyped");

        let err = f.task.set(true, 1, || true).await.unwrap_err();
        assert!(
            matches!(&err, ChatSyncError::Local(m) if m.contains("restricts private collections")),
            "{err:?}"
        );
        assert!(!f.task.gate.allows_chats(), "still off");
        assert!(
            requests_to(&f.seen, "member_sync_preferences").is_empty(),
            "the row was not written"
        );
        assert!(
            f.task.local.get_parent(CHAT).await.unwrap().is_some(),
            "no chat was lifted"
        );

        f.task
            .typed_wire
            .set_level(nodespace_sync::typed_wire::REQUIRED_LEVEL);
        assert!(f.task.snapshot().await.collection_ready);
    }

    /// Chat sync is on and a collection is recorded, but the workspace has not reported
    /// its type family: the writer holds every admitted chat back, so the sweep is not
    /// kicked (a kick would be spent). The pass that finds the workspace typed kicks it.
    #[tokio::test]
    async fn the_sweep_is_kicked_once_the_workspace_becomes_typed() {
        let mut f = fixture(cloud_with_pref(r#"[{"sync_ai_chats":true}]"#)).await;
        f.task.typed_wire.set_level(0);
        f.task
            .gate
            .setting()
            .set_private_collection(Some(&private_collection_id(PERSON)));
        let hub = ChatPolicyHub::default();
        f.task.hub = hub.clone();
        let typed = f.task.typed_wire.clone();
        let cancel = f.task.cancel.clone();
        let handle = tokio::spawn(f.task.run());
        registered(&hub).await;
        // A command makes the task run a full pass now.
        hub.get().await.unwrap();
        hub.get().await.unwrap();
        assert!(
            !f.sweep_rx.has_changed().unwrap(),
            "no kick while the workspace is untyped"
        );
        typed.set_level(nodespace_sync::typed_wire::REQUIRED_LEVEL);
        hub.get().await.unwrap();
        hub.get().await.unwrap();
        tokio::time::timeout(Duration::from_secs(20), f.sweep_rx.changed())
            .await
            .expect("the sweep is kicked once the workspace is typed")
            .unwrap();
        cancel.cancel();
        let _ = handle.await;
    }

    /// A session that connects with chat sync on: the task reads the row, makes the
    /// private collection, fetches the cloud's chats without the cursor (applying the
    /// one another device made) and kicks the push sweep to upload what is owed.
    #[tokio::test]
    async fn connecting_with_chat_sync_on_fetches_the_cloud_chats_and_kicks_the_sweep() {
        let other = "dddddddd-0000-0000-0000-000000000009";
        let script: Script = Arc::new(move |method, path| {
            if method == "GET" && path.starts_with("/rest/v1/member_sync_preferences") {
                (200, r#"[{"sync_ai_chats":true}]"#.to_string())
            } else if method == "GET"
                && path.starts_with("/rest/v1/nodes")
                && path.contains("node_type=like.ai-chat")
            {
                let row = serde_json::json!([{
                    "id": other, "node_type": "ai-chat-native", "content": "From my laptop",
                    "properties": {"agent": "nodespace"}, "version": 3, "sync_seq": 7,
                    "is_deleted": false
                }]);
                (200, row.to_string())
            } else if method == "GET" {
                (200, "[]".to_string())
            } else {
                (201, String::new())
            }
        });
        let mut f = fixture(script).await;
        // A cached "on" is on disk, and so is a cell that already reads on (the setter
        // ran before the session connected): the fetch is still owed.
        f.task.sync_state.lock().await.set_sync_ai_chats(true);
        let local = f.task.local.clone();
        let state = f.task.sync_state.clone();
        let cancel = f.task.cancel.clone();
        let handle = tokio::spawn(f.task.run());
        tokio::time::timeout(Duration::from_secs(20), f.sweep_rx.changed())
            .await
            .expect("the sweep is kicked")
            .unwrap();
        cancel.cancel();
        let _ = handle.await;
        let applied = local.get_node(other).await.unwrap();
        assert!(applied.is_some(), "the cloud's chat landed locally");
        assert!(
            !state
                .lock()
                .await
                .chat_sync_setting()
                .is_created_here(other),
            "a chat from the cloud is not recorded as created here"
        );
        assert!(
            state.lock().await.chat_sync_setting().is_created_here(CHAT),
            "this database's own chat is"
        );
        assert!(
            state.lock().await.get_node_state(other).is_some(),
            "marked synced"
        );
    }

    /// The private collection comes back down from the cloud to the member's devices, but
    /// the local store must not hold it, and a half-applied copy would drop the restriction if it
    /// were ever pushed back. So the row, and every edge on it, is settled without
    /// effect: on the per-row path, in a batched page and in the cold edge sweep, with
    /// chat sync off or on. Whatever else is in the same page is applied.
    #[tokio::test]
    async fn the_private_collection_and_its_edges_never_land_locally() {
        use super::super::apply::{
            apply_cold_rel_sweep_batched, apply_node_upserts_batched, ColdRelSweep,
        };
        for on in [false, true] {
            let f = fixture(cloud_with_pref("[]")).await;
            if on {
                f.task.sync_state.lock().await.set_sync_ai_chats(true);
            }
            let id = private_collection_id(PERSON);
            let other = "aaaaaaaa-0000-0000-0000-0000000000a1";
            let node = |id: &str, props: serde_json::Value| -> RemoteApply {
                RemoteApply::NodeUpsert {
                    node: Box::new(
                        serde_json::from_value(serde_json::json!({
                            "id": id, "node_type": "collection", "content": "C",
                            "properties": props, "version": 1, "sync_seq": 1,
                            "is_deleted": false
                        }))
                        .unwrap(),
                    ),
                }
            };
            let rel = |parent: &str, child: &str, ty: &str| -> RemoteApply {
                RemoteApply::RelUpsert {
                    rel: Box::new(
                        serde_json::from_value(serde_json::json!({
                            "id": format!("{parent}-{child}"), "in_node": parent,
                            "out_node": child, "relationship_type": ty,
                            "properties": {}, "sync_seq": 2
                        }))
                        .unwrap(),
                    ),
                }
            };
            let private_props = serde_json::json!({
                "collection": {"restrictedToMembers": true, "owner_person_id": PERSON}
            });
            let pending = Arc::new(Mutex::new(Default::default()));
            let cache: OrderCache = Arc::new(Mutex::new(
                EdgeCache::persistent(&f.task.sync_state)
                    .await
                    .with_chat_gate(f.task.gate.clone()),
            ));
            // Per row: the owner's collection by id, and any row with the field group.
            for change in [
                node(&id, private_props.clone()),
                node(other, private_props.clone()),
                rel(&id, CHAT, "member_of"),
                rel(PAGE, &id, "member_of"),
            ] {
                let target = change.id().to_string();
                let applied = apply_change(&f.task.local, &pending, &cache, change)
                    .await
                    .expect("settled, not failed");
                assert!(
                    applied.durable && applied.local_version.is_none(),
                    "{target} (on={on})"
                );
            }
            assert!(
                f.task.local.get_node(&id).await.unwrap().is_none(),
                "on={on}"
            );
            assert!(
                f.task.local.get_node(other).await.unwrap().is_none(),
                "on={on}"
            );
            assert!(
                pending.lock().await.is_empty(),
                "no edge was buffered (on={on})"
            );

            // A batched page: the collection is dropped, the ordinary row beside it lands.
            let ordinary = "aaaaaaaa-0000-0000-0000-0000000000a2";
            let page = vec![
                node(&id, private_props.clone()),
                RemoteApply::NodeUpsert {
                    node: Box::new(
                        serde_json::from_value(serde_json::json!({
                            "id": ordinary, "node_type": "text", "content": "hello",
                            "properties": {}, "version": 1, "sync_seq": 3,
                            "is_deleted": false
                        }))
                        .unwrap(),
                    ),
                },
            ];
            let _burst = f.task.local.begin_batch_emit();
            let outcome = apply_node_upserts_batched(&f.task.local, &pending, &cache, &page).await;
            assert!(!outcome.halted, "on={on}");
            assert!(
                f.task.local.get_node(&id).await.unwrap().is_none(),
                "on={on}"
            );
            assert!(
                f.task.local.get_node(ordinary).await.unwrap().is_some(),
                "on={on}"
            );

            // The cold edge sweep drops the edges on the collection.
            let sweep = apply_cold_rel_sweep_batched(
                &f.task.local,
                &pending,
                &cache,
                &[
                    rel(&id, CHAT, "member_of"),
                    rel(PAGE, ordinary, "has_child"),
                ],
            )
            .await;
            // Whether the fast path applied the ordinary edge or fell back to the per-row
            // path, nothing was buffered for the collection's edge.
            let _: ColdRelSweep = sweep;
            assert!(
                pending.lock().await.is_empty(),
                "nothing buffered (on={on})"
            );
        }
    }

    /// A chat the pull applies while chat sync is on is noted as received, on the per-row
    /// path and in a batched page, so it can never be taken for one created here.
    #[tokio::test]
    async fn a_chat_the_pull_applies_is_noted_as_received() {
        use super::super::apply::apply_node_upserts_batched;
        let f = fixture(cloud_with_pref("[]")).await;
        f.task.sync_state.lock().await.set_sync_ai_chats(true);
        let chat = |id: &str| -> RemoteApply {
            RemoteApply::NodeUpsert {
                node: Box::new(
                    serde_json::from_value(serde_json::json!({
                        "id": id, "node_type": "ai-chat-native", "content": "c",
                        "properties": {"agent": "e2e"}, "version": 1, "sync_seq": 1,
                        "is_deleted": false
                    }))
                    .unwrap(),
                ),
            }
        };
        let pending = Arc::new(Mutex::new(Default::default()));
        let cache: OrderCache = Arc::new(Mutex::new(
            EdgeCache::persistent(&f.task.sync_state)
                .await
                .with_chat_gate(f.task.gate.clone()),
        ));
        let (one, two) = (
            "dddddddd-0000-0000-0000-0000000000d1",
            "dddddddd-0000-0000-0000-0000000000d2",
        );
        apply_change(&f.task.local, &pending, &cache, chat(one))
            .await
            .unwrap();
        let _burst = f.task.local.begin_batch_emit();
        apply_node_upserts_batched(&f.task.local, &pending, &cache, &[chat(two)]).await;
        let cell = f.task.gate.setting();
        assert!(cell.is_received(one) && cell.is_received(two));
        assert!(!cell.record_created_here(one));
    }

    /// A chat row the cloud sends that the local row already holds (at a lower version of
    /// its own) writes nothing, and is still marked synced at the local version, so the
    /// sweep does not take it for never synced and push it back.
    #[tokio::test]
    async fn a_chat_row_left_as_it_was_is_marked_synced_at_its_own_version() {
        let f = fixture(cloud_with_pref("[]")).await;
        f.task.sync_state.lock().await.set_sync_ai_chats(true);
        let local = f.task.local.get_node(CHAT).await.unwrap().unwrap();
        let row = RemoteApply::NodeUpsert {
            node: Box::new(
                serde_json::from_value(serde_json::json!({
                    "id": CHAT, "node_type": local.node_type, "content": local.content,
                    "properties": local.properties, "version": local.version + 4,
                    "modified_at": "2099-01-01T00:00:00Z", "sync_seq": 7,
                    "is_deleted": false
                }))
                .unwrap(),
            ),
        };
        let rows = nodespace_sync::chat_sync::ChatRows {
            nodes: vec![row],
            rels: vec![],
        };
        apply_chat_rows(&f.task.local, &f.task.sync_state, &f.task.gate, rows)
            .await
            .unwrap();
        let after = f.task.local.get_node(CHAT).await.unwrap().unwrap();
        assert_eq!(after.version, local.version, "nothing was written");
        let versions = std::collections::HashMap::from([(CHAT.to_string(), local.version as u64)]);
        assert!(
            !f.task
                .sync_state
                .lock()
                .await
                .find_unsynced_nodes(&versions)
                .contains(&CHAT.to_string()),
            "the unchanged chat row carries a sync mark"
        );
    }

    /// With chat sync off nothing is fetched and the sweep is not kicked.
    #[tokio::test]
    async fn connecting_with_chat_sync_off_fetches_nothing() {
        let f = fixture(cloud_with_pref("[]")).await;
        let seen = f.seen.clone();
        let cancel = f.task.cancel.clone();
        let hub = f.task.hub.clone();
        let handle = tokio::spawn(f.task.run());
        registered(&hub).await;
        // A getter round-trip proves the first pass finished.
        let _ = hub.get().await.unwrap();
        cancel.cancel();
        let _ = handle.await;
        assert!(requests_to(&seen, "node_type=like.ai-chat").is_empty());
        assert!(f.sweep_rx.has_changed().ok() != Some(true));
    }
}
