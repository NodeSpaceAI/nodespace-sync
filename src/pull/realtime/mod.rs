//! Supabase Realtime (Phoenix channels) pull-path transport.
//!
//! Replaces the SurrealDB `LIVE SELECT` bridge ([`super::live_select`]) for the
//! Supabase backend (ADR-036). A
//! [`RealtimeClient`] connects to `wss://{project}/realtime/v1/websocket`, joins
//! one Phoenix channel per replicated table, keeps the socket alive with a 25s
//! heartbeat, and forwards decoded `postgres_changes` rows to an `mpsc` channel.
//! On any disconnect it reconnects and **explicitly re-joins** every channel —
//! Supabase does not auto-rejoin (validated in experiment 21).
//!
//! Access is enforced server-side: the JWT in each `phx_join` makes Postgres RLS
//! filter the stream per-subscriber at broadcast time, so the client only ever
//! receives rows the user may see.
//!
//! Wiring the emitted [`PostgresChange`]s through the echo gate into
//! `NodeService` is the apply leg's job (T5); this module is intentionally just
//! the transport + protocol so its surface stays small and testable.
//!
//! ## Subscription gaps
//! Realtime delivers only rows committed **while a channel is subscribed**, and
//! this client self-heals both socket drops (reconnect + re-join) and identity
//! changes (leave + re-join) without its `run` ever returning. Every one of
//! those interruptions is therefore a window of cloud writes that simply never
//! arrive. So the transport does not just carry rows — it carries the coverage
//! transitions around them, in band on the same channel: a
//! [`PullEvent::SubscriptionLost`] when the subscription stops covering every
//! table, and a [`PullEvent::Subscribed`] when it covers them all again.
//! Riding the change channel (rather than a side signal) is what makes the marker
//! *ordered* against the rows: the apply side sees the gap open strictly before
//! any post-gap row, so it can hold its `sync_seq` cursor below the missed rows
//! instead of letting the next live row advance the watermark past them — which
//! would put them permanently out of reach of the `sync_seq > cursor` replay.
//!
//! ## Token source, in-place refresh & identity reset (T9)
//! The user JWT is carried in every `phx_join`, and the server ends a channel whose
//! token expires, so the channels must be handed each refreshed token. The client
//! reads its token from one of two sources: a fixed string ([`RealtimeConfig::jwt`],
//! used by tests / single-shot probes) or — when [`RealtimeClient::with_token_source`]
//! is set — a [`watch`] receiver fed by the auth refresh loop ([`crate::auth::refresh`]).
//!
//! A refresh of the same sign-in (the new token names the same `sub` and `role` as
//! the one the channels hold) is handed to every channel **in place**: an
//! `access_token` message on each channel's topic, which Supabase Realtime verifies,
//! re-binds the channel's `postgres_changes` subscription (and so its RLS) to the new
//! claims and answers with nothing. The channels stay joined throughout, so the
//! subscription never stops covering the tables and no gap opens: nothing is
//! replayed. A token the server refuses ends the channel (a `system` error, then
//! `phx_close`), which the client handles like any channel the server ends: it
//! re-joins with the current token, and the gap that opens is replayed.
//!
//! A token for another identity, or one whose identity cannot be read, is a reset:
//! the client `phx_leave`s every channel and, once each leave is acknowledged,
//! re-`phx_join`s that channel with the new token. Re-joining only after the leave is
//! acked keeps the old subscription's teardown observable and avoids discarding a
//! channel's join ref while its `phx_leave` is still in flight.
//!
//! ## Which channel instance a close belongs to
//! Every message to a channel carries its `join_ref` (the ref of the join that opened
//! it), and the server stamps the ended instance's join ref on the `phx_close` /
//! `phx_error` it sends. After a leave and a re-join on the same topic the server
//! closes the instance that was left, and a re-join that reaches a topic still held
//! closes the instance it replaces; those closes arrive while the new join is in
//! flight. A close whose join ref names an instance other than the channel's current
//! one is therefore not a loss and is ignored. Counted as one, it re-joined the
//! channel, whose join closed the previous instance again, until five closes forced a
//! reconnect.
//!
//! ## No join with an expired token
//! A `phx_join` carrying an expired token can only be refused, and refusing it
//! used to start a loop: five refusals, a reconnect, five more. So the client
//! never sends one. Before it opens a socket, and before every join on an open
//! one, it reads the token's `exp` claim: a token that has expired, or expires
//! within [`JOIN_EXPIRY_MARGIN`], waits for the next token on the bus (the
//! refresh, with its own backoff between failed attempts) instead. The local
//! clock can be behind the server's, so a join the server refuses as expired is
//! treated the same way: no retry with that token and no reconnect, only a wait
//! for the next one. While the refresh keeps failing the client therefore opens
//! no socket and sends no join at all.

pub mod protocol;

pub use protocol::{ChangeKind, PostgresChange};

use std::time::Duration;

use anyhow::{Context, Result};
use futures::{SinkExt, StreamExt};
use rand::Rng;
use tokio::sync::mpsc;
use tokio::time::interval;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, trace, warn};

use protocol::{
    build_ws_url, classify, heartbeat_message, join_message, leave_message, Inbound, PhxMessage,
    ReplyStatus,
};

/// Default heartbeat cadence. Supabase closes an idle socket after ~30s.
pub const DEFAULT_HEARTBEAT: Duration = Duration::from_secs(25);
const RECONNECT_BASE: Duration = Duration::from_millis(500);
const RECONNECT_MAX: Duration = Duration::from_secs(30);
/// Force a reconnect after this many consecutive heartbeats go unanswered — the
/// half-open-socket guard (sends succeed into the void, `read` blocks forever).
const MAX_MISSED_HEARTBEATS: u32 = 2;

/// How many times a single channel's `phx_join` may be rejected before we give up
/// and tear the whole socket down. A rejection right after a token rotation is
/// often transient (the server hasn't propagated the new identity yet), so we
/// re-join the channel on the still-open socket — keeping every other channel's
/// subscription alive — rather than reconnecting on the first refusal. Each retry
/// is paced by the server's reply round-trip, so this is a bounded grace window,
/// not a busy loop; after it, a full reconnect is the backstop.
const MAX_JOIN_ATTEMPTS: u32 = 5;

/// A channel the server ends this many times in a row (each within [`ENDED_WINDOW`]
/// of the last) escalates to a full reconnect.
const MAX_CHANNEL_ENDS: u32 = 5;
/// Ends further apart than this are unrelated and start the count again.
const ENDED_WINDOW: Duration = Duration::from_secs(60);
/// Wait before the first rejoin of an ended channel; doubles with each repeat.
const REJOIN_BACKOFF: Duration = Duration::from_millis(100);

/// A token that expires within this margin is treated as expired for a join. The
/// daemon renews a token about two minutes before it expires, so a healthy session
/// never comes near it; it only keeps a join from going out with a token the server would
/// accept now and drop a moment later.
const JOIN_EXPIRY_MARGIN: Duration = Duration::from_secs(60);

/// The claims of an access token, read without verifying the signature: only used to
/// decide how to present the token (whether a join could succeed, whether a refresh
/// is for the same identity), never for access (the server verifies every token it is
/// given). `None` when the token is not a JWT.
fn token_claims(jwt: &str) -> Option<serde_json::Value> {
    use base64::Engine as _;
    let payload = jwt.split('.').nth(1)?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload.trim_end_matches('='))
        .ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// The `exp` claim (seconds since the epoch) of an access token. `None` when the token
/// is not a JWT or carries no `exp`.
fn token_expiry(jwt: &str) -> Option<i64> {
    token_claims(jwt)?.get("exp")?.as_i64()
}

/// Who a token is for: its `sub` (the person) and `role` claims, which are what the
/// server's RLS reads. `None` when either cannot be read.
fn token_identity(jwt: &str) -> Option<(String, String)> {
    let claims = token_claims(jwt)?;
    let sub = claims.get("sub")?.as_str()?.to_string();
    let role = claims.get("role")?.as_str()?.to_string();
    Some((sub, role))
}

/// Whether the channels joined with `previous` can be handed `next` in place: both name
/// the same person and role, and `next` is not expired for a join. Anything else (another
/// identity, a token whose identity cannot be read, an expired one) takes the full
/// leave and re-join.
fn refresh_in_place(previous: &str, next: &str, now: i64) -> bool {
    !expired_for_join(next, now)
        && token_identity(next).is_some_and(|id| token_identity(previous) == Some(id))
}

/// Whether `jwt` has expired, or expires within [`JOIN_EXPIRY_MARGIN`], at `now`
/// (seconds since the epoch). A token whose expiry cannot be read is not judged
/// here; the server's answer to the join decides.
fn expired_for_join(jwt: &str, now: i64) -> bool {
    token_expiry(jwt).is_some_and(|exp| exp <= now + JOIN_EXPIRY_MARGIN.as_secs() as i64)
}

fn unix_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64)
}

/// Whether a refused join's reason says the access token expired: Supabase answers
/// `Token has expired N seconds ago` (sometimes prefixed `InvalidJWTToken: `). Kept
/// to that phrase, so any other refusal, even one that mentions something expired,
/// keeps the bounded retry and reconnect.
fn refused_as_expired(response: &serde_json::Value) -> bool {
    response
        .get("reason")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|reason| reason.to_ascii_lowercase().contains("token has expired"))
}

/// One item on the transport → apply hand-off channel.
///
/// Rows and subscription-coverage transitions share one ordered channel on
/// purpose (see the module docs): the consumer must observe a gap opening
/// *before* any row that was broadcast after it, or it cannot tell which of its
/// cursor advances are safe.
#[derive(Debug, Clone)]
pub enum PullEvent {
    /// A decoded `postgres_changes` row.
    Change(PostgresChange),
    /// The subscription stopped covering every replicated table — the socket
    /// dropped, a channel was `phx_leave`d for an identity change, the server ended
    /// a channel, or a `phx_join` was rejected. Rows committed on cloud from here until the matching
    /// [`Self::Subscribed`] are **not** delivered by Realtime.
    SubscriptionLost,
    /// Every replicated table is subscribed; rows committed from here on are
    /// delivered live. Also emitted for the FIRST subscription of a run — a
    /// consumer that only cares about gaps keys off whether it has an open
    /// [`Self::SubscriptionLost`] rather than off this event alone. Any window
    /// since a preceding `SubscriptionLost` still has to be replayed from the
    /// cursor; the live stream will never carry it.
    Subscribed,
}

/// Configuration for a [`RealtimeClient`].
#[derive(Debug, Clone)]
pub struct RealtimeConfig {
    /// Project URL, e.g. `https://abc.supabase.co`.
    pub supabase_url: String,
    /// Project anon/publishable key (the `apikey` query param).
    pub anon_key: String,
    /// Seed user access-token JWT carried in `phx_join` (drives RLS filtering).
    /// Used as-is unless a dynamic token source is attached via
    /// [`RealtimeClient::with_token_source`], in which case the live token wins.
    pub jwt: String,
    /// Tenant schema, e.g. `tenant_demo`.
    pub schema: String,
    /// Replicated tables to subscribe to, e.g. `["nodes","relationships"]`.
    pub tables: Vec<String>,
    /// Heartbeat cadence.
    pub heartbeat: Duration,
}

impl RealtimeConfig {
    pub fn new(
        supabase_url: impl Into<String>,
        anon_key: impl Into<String>,
        jwt: impl Into<String>,
        schema: impl Into<String>,
        tables: Vec<String>,
    ) -> Self {
        Self {
            supabase_url: supabase_url.into(),
            anon_key: anon_key.into(),
            jwt: jwt.into(),
            schema: schema.into(),
            tables,
            heartbeat: DEFAULT_HEARTBEAT,
        }
    }
}

/// A reconnect-capable Supabase Realtime subscriber.
pub struct RealtimeClient {
    config: RealtimeConfig,
    /// Optional: `true` while the connection has had *every* channel join
    /// confirmed, `false` from the moment it drops until a reconnect joins every
    /// channel again. The orchestrator reports `Connected` only while it reads
    /// `true`, so the status follows a fully-subscribed connection rather than task
    /// spawn, a single channel, or a connection that has since been lost (see
    /// [`crate::supabase_sync::SupabaseSyncService`]).
    established_tx: Option<tokio::sync::watch::Sender<bool>>,
    /// Optional live token source (auth refresh loop). When present, its current
    /// value is used for `phx_join`, and a change is handed to the joined channels in
    /// place (same identity) or drives a leave+re-join (another identity). When
    /// absent, [`RealtimeConfig::jwt`] is used.
    token_rx: Option<tokio::sync::watch::Receiver<String>>,
    /// Optional: where a join refused for an expired token is recorded, the same
    /// record a PostgREST `JWT expired` refusal sets, so the daemon's in-session
    /// refresh refreshes at once instead of waiting for its schedule.
    expiry_report: Option<std::sync::Arc<tokio::sync::Mutex<crate::state::SyncStateManager>>>,
}

/// Why a single connection ended — decides reconnect vs stop.
enum SessionEnd {
    /// Cancelled or the apply receiver was dropped — stop for good.
    Stop,
    /// Transport ended unexpectedly — reconnect + re-join.
    Disconnected(anyhow::Error),
}

/// Per-channel join lifecycle. A channel starts [`Left`](JoinState::Left), moves
/// to [`Joining`](JoinState::Joining) when we send its `phx_join`, and to
/// [`Joined`](JoinState::Joined) when the server confirms. On an identity reset it
/// is `phx_leave`d and — only once that leave is acknowledged — returns to `Left`
/// so it can be re-joined with the fresh token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JoinState {
    Left,
    Joining,
    Joined,
}

/// One replicated table's Phoenix channel and its join lifecycle.
struct Channel {
    /// `realtime:{schema}:{table}` — the Phoenix topic.
    topic: String,
    /// Table name, needed to build the `phx_join` subscription config.
    table: String,
    state: JoinState,
    /// Ref of the outstanding (`Joining`) or confirmed (`Joined`) `phx_join`.
    /// Retained until the channel's `phx_leave` is acknowledged so a late reply
    /// can still be correlated and the old subscription's teardown is observed —
    /// it is **not** cleared the instant a leave is sent.
    join_ref: Option<String>,
    /// Ref of an outstanding `phx_leave` awaiting its reply. While set, the
    /// channel is being torn down and must not be re-joined yet.
    leave_ref: Option<String>,
    /// Desired end state: the channel should be joined. Cleared only on graceful
    /// shutdown. Drives the (re-)join once the channel is idle (`Left`, no
    /// pending leave).
    wants_join: bool,
    /// Consecutive `phx_join` rejections for this channel since its last confirmed
    /// join. Reset to 0 on a successful join; drives the bounded retry-with-grace
    /// before a rejection escalates to a full reconnect (see [`MAX_JOIN_ATTEMPTS`]).
    join_attempts: u32,
    /// Times the server ended this channel after a join, within
    /// [`ENDED_WINDOW`] of the previous one. Unlike `join_attempts` a confirmed join
    /// does not reset it: a server that accepts every join and then closes the
    /// channel would otherwise rejoin at round-trip speed forever.
    ended_count: u32,
    last_ended: Option<std::time::Instant>,
    /// The token generation ([`SessionState::token_generation`]) the outstanding
    /// join was sent with, so a refusal is charged to the token it carried and not
    /// to one that replaced it while the reply was in flight.
    join_generation: u64,
}

impl Channel {
    fn new(topic: String, table: String) -> Self {
        Self {
            topic,
            table,
            state: JoinState::Left,
            join_ref: None,
            leave_ref: None,
            wants_join: true,
            join_attempts: 0,
            ended_count: 0,
            last_ended: None,
            join_generation: 0,
        }
    }
}

/// Per-connection state: ref allocation, per-channel join tracking, and heartbeat
/// liveness. Factored out so the liveness/backoff decisions are unit testable
/// without a live socket.
#[derive(Default)]
struct SessionState {
    next_ref: u32,
    /// One entry per replicated table.
    channels: Vec<Channel>,
    /// Latches `true` the first time **every** channel of this connection is
    /// confirmed `Joined`. Raises the `established` signal (once per connection;
    /// [`RealtimeClient::run`] lowers it when the connection drops) and gates the
    /// backoff reset — only a connection whose channels all joined decays the retry
    /// delay.
    established: bool,
    /// Ref of the most recent heartbeat, awaiting its `phx_reply`.
    last_heartbeat_ref: Option<String>,
    awaiting_heartbeat: bool,
    missed_heartbeats: u32,
    /// Counts the tokens this session has joined with: raised on every token change.
    token_generation: u64,
    /// The token generation the server refused as expired. No channel joins while it
    /// is the current one; the next token on the bus clears it.
    refused_generation: Option<u64>,
    /// The token generation whose hold was last logged, so a hold is logged once.
    hold_logged: Option<u64>,
}

impl SessionState {
    /// Fresh session state with one `Left` channel per table.
    fn new(schema: &str, tables: &[String]) -> Self {
        let channels = tables
            .iter()
            .map(|t| Channel::new(protocol::channel_topic(schema, t), t.clone()))
            .collect();
        Self {
            channels,
            ..Default::default()
        }
    }

    fn alloc_ref(&mut self) -> String {
        self.next_ref += 1;
        self.next_ref.to_string()
    }

    /// Every channel is confirmed `Joined`. False when there are no channels, so
    /// an empty session never counts as established.
    fn all_joined(&self) -> bool {
        !self.channels.is_empty() && self.channels.iter().all(|c| c.state == JoinState::Joined)
    }

    /// The subscription genuinely covers every replicated table right now:
    /// every channel `Joined` **and** none with a `phx_leave` in flight.
    ///
    /// Stricter than [`Self::all_joined`] on purpose. A channel keeps its
    /// `Joined` state until its leave is acknowledged (so a late reply can still
    /// be correlated), but from the moment the `phx_leave` is *sent* the server
    /// may stop broadcasting to it — so for gap accounting a leaving channel is
    /// already uncovered. `all_joined` still drives the `established` latch,
    /// which is about "did this connection ever work", not live coverage.
    fn fully_subscribed(&self) -> bool {
        !self.channels.is_empty()
            && self
                .channels
                .iter()
                .all(|c| c.state == JoinState::Joined && c.leave_ref.is_none())
    }

    /// Whether a channel may be joined with `token` now: the server has not refused
    /// the current token as expired, and its `exp` claim is not past (see
    /// [`expired_for_join`]). Logs the first time a token is held back.
    fn joins_allowed(&mut self, token: &str) -> bool {
        let refused = self.refused_generation == Some(self.token_generation);
        if !refused && !expired_for_join(token, unix_now()) {
            return true;
        }
        if self.hold_logged != Some(self.token_generation) {
            self.hold_logged = Some(self.token_generation);
            warn!(
                refused_by_server = refused,
                "realtime: access token expired — holding channel joins until the refreshed token arrives"
            );
        }
        false
    }

    /// Call when a heartbeat is due. Returns `false` if the previous heartbeats
    /// went unanswered past the limit (half-open) → caller must reconnect.
    fn heartbeat_due(&mut self) -> bool {
        if self.awaiting_heartbeat {
            self.missed_heartbeats += 1;
            if self.missed_heartbeats >= MAX_MISSED_HEARTBEATS {
                return false;
            }
        }
        true
    }

    fn heartbeat_sent(&mut self, r: String) {
        self.last_heartbeat_ref = Some(r);
        self.awaiting_heartbeat = true;
    }
}

/// Outcome of processing one inbound message.
enum Step {
    Continue,
    /// Stop for good (apply receiver dropped).
    Stop,
    /// Tear down + reconnect + re-join (e.g. a rejected `phx_join`).
    Reconnect(anyhow::Error),
}

impl RealtimeClient {
    pub fn new(config: RealtimeConfig) -> Self {
        Self {
            config,
            established_tx: None,
            token_rx: None,
            expiry_report: None,
        }
    }

    /// Record each join refused for an expired token on `sync_state` (see
    /// [`crate::state::SyncStateManager::note_jwt_expired`]).
    pub fn with_expiry_report(
        mut self,
        sync_state: std::sync::Arc<tokio::sync::Mutex<crate::state::SyncStateManager>>,
    ) -> Self {
        self.expiry_report = Some(sync_state);
        self
    }

    /// Whether channels may be joined with `token` now (see
    /// [`SessionState::joins_allowed`]). While joins are held and not every channel
    /// is joined, the subscription does not cover the tables, so the `established`
    /// signal is lowered (the status leaves `Connected`) and the latch reset, so the
    /// join with the next token raises it again.
    fn joins_ready(&self, state: &mut SessionState, token: &str) -> bool {
        if state.joins_allowed(token) {
            return true;
        }
        if !state.all_joined() {
            state.established = false;
            self.signal_established(false);
        }
        false
    }

    /// Attach the `established` signal: raised each time a connection has every
    /// channel joined, lowered when that connection drops.
    pub fn with_established_signal(mut self, tx: tokio::sync::watch::Sender<bool>) -> Self {
        self.established_tx = Some(tx);
        self
    }

    /// Set the `established` signal to `joined`, notifying only on a change.
    fn signal_established(&self, joined: bool) {
        if let Some(tx) = &self.established_tx {
            tx.send_if_modified(|current| {
                let changed = *current != joined;
                *current = joined;
                changed
            });
        }
    }

    /// Attach a live token source. Its current value is used for `phx_join`, and a
    /// change is handed to the channels in place, or drives a leave+re-join when it
    /// is for another identity — see the module docs. Without it the client uses the
    /// fixed [`RealtimeConfig::jwt`].
    pub fn with_token_source(mut self, rx: tokio::sync::watch::Receiver<String>) -> Self {
        self.token_rx = Some(rx);
        self
    }

    /// The token to present right now: the live source if attached, else the seed.
    fn current_token(&self, token_rx: &Option<tokio::sync::watch::Receiver<String>>) -> String {
        match token_rx {
            Some(rx) => rx.borrow().clone(),
            None => self.config.jwt.clone(),
        }
    }

    /// Wait until the token to present is not expired (see [`expired_for_join`]):
    /// returns at once for a valid token, otherwise on the next token the refresh
    /// publishes that is valid. `false` when cancelled first. The token judged is the
    /// one the session would join with: the bus's last value, even once the bus has
    /// closed. A closed bus, or a fixed token, can never change, so an expired one
    /// waits for the cancel: the session that owns it ends it.
    async fn wait_for_joinable_token(&self, cancel: &CancellationToken) -> bool {
        let mut token_rx = self.token_rx.clone();
        let mut logged = false;
        loop {
            if let Some(rx) = token_rx.as_mut() {
                rx.borrow_and_update();
            }
            if !expired_for_join(&self.current_token(&token_rx), unix_now()) {
                return true;
            }
            if !logged {
                logged = true;
                info!("realtime: access token expired — waiting for the refreshed token before connecting");
            }
            let changed = tokio::select! {
                _ = cancel.cancelled() => return false,
                changed = wait_token_change(&mut token_rx) => changed,
            };
            if changed.is_err() {
                cancel.cancelled().await;
                return false;
            }
        }
    }

    /// Run until `cancel` fires (or the receiver behind `tx` is dropped),
    /// reconnecting with jittered exponential backoff on transport failure. The
    /// backoff **resets** after any connection that actually established, so a
    /// drop following a long-healthy session retries fast rather than at the cap.
    ///
    /// Because this loop hides every reconnect from its caller, it is also what
    /// announces the resulting subscription gaps: `covered` tracks coverage
    /// **across** sessions, so a socket that drops while subscribed emits a
    /// [`PullEvent::SubscriptionLost`] here and the next session's completed
    /// re-join emits the matching [`PullEvent::Subscribed`].
    pub async fn run(&self, cancel: CancellationToken, tx: mpsc::Sender<PullEvent>) -> Result<()> {
        let mut backoff = RECONNECT_BASE;
        let mut covered = false;
        loop {
            if cancel.is_cancelled() {
                return Ok(());
            }
            // A socket opened with an expired token can only have its joins refused:
            // wait for the refreshed token first.
            if !self.wait_for_joinable_token(&cancel).await {
                return Ok(());
            }
            let (end, established) = self.run_session(&cancel, &tx, &mut covered).await;
            match end {
                SessionEnd::Stop => return Ok(()),
                SessionEnd::Disconnected(err) => {
                    // The connection is gone: lower the `established` signal until a
                    // reconnect joins every channel again, so the status built on it
                    // leaves `Connected` while the cloud cannot be reached.
                    self.signal_established(false);
                    // The socket is gone, so any coverage it had is gone with it.
                    // Announced here rather than in the session so it is emitted
                    // exactly once per drop, on every exit path.
                    if !note_coverage(&mut covered, false, &tx).await {
                        return Ok(());
                    }
                    if established {
                        backoff = RECONNECT_BASE;
                    }
                    let wait = jittered(backoff);
                    warn!(error = %err, retry_in_ms = wait.as_millis() as u64, "realtime: disconnected, reconnecting");
                    tokio::select! {
                        _ = cancel.cancelled() => return Ok(()),
                        _ = tokio::time::sleep(wait) => {}
                    }
                    backoff = next_backoff(backoff);
                }
            }
        }
    }

    /// One connection lifecycle: connect → join all channels → heartbeat + read
    /// loop. Returns the end reason plus whether the session was ever
    /// established (a join confirmed), which drives the backoff reset.
    ///
    /// `covered` is the caller's cross-session view of subscription coverage; this
    /// keeps it in step and emits the corresponding [`PullEvent`] on each
    /// transition (see [`note_coverage`]).
    async fn run_session(
        &self,
        cancel: &CancellationToken,
        tx: &mpsc::Sender<PullEvent>,
        covered: &mut bool,
    ) -> (SessionEnd, bool) {
        let url = build_ws_url(&self.config.supabase_url, &self.config.anon_key);
        // Raced against cancel: during an outage the OS connect timeout is about 75 s,
        // and a sign-out must not wait that long.
        let connected = tokio::select! {
            _ = cancel.cancelled() => return (SessionEnd::Stop, false),
            r = connect_async(url.as_str()) => r,
        };
        let (ws, _resp) = match connected {
            Ok(ok) => ok,
            Err(e) => {
                return (
                    SessionEnd::Disconnected(anyhow::Error::new(e).context("ws connect")),
                    false,
                )
            }
        };
        info!(schema = %self.config.schema, tables = ?self.config.tables, "realtime: connected, joining channels");
        let (mut write, mut read) = ws.split();
        let mut state = SessionState::new(&self.config.schema, &self.config.tables);

        // Per-session view of the token bus so we can react to refreshes; cloned
        // because `changed()` needs `&mut`. Mark it caught-up to the current value
        // so a clone made after an earlier rotation doesn't fire `changed()` on its
        // first poll and drive a spurious leave+re-join right after the join.
        let mut token_rx = self.token_rx.clone();
        if let Some(rx) = token_rx.as_mut() {
            rx.borrow_and_update();
        }
        let mut current_token = self.current_token(&token_rx);

        // Join every table channel (explicit — no auto-rejoin on reconnect).
        if self.joins_ready(&mut state, &current_token) {
            if let Err(e) =
                drive_joins(&mut write, &self.config.schema, &current_token, &mut state).await
            {
                return (SessionEnd::Disconnected(e), state.established);
            }
        }

        let mut hb = interval(self.config.heartbeat);
        hb.tick().await; // consume the immediate first tick

        loop {
            tokio::select! {
                _ = cancel.cancelled() => {
                    // Best-effort leave on graceful shutdown.
                    graceful_leave_all(&mut write, &mut state).await;
                    return (SessionEnd::Stop, state.established);
                }
                changed = wait_token_change(&mut token_rx) => {
                    match changed {
                        Ok(()) => {
                            let previous = std::mem::replace(
                                &mut current_token,
                                self.current_token(&token_rx),
                            );
                            state.token_generation += 1;
                            if refresh_in_place(&previous, &current_token, unix_now()) {
                                // The same sign-in, renewed: every joined channel takes
                                // the new token where it stands, so the subscription
                                // keeps covering every table and no gap opens. A
                                // channel not joined yet joins with it below.
                                hand_token_to_channels(&mut write, &current_token, &mut state)
                                    .await;
                                info!("realtime: access token refreshed — handed to every joined channel in place");
                            } else {
                                // Identity reset: the token is for another identity (or
                                // its identity cannot be read, or it is expired). Leave
                                // every live channel with the new token pending; each
                                // channel re-joins only once its `phx_leave` is
                                // acknowledged (handled below the `select!`, driven by the
                                // inbound leave replies), so RLS re-binds to the new
                                // identity without discarding a join ref whose leave is
                                // still in flight.
                                leave_for_rotation(&mut write, &mut state).await;
                                info!("realtime: access token changed identity — leaving channels, re-joining with the new token on leave ack");
                            }
                        }
                        // Token bus closed (refresh loop ended) — stop reacting;
                        // the current token rides out the rest of the session.
                        Err(_) => token_rx = None,
                    }
                }
                _ = hb.tick() => {
                    if !state.heartbeat_due() {
                        return (
                            SessionEnd::Disconnected(anyhow::anyhow!(
                                "{MAX_MISSED_HEARTBEATS} heartbeats unanswered (half-open connection)"
                            )),
                            state.established,
                        );
                    }
                    let r = state.alloc_ref();
                    if let Err(e) = send(&mut write, &heartbeat_message(&r)).await {
                        return (SessionEnd::Disconnected(e.context("heartbeat send")), state.established);
                    }
                    state.heartbeat_sent(r);
                    trace!("realtime: heartbeat sent");
                }
                inbound = read.next() => {
                    match inbound {
                        Some(Ok(Message::Text(text))) => {
                            match PhxMessage::decode(text.as_str()) {
                                Ok(pm) => match self.on_message(&mut state, pm, tx).await {
                                    Step::Continue => {}
                                    Step::Stop => return (SessionEnd::Stop, state.established),
                                    Step::Reconnect(e) => return (SessionEnd::Disconnected(e), state.established),
                                },
                                Err(e) => {
                                    // Redact the frame: an undecodable postgres_changes payload can
                                    // still carry full node rows (content/PII). Log only its length
                                    // and a short prefix, never the whole frame.
                                    let preview: String = text.chars().take(100).collect();
                                    warn!(
                                        error = %e,
                                        frame_len = text.len(),
                                        frame_preview = %preview,
                                        "realtime: undecodable message"
                                    );
                                }
                            }
                        }
                        Some(Ok(Message::Ping(p))) => { let _ = write.send(Message::Pong(p)).await; }
                        Some(Ok(Message::Close(frame))) => {
                            return (SessionEnd::Disconnected(anyhow::anyhow!("server closed: {frame:?}")), state.established);
                        }
                        Some(Ok(_)) => {} // binary / pong — ignore
                        Some(Err(e)) => return (SessionEnd::Disconnected(anyhow::Error::new(e).context("ws read")), state.established),
                        None => return (SessionEnd::Disconnected(anyhow::anyhow!("stream ended")), state.established),
                    }
                }
            }

            // Converge channels toward Joined: (re-)join any channel that is idle
            // (`Left`, no pending leave) and still wants to be joined. This is how
            // a channel left during a token rotation re-joins — once its leave ack
            // flipped it back to `Left` in `on_message`. It is a cheap no-op when
            // every channel is already Joining/Joined, and never blocks the loop.
            // Held while the token is expired: the next token on the bus wakes the
            // loop and joins.
            if self.joins_ready(&mut state, &current_token) {
                if let Err(e) =
                    drive_joins(&mut write, &self.config.schema, &current_token, &mut state).await
                {
                    return (
                        SessionEnd::Disconnected(e.context("re-join drive")),
                        state.established,
                    );
                }
            }

            // Announce any coverage change this iteration produced — a rotation's
            // leaves going out, a leave ack dropping a channel back to `Joining`, a
            // rejected join, or the last outstanding join being confirmed. Evaluated
            // once per iteration, after the join drive, so the emitted state is the
            // settled one rather than an intermediate.
            if !note_coverage(covered, state.fully_subscribed(), tx).await {
                return (SessionEnd::Stop, state.established);
            }
        }
    }

    /// React to one classified inbound message, updating session state.
    ///
    /// A `phx_reply` is correlated to its ref:
    /// - a heartbeat reply clears the liveness counter;
    /// - a **leave** reply (`ok` or `error` — both mean the old subscription is
    ///   gone) flips the channel back to `Left` and clears its join ref, so the
    ///   post-`select!` join drive can re-join it with the fresh token;
    /// - a **join** reply either confirms the channel (`Joined`) — signalling
    ///   `established` once *all* channels are joined — or, on error, re-joins the
    ///   channel on the live socket up to [`MAX_JOIN_ATTEMPTS`] times (a rejection
    ///   just after a token rotation is usually transient) before escalating to a
    ///   full reconnect, since a permanently rejected join would otherwise leave
    ///   that table silently unsubscribed for the life of the connection.
    ///
    /// Note: a `Change` is forwarded to `tx` unconditionally, independent of any
    /// channel's join state, so broadcasts keep flowing throughout a rotation.
    async fn on_message(
        &self,
        state: &mut SessionState,
        msg: PhxMessage,
        tx: &mpsc::Sender<PullEvent>,
    ) -> Step {
        match classify(&msg) {
            Inbound::Change(change) => {
                if tx.send(PullEvent::Change(change)).await.is_err() {
                    debug!("realtime: apply receiver dropped, stopping");
                    return Step::Stop;
                }
            }
            Inbound::Reply {
                msg_ref,
                status,
                response,
            } => {
                let Some(rr) = msg_ref.as_deref() else {
                    return Step::Continue;
                };
                // Heartbeat reply → clear the liveness counter.
                if Some(rr) == state.last_heartbeat_ref.as_deref() {
                    state.awaiting_heartbeat = false;
                    state.missed_heartbeats = 0;
                    return Step::Continue;
                }
                // Leave reply → the old subscription is torn down. Only now is it
                // safe to clear the join ref and mark the channel `Left`; the join
                // drive re-joins it if it still wants to be joined.
                if let Some(ch) = state
                    .channels
                    .iter_mut()
                    .find(|c| c.leave_ref.as_deref() == Some(rr))
                {
                    ch.leave_ref = None;
                    ch.join_ref = None;
                    ch.state = JoinState::Left;
                    // A completed leave begins a fresh join lifecycle (typically a
                    // token rotation), so the re-join under the new identity gets a
                    // full grace window rather than inheriting a stale rejection count.
                    ch.join_attempts = 0;
                    debug!(topic = %ch.topic, "realtime: channel leave acknowledged");
                    return Step::Continue;
                }
                // Join reply → confirm the channel, or reconnect on rejection.
                if let Some(idx) = state
                    .channels
                    .iter()
                    .position(|c| c.join_ref.as_deref() == Some(rr))
                {
                    match status {
                        ReplyStatus::Ok => {
                            state.channels[idx].state = JoinState::Joined;
                            state.channels[idx].join_attempts = 0;
                            debug!(msg_ref = rr, topic = %state.channels[idx].topic, "realtime: channel join confirmed");
                            // Signal a real connection only once every channel is
                            // joined, so the orchestrator flips to Connected on a
                            // fully-subscribed session (not the first channel).
                            if state.all_joined() && !state.established {
                                state.established = true;
                                self.signal_established(true);
                                debug!("realtime: all channels joined — session established");
                            }
                        }
                        ReplyStatus::Error if refused_as_expired(&response) => {
                            // The token expired by the server's clock. Retrying it, or
                            // reconnecting, can only be refused again: hold this
                            // token's joins until the next one arrives on the bus. A
                            // refusal of a token already replaced holds nothing:
                            // `joins_allowed` compares with the current generation.
                            let ch = &mut state.channels[idx];
                            let generation = ch.join_generation;
                            warn!(
                                topic = %ch.topic,
                                "realtime: phx_join refused, the access token expired — waiting for the refreshed token"
                            );
                            ch.state = JoinState::Left;
                            ch.join_ref = None;
                            state.refused_generation = Some(generation);
                            if let Some(sync_state) = &self.expiry_report {
                                if sync_state.lock().await.note_jwt_expired() {
                                    warn!("sign-in expired: Realtime refused a join because the access token expired; refreshing it");
                                    crate::auth::begin_signed_out_refusals();
                                }
                            }
                            return Step::Continue;
                        }
                        ReplyStatus::Error => {
                            let ch = &mut state.channels[idx];
                            ch.join_attempts += 1;
                            if ch.join_attempts >= MAX_JOIN_ATTEMPTS {
                                return Step::Reconnect(anyhow::anyhow!(
                                    "phx_join rejected {} times (ref {rr}): {response}",
                                    ch.join_attempts
                                ));
                            }
                            // Transient rejection (common right after a token
                            // rotation): re-join this channel on the still-open
                            // socket rather than tearing every channel down. Reset it
                            // to `Left` so the post-`select!` join drive re-sends its
                            // `phx_join`; the socket and every other channel's
                            // subscription stay alive through the grace window.
                            warn!(
                                topic = %ch.topic,
                                attempt = ch.join_attempts,
                                max = MAX_JOIN_ATTEMPTS,
                                "realtime: phx_join rejected — re-joining on the live socket before a full reconnect"
                            );
                            ch.state = JoinState::Left;
                            ch.join_ref = None;
                            return Step::Continue;
                        }
                    }
                }
            }
            Inbound::ChannelEnded {
                topic,
                event,
                join_ref,
            } => {
                // Only a channel that is up (or being joined) with no leave of ours
                // in flight has lost its subscription. The server also closes a
                // channel after a leave we sent (rotation, shutdown), which is not a
                // loss.
                let Some(ch) = state.channels.iter_mut().find(|c| c.topic == topic) else {
                    return Step::Continue;
                };
                if ch.leave_ref.is_some() || ch.state == JoinState::Left {
                    return Step::Continue;
                }
                // The end of an earlier instance of this topic: the one a leave
                // already took down, or the one the current join replaced. It arrives
                // after the leave was acknowledged, while the new join is in flight;
                // the current instance is untouched.
                if join_ref.is_some() && join_ref != ch.join_ref {
                    debug!(%topic, %event, ended = ?join_ref, current = ?ch.join_ref, "realtime: end of a channel instance already replaced — ignored");
                    return Step::Continue;
                }
                let now = std::time::Instant::now();
                if ch
                    .last_ended
                    .is_none_or(|t| now.duration_since(t) > ENDED_WINDOW)
                {
                    ch.ended_count = 0;
                }
                ch.last_ended = Some(now);
                ch.ended_count += 1;
                if ch.ended_count >= MAX_CHANNEL_ENDS {
                    return Step::Reconnect(anyhow::anyhow!(
                        "channel {topic} ended by the server {} times ({event})",
                        ch.ended_count
                    ));
                }
                // Back to `Left` so coverage reads as lost and the join drive
                // re-joins it on the live socket.
                warn!(%topic, %event, count = ch.ended_count, "realtime: channel ended by the server — re-joining");
                ch.state = JoinState::Left;
                ch.join_ref = None;
                let wait = REJOIN_BACKOFF * 2u32.pow(ch.ended_count - 1);
                tokio::time::sleep(wait).await;
            }
            // A refused token (in place or on a join) is reported here before the
            // server ends the channel.
            Inbound::System(payload)
                if payload.get("status").and_then(serde_json::Value::as_str) == Some("error") =>
            {
                warn!(
                    topic = %msg.topic,
                    message = %payload.get("message").and_then(serde_json::Value::as_str).unwrap_or(""),
                    "realtime: the server reported an error on a channel"
                );
            }
            Inbound::System(payload) => debug!(%payload, "realtime: system event"),
            Inbound::Other { event } => trace!(%event, "realtime: ignoring event"),
        }
        Step::Continue
    }
}

/// Emit a subscription-coverage transition on the pull channel, keeping the
/// caller's `covered` flag in step. A no-op when nothing changed, so it is safe to
/// call on every loop iteration.
///
/// Returns `false` when the apply receiver is gone (the caller must stop). The send
/// is `await`ed on the same channel the rows travel on, so the marker keeps its
/// position in the stream even under backpressure — that ordering is the whole
/// point of the in-band design.
async fn note_coverage(
    covered: &mut bool,
    now_covered: bool,
    tx: &mpsc::Sender<PullEvent>,
) -> bool {
    if *covered == now_covered {
        return true;
    }
    *covered = now_covered;
    let event = if now_covered {
        info!("realtime: every channel subscribed — pull coverage established");
        PullEvent::Subscribed
    } else {
        warn!("realtime: pull coverage interrupted — changes committed from here are not delivered until re-subscribed");
        PullEvent::SubscriptionLost
    };
    tx.send(event).await.is_ok()
}

/// Next backoff: double, capped at the max. Pure so the decay is testable.
fn next_backoff(current: Duration) -> Duration {
    (current * 2).min(RECONNECT_MAX)
}

/// Converge channels toward `Joined`: `phx_join` every channel that still
/// [`wants_join`](Channel::wants_join), is idle (`Left`), and has no `phx_leave`
/// in flight, recording each join ref so its reply can be matched back. Drives
/// both the initial join and each post-rotation re-join. Idempotent — a no-op for
/// channels already `Joining`/`Joined` or still awaiting a leave ack.
async fn drive_joins<S>(
    write: &mut S,
    schema: &str,
    token: &str,
    state: &mut SessionState,
) -> Result<()>
where
    S: SinkExt<Message> + Unpin,
    <S as futures::Sink<Message>>::Error: std::error::Error + Send + Sync + 'static,
{
    let pending: Vec<usize> = state
        .channels
        .iter()
        .enumerate()
        .filter(|(_, c)| c.wants_join && c.state == JoinState::Left && c.leave_ref.is_none())
        .map(|(i, _)| i)
        .collect();
    for i in pending {
        let r = state.alloc_ref();
        let table = state.channels[i].table.clone();
        send(write, &join_message(schema, &table, token, &r))
            .await
            .with_context(|| format!("phx_join {table}"))?;
        let generation = state.token_generation;
        let ch = &mut state.channels[i];
        ch.join_ref = Some(r);
        ch.state = JoinState::Joining;
        ch.join_generation = generation;
    }
    Ok(())
}

/// Identity reset: `phx_leave` every live channel (`Joining`/`Joined`) that is not
/// already leaving, recording each leave ref. The channel keeps its `join_ref` and
/// state until the leave is acknowledged (see [`RealtimeClient::on_message`]) — the
/// re-join is deferred to [`drive_joins`] once the channel flips back to `Left`.
/// Best-effort: a failed send leaves the channel untouched (no `leave_ref`), so a
/// broken socket surfaces via the read/heartbeat path rather than stalling here.
async fn leave_for_rotation<S>(write: &mut S, state: &mut SessionState)
where
    S: SinkExt<Message> + Unpin,
    <S as futures::Sink<Message>>::Error: std::error::Error + Send + Sync + 'static,
{
    let live: Vec<usize> = state
        .channels
        .iter()
        .enumerate()
        .filter(|(_, c)| c.state != JoinState::Left && c.leave_ref.is_none())
        .map(|(i, _)| i)
        .collect();
    for i in live {
        let r = state.alloc_ref();
        let topic = state.channels[i].topic.clone();
        let join_ref = state.channels[i].join_ref.clone();
        if send(write, &leave_message(&topic, &r, join_ref.as_deref()))
            .await
            .is_ok()
        {
            state.channels[i].leave_ref = Some(r);
        }
    }
}

/// In-place refresh: send `token` as an `access_token` to every live channel
/// (`Joining`/`Joined`) that is not being left, addressed to its current instance by
/// join ref. Nothing changes in the session state: the channels stay as they are, so
/// coverage is never interrupted. The server answers nothing on success; a refusal ends
/// the channel, which [`RealtimeClient::on_message`] handles like any channel the
/// server ends (re-join with the current token, gap replayed). Best-effort: a send that
/// fails leaves the channel on its old token, and a broken socket surfaces through the
/// read/heartbeat path.
async fn hand_token_to_channels<S>(write: &mut S, token: &str, state: &mut SessionState)
where
    S: SinkExt<Message> + Unpin,
    <S as futures::Sink<Message>>::Error: std::error::Error + Send + Sync + 'static,
{
    let live: Vec<(usize, String)> = state
        .channels
        .iter()
        .enumerate()
        .filter(|(_, c)| c.state != JoinState::Left && c.leave_ref.is_none())
        .filter_map(|(i, c)| c.join_ref.clone().map(|j| (i, j)))
        .collect();
    for (i, join_ref) in live {
        let r = state.alloc_ref();
        let topic = state.channels[i].topic.clone();
        if let Err(e) = send(
            write,
            &protocol::access_token_message(&topic, token, &r, &join_ref),
        )
        .await
        {
            warn!(%topic, error = %e, "realtime: could not hand the refreshed token to a channel");
        }
    }
}

/// Best-effort `phx_leave` every live channel on graceful shutdown. Clears
/// `wants_join` so nothing re-joins, and ignores send errors — we are tearing the
/// socket down regardless.
async fn graceful_leave_all<S>(write: &mut S, state: &mut SessionState)
where
    S: SinkExt<Message> + Unpin,
    <S as futures::Sink<Message>>::Error: std::error::Error + Send + Sync + 'static,
{
    let live: Vec<usize> = state
        .channels
        .iter()
        .enumerate()
        .filter(|(_, c)| c.state != JoinState::Left)
        .map(|(i, _)| i)
        .collect();
    for i in live {
        let r = state.alloc_ref();
        let topic = state.channels[i].topic.clone();
        let join_ref = state.channels[i].join_ref.clone();
        state.channels[i].wants_join = false;
        let _ = send(write, &leave_message(&topic, &r, join_ref.as_deref())).await;
    }
}

/// Await the next token change. With no token source attached this never
/// resolves, so the caller's `select!` arm is simply inert. On a change the
/// caller hands the token over in place or leaves+re-joins; on sender-drop
/// (`Err`) the caller stops reacting.
async fn wait_token_change(
    rx: &mut Option<tokio::sync::watch::Receiver<String>>,
) -> Result<(), tokio::sync::watch::error::RecvError> {
    match rx {
        Some(r) => r.changed().await,
        None => std::future::pending().await,
    }
}

/// Encode + send a Phoenix message as a websocket text frame.
async fn send<S>(write: &mut S, msg: &PhxMessage) -> Result<()>
where
    S: SinkExt<Message> + Unpin,
    <S as futures::Sink<Message>>::Error: std::error::Error + Send + Sync + 'static,
{
    let text = msg.encode().context("encode phx message")?;
    write
        .send(Message::Text(text))
        .await
        .context("send phx message")?;
    Ok(())
}

/// Apply ±25% jitter to a backoff duration so reconnecting clients don't
/// thundering-herd the server.
fn jittered(base: Duration) -> Duration {
    let millis = base.as_millis() as f64;
    let factor = rand::thread_rng().gen_range(0.75..1.25);
    Duration::from_millis((millis * factor) as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jitter_stays_within_bounds() {
        let base = Duration::from_millis(1000);
        for _ in 0..200 {
            let j = jittered(base).as_millis();
            assert!((750..=1250).contains(&j), "jitter {j} out of range");
        }
    }

    #[test]
    fn config_defaults_to_25s_heartbeat() {
        let c = RealtimeConfig::new(
            "https://x.supabase.co",
            "anon",
            "jwt",
            "tenant_demo",
            vec!["nodes".into()],
        );
        assert_eq!(c.heartbeat, DEFAULT_HEARTBEAT);
    }

    #[test]
    fn backoff_doubles_and_caps() {
        assert_eq!(
            next_backoff(Duration::from_millis(500)),
            Duration::from_secs(1)
        );
        assert_eq!(next_backoff(Duration::from_secs(1)), Duration::from_secs(2));
        assert_eq!(next_backoff(Duration::from_secs(20)), RECONNECT_MAX); // 40s capped at 30s
        assert_eq!(next_backoff(RECONNECT_MAX), RECONNECT_MAX);
    }

    #[test]
    fn heartbeat_liveness_forces_reconnect_after_consecutive_misses() {
        let mut s = SessionState::default();
        // First tick: nothing outstanding → ok, then we "send" one.
        assert!(s.heartbeat_due());
        s.heartbeat_sent("1".into());
        // Reply arrives → counter clears.
        s.awaiting_heartbeat = false;
        s.missed_heartbeats = 0;
        assert!(s.heartbeat_due());
        s.heartbeat_sent("2".into());
        // No reply: each due-tick increments; the 2nd consecutive miss trips.
        assert!(s.heartbeat_due(), "1 miss tolerated");
        s.heartbeat_sent("3".into());
        assert!(!s.heartbeat_due(), "2nd consecutive miss forces reconnect");
    }

    #[test]
    fn alloc_ref_is_monotonic_strings() {
        let mut s = SessionState::default();
        assert_eq!(s.alloc_ref(), "1");
        assert_eq!(s.alloc_ref(), "2");
        assert_eq!(s.alloc_ref(), "3");
    }

    /// A `Sink<Message>` that just records every frame, so join/leave sequencing
    /// is testable without a socket. Unpin (plain `Vec`), infallible.
    #[derive(Default)]
    struct RecordingSink(Vec<Message>);

    impl futures::Sink<Message> for RecordingSink {
        type Error = std::convert::Infallible;
        fn poll_ready(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }
        fn start_send(
            mut self: std::pin::Pin<&mut Self>,
            item: Message,
        ) -> Result<(), Self::Error> {
            self.0.push(item);
            Ok(())
        }
        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }
        fn poll_close(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    fn sent_text(sink: &RecordingSink) -> Vec<String> {
        sink.0
            .iter()
            .filter_map(|m| match m {
                Message::Text(t) => Some(t.to_string()),
                _ => None,
            })
            .collect()
    }

    use serde_json::{json, Value};
    use tokio::sync::watch;

    fn tables() -> Vec<String> {
        vec!["nodes".to_string(), "relationships".to_string()]
    }

    /// A `RealtimeClient` whose `on_message` can be driven directly, optionally
    /// wired to an `established` signal. `config` is unused by `on_message` — only
    /// `established_tx` matters — so a minimal one suffices.
    fn client(established_tx: Option<watch::Sender<bool>>) -> RealtimeClient {
        let cfg = RealtimeConfig::new(
            "https://x.supabase.co",
            "anon",
            "seed",
            "tenant_demo",
            tables(),
        );
        let mut c = RealtimeClient::new(cfg);
        c.established_tx = established_tx;
        c
    }

    fn reply(r: &str, ok: bool) -> PhxMessage {
        PhxMessage {
            topic: "realtime:tenant_demo:nodes".into(),
            event: "phx_reply".into(),
            payload: json!({ "status": if ok { "ok" } else { "error" }, "response": {} }),
            msg_ref: Some(r.into()),
            join_ref: None,
        }
    }

    fn change_frame(table: &str) -> PhxMessage {
        PhxMessage {
            topic: format!("realtime:tenant_demo:{table}"),
            event: "postgres_changes".into(),
            payload: json!({ "data": {
                "schema": "tenant_demo", "table": table, "type": "INSERT",
                "record": { "id": "x" }, "old_record": null,
            }}),
            msg_ref: None,
            join_ref: None,
        }
    }

    fn state_of(state: &SessionState, i: usize) -> JoinState {
        state.channels[i].state
    }

    fn join_ref_of(state: &SessionState, i: usize) -> Option<String> {
        state.channels[i].join_ref.clone()
    }

    fn leave_ref_of(state: &SessionState, i: usize) -> Option<String> {
        state.channels[i].leave_ref.clone()
    }

    fn attempts_of(state: &SessionState, i: usize) -> u32 {
        state.channels[i].join_attempts
    }

    /// AC 1: each channel walks Left → Joining → Joined, and a rotation returns it
    /// to Left (only after its leave is acked) → Joining → Joined again.
    #[tokio::test]
    async fn channel_walks_left_joining_joined_across_a_rotation() {
        let mut sink = RecordingSink::default();
        let mut state = SessionState::new("tenant_demo", &tables());
        let cli = client(None);
        let (tx, _rx) = mpsc::channel(16);

        assert_eq!(state_of(&state, 0), JoinState::Left, "starts Left");
        assert!(join_ref_of(&state, 0).is_none());

        drive_joins(&mut sink, "tenant_demo", "OLD", &mut state)
            .await
            .expect("initial join");
        assert_eq!(
            state_of(&state, 0),
            JoinState::Joining,
            "join sent → Joining"
        );
        assert!(join_ref_of(&state, 0).is_some());

        let (r0, r1) = (
            join_ref_of(&state, 0).unwrap(),
            join_ref_of(&state, 1).unwrap(),
        );
        cli.on_message(&mut state, reply(&r0, true), &tx).await;
        assert_eq!(state_of(&state, 0), JoinState::Joined, "ok reply → Joined");
        assert_eq!(
            state_of(&state, 1),
            JoinState::Joining,
            "other still Joining"
        );
        cli.on_message(&mut state, reply(&r1, true), &tx).await;
        assert_eq!(state_of(&state, 1), JoinState::Joined);

        // Rotation: leave both. Each returns to Joining only after its leave acks.
        leave_for_rotation(&mut sink, &mut state).await;
        assert_eq!(
            state_of(&state, 0),
            JoinState::Joined,
            "still Joined pre-ack"
        );
        let (l0, l1) = (
            leave_ref_of(&state, 0).unwrap(),
            leave_ref_of(&state, 1).unwrap(),
        );

        cli.on_message(&mut state, reply(&l0, true), &tx).await;
        assert_eq!(state_of(&state, 0), JoinState::Left, "leave ack → Left");
        drive_joins(&mut sink, "tenant_demo", "NEW", &mut state)
            .await
            .expect("re-join ch0");
        assert_eq!(
            state_of(&state, 0),
            JoinState::Joining,
            "re-joins after leave ack"
        );
        assert_eq!(
            state_of(&state, 1),
            JoinState::Joined,
            "ch1 not re-joined while its leave is still pending"
        );

        cli.on_message(&mut state, reply(&l1, true), &tx).await;
        drive_joins(&mut sink, "tenant_demo", "NEW", &mut state)
            .await
            .expect("re-join ch1");
        assert_eq!(state_of(&state, 1), JoinState::Joining);
    }

    /// A cancel arriving while the connection is still being made ends the session at
    /// once, instead of waiting out a stalled handshake. The peer here accepts the TCP
    /// connection and never answers the websocket upgrade.
    #[tokio::test]
    async fn cancel_ends_a_session_stuck_connecting() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let _held = tokio::spawn(async move {
            let mut conns = Vec::new();
            while let Ok((sock, _)) = listener.accept().await {
                conns.push(sock);
            }
        });
        let cfg = RealtimeConfig::new(
            format!("http://127.0.0.1:{port}"),
            "anon",
            "seed",
            "tenant_demo",
            tables(),
        );
        let cli = RealtimeClient::new(cfg);
        let (tx, _rx) = mpsc::channel(4);
        let cancel = CancellationToken::new();
        let canceller = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            canceller.cancel();
        });
        let mut covered = false;
        let (end, established) = tokio::time::timeout(
            Duration::from_secs(5),
            cli.run_session(&cancel, &tx, &mut covered),
        )
        .await
        .expect("a cancel must not wait for the connect");
        assert!(matches!(end, SessionEnd::Stop));
        assert!(!established);
    }

    fn server_event(topic: &str, event: &str) -> PhxMessage {
        PhxMessage {
            topic: topic.into(),
            event: event.into(),
            payload: json!({}),
            msg_ref: None,
            join_ref: None,
        }
    }

    /// A channel the server closes or errors after the join no longer receives
    /// changes: it leaves `Joined` (so coverage reads as lost) and is re-joined on
    /// the live socket; a close that answers our own leave changes nothing.
    #[tokio::test]
    async fn a_channel_ended_by_the_server_is_no_longer_joined_and_rejoins() {
        let mut sink = RecordingSink::default();
        let mut state = SessionState::new("tenant_demo", &tables());
        let cli = client(None);
        let (tx, _rx) = mpsc::channel(16);
        drive_joins(&mut sink, "tenant_demo", "TOK", &mut state)
            .await
            .unwrap();
        for i in 0..2 {
            let r = join_ref_of(&state, i).unwrap();
            cli.on_message(&mut state, reply(&r, true), &tx).await;
        }
        assert!(state.fully_subscribed());

        let step = cli
            .on_message(
                &mut state,
                server_event("realtime:tenant_demo:nodes", "phx_close"),
                &tx,
            )
            .await;
        assert!(matches!(step, Step::Continue));
        assert!(!state.fully_subscribed(), "coverage is lost");
        assert_eq!(state_of(&state, 0), JoinState::Left);
        drive_joins(&mut sink, "tenant_demo", "TOK", &mut state)
            .await
            .unwrap();
        assert_eq!(state_of(&state, 0), JoinState::Joining, "re-joined");

        // A close for a channel whose leave we sent is not a loss.
        let r = join_ref_of(&state, 0).unwrap();
        cli.on_message(&mut state, reply(&r, true), &tx).await;
        leave_for_rotation(&mut sink, &mut state).await;
        cli.on_message(
            &mut state,
            server_event("realtime:tenant_demo:relationships", "phx_close"),
            &tx,
        )
        .await;
        assert_eq!(state_of(&state, 1), JoinState::Joined);
        assert!(leave_ref_of(&state, 1).is_some());
    }

    /// A channel the server keeps ending escalates to a full reconnect.
    #[tokio::test]
    async fn a_channel_the_server_keeps_ending_reconnects() {
        let mut sink = RecordingSink::default();
        let mut state = SessionState::new("tenant_demo", &tables());
        let cli = client(None);
        let (tx, _rx) = mpsc::channel(16);
        let mut last = Step::Continue;
        for _ in 0..MAX_CHANNEL_ENDS {
            drive_joins(&mut sink, "tenant_demo", "TOK", &mut state)
                .await
                .unwrap();
            // The server accepts every join, then ends the channel.
            let r = join_ref_of(&state, 0).unwrap();
            cli.on_message(&mut state, reply(&r, true), &tx).await;
            last = cli
                .on_message(
                    &mut state,
                    server_event("realtime:tenant_demo:nodes", "phx_error"),
                    &tx,
                )
                .await;
        }
        assert!(matches!(last, Step::Reconnect(_)));
    }

    /// A rejected `phx_join` re-joins the channel on the LIVE socket (Step::Continue)
    /// for the first `MAX_JOIN_ATTEMPTS - 1` refusals — never tearing the connection —
    /// and only escalates to a full reconnect once the grace is exhausted.
    #[tokio::test]
    async fn phx_join_rejection_retries_on_live_socket_then_reconnects() {
        let mut sink = RecordingSink::default();
        let mut state = SessionState::new("tenant_demo", &tables());
        let cli = client(None);
        let (tx, _rx) = mpsc::channel(16);

        // The first MAX_JOIN_ATTEMPTS-1 rejections re-join ch0 on the open socket.
        for attempt in 1..MAX_JOIN_ATTEMPTS {
            drive_joins(&mut sink, "tenant_demo", "TOK", &mut state)
                .await
                .expect("(re-)join sent");
            let r = join_ref_of(&state, 0).expect("ch0 join in flight");
            let step = cli.on_message(&mut state, reply(&r, false), &tx).await;
            assert!(
                matches!(step, Step::Continue),
                "attempt {attempt}: rejection re-joins on the live socket, not a reconnect"
            );
            assert_eq!(
                state_of(&state, 0),
                JoinState::Left,
                "channel reset to Left so the join drive re-sends"
            );
            assert_eq!(attempts_of(&state, 0), attempt, "rejection counted");
        }

        // The MAX_JOIN_ATTEMPTS-th rejection exhausts the grace → full reconnect.
        drive_joins(&mut sink, "tenant_demo", "TOK", &mut state)
            .await
            .expect("final join sent");
        let r = join_ref_of(&state, 0).unwrap();
        let step = cli.on_message(&mut state, reply(&r, false), &tx).await;
        assert!(
            matches!(step, Step::Reconnect(_)),
            "grace exhausted → full reconnect"
        );
    }

    /// A confirmed join clears the rejection counter, so a later transient rejection
    /// gets a fresh grace window rather than immediately reconnecting.
    #[tokio::test]
    async fn a_confirmed_join_resets_the_rejection_grace() {
        let mut sink = RecordingSink::default();
        let mut state = SessionState::new("tenant_demo", &tables());
        let cli = client(None);
        let (tx, _rx) = mpsc::channel(16);

        // One rejection bumps the counter.
        drive_joins(&mut sink, "tenant_demo", "TOK", &mut state)
            .await
            .expect("join sent");
        let r = join_ref_of(&state, 0).unwrap();
        assert!(matches!(
            cli.on_message(&mut state, reply(&r, false), &tx).await,
            Step::Continue
        ));
        assert_eq!(attempts_of(&state, 0), 1);

        // A successful join resets it to 0.
        drive_joins(&mut sink, "tenant_demo", "TOK", &mut state)
            .await
            .expect("re-join sent");
        let r = join_ref_of(&state, 0).unwrap();
        cli.on_message(&mut state, reply(&r, true), &tx).await;
        assert_eq!(state_of(&state, 0), JoinState::Joined);
        assert_eq!(
            attempts_of(&state, 0),
            0,
            "confirmed join clears the counter"
        );
    }

    /// A token rotation (leave → re-join under the new identity) also grants a fresh
    /// grace window, so a stale rejection count from before the rotation doesn't
    /// prematurely shorten the new identity's retries.
    #[tokio::test]
    async fn a_token_rotation_resets_the_rejection_grace() {
        let mut sink = RecordingSink::default();
        let mut state = SessionState::new("tenant_demo", &tables());
        let cli = client(None);
        let (tx, _rx) = mpsc::channel(16);

        // Accrue a rejection on ch0; it re-joins (Joining) carrying attempts = 1.
        drive_joins(&mut sink, "tenant_demo", "OLD", &mut state)
            .await
            .expect("join sent");
        let r = join_ref_of(&state, 0).unwrap();
        cli.on_message(&mut state, reply(&r, false), &tx).await;
        drive_joins(&mut sink, "tenant_demo", "OLD", &mut state)
            .await
            .expect("re-join sent");
        assert_eq!(attempts_of(&state, 0), 1);
        assert_eq!(state_of(&state, 0), JoinState::Joining);

        // A token rotation leaves the channel; on the leave ack it returns to Left
        // with a fresh grace window (attempts reset), not the stale count.
        leave_for_rotation(&mut sink, &mut state).await;
        let l0 = leave_ref_of(&state, 0).expect("leave in flight");
        cli.on_message(&mut state, reply(&l0, true), &tx).await;
        assert_eq!(state_of(&state, 0), JoinState::Left);
        assert_eq!(
            attempts_of(&state, 0),
            0,
            "a rotation grants a fresh grace window"
        );
    }

    /// AC 2: the `established` signal (and the backoff-reset latch) fire only once
    /// EVERY channel is confirmed Joined — not on the first channel.
    #[tokio::test]
    async fn established_signalled_only_after_all_channels_joined() {
        let mut sink = RecordingSink::default();
        let mut state = SessionState::new("tenant_demo", &tables());
        let (sig_tx, sig_rx) = watch::channel(false);
        let cli = client(Some(sig_tx));
        let (tx, _rx) = mpsc::channel(16);

        drive_joins(&mut sink, "tenant_demo", "OLD", &mut state)
            .await
            .expect("join");
        let (r0, r1) = (
            join_ref_of(&state, 0).unwrap(),
            join_ref_of(&state, 1).unwrap(),
        );

        cli.on_message(&mut state, reply(&r0, true), &tx).await;
        assert!(
            !state.established,
            "one of two joined → not yet established"
        );
        assert!(!*sig_rx.borrow(), "signal not fired on the first channel");

        cli.on_message(&mut state, reply(&r1, true), &tx).await;
        assert!(state.established, "all joined → established latched");
        assert!(
            *sig_rx.borrow(),
            "signal fires once all channels are joined"
        );
    }

    /// AC 3: a channel's join ref is retained through the leave — it is cleared
    /// only when the `phx_leave` is acknowledged, never the instant it is sent.
    #[tokio::test]
    async fn join_ref_retained_until_leave_acked() {
        let mut sink = RecordingSink::default();
        let mut state = SessionState::new("tenant_demo", &tables());
        let cli = client(None);
        let (tx, _rx) = mpsc::channel(16);

        drive_joins(&mut sink, "tenant_demo", "OLD", &mut state)
            .await
            .expect("join");
        let (r0, r1) = (
            join_ref_of(&state, 0).unwrap(),
            join_ref_of(&state, 1).unwrap(),
        );
        cli.on_message(&mut state, reply(&r0, true), &tx).await;
        cli.on_message(&mut state, reply(&r1, true), &tx).await;

        leave_for_rotation(&mut sink, &mut state).await;
        for i in 0..2 {
            assert!(
                join_ref_of(&state, i).is_some(),
                "join ref kept while leave in flight (ch{i})"
            );
            assert!(
                leave_ref_of(&state, i).is_some(),
                "leave ref recorded (ch{i})"
            );
        }

        let l0 = leave_ref_of(&state, 0).unwrap();
        cli.on_message(&mut state, reply(&l0, true), &tx).await;
        assert!(
            join_ref_of(&state, 0).is_none(),
            "join ref cleared only after leave ack"
        );
        assert!(
            leave_ref_of(&state, 0).is_none(),
            "leave ref cleared on ack"
        );
        assert!(
            join_ref_of(&state, 1).is_some(),
            "ch1 join ref still held — its leave is unacked"
        );
    }

    /// A leave that the server rejects (error reply) is treated as "left" too, so a
    /// channel can never stall waiting for a leave ack that will never be an `ok`.
    #[tokio::test]
    async fn leave_error_reply_still_clears_the_channel() {
        let mut sink = RecordingSink::default();
        let mut state = SessionState::new("tenant_demo", &tables());
        let cli = client(None);
        let (tx, _rx) = mpsc::channel(16);

        drive_joins(&mut sink, "tenant_demo", "OLD", &mut state)
            .await
            .expect("join");
        let (r0, r1) = (
            join_ref_of(&state, 0).unwrap(),
            join_ref_of(&state, 1).unwrap(),
        );
        cli.on_message(&mut state, reply(&r0, true), &tx).await;
        cli.on_message(&mut state, reply(&r1, true), &tx).await;
        leave_for_rotation(&mut sink, &mut state).await;

        let l0 = leave_ref_of(&state, 0).unwrap();
        cli.on_message(&mut state, reply(&l0, false), &tx).await; // error, not ok
        assert_eq!(
            state_of(&state, 0),
            JoinState::Left,
            "leave error still frees the channel to re-join"
        );
    }

    /// AC 5: across a full token rotation, broadcasts keep flowing to `tx` — a
    /// change arriving while leaves are pending, and one arriving mid re-join, are
    /// both delivered. The re-join carries the NEW token and no OLD-token join.
    ///
    /// NOTE: this exercises the real `on_message`/`drive_joins`/`leave_for_rotation`
    /// path with a recording sink and hand-fed replies (no live socket). "No
    /// broadcast dropped" here means the transport forwards every `Change` it
    /// receives during the rotation — the client never gates delivery on join
    /// state. The server-side leave/re-join gap on a single socket (a change
    /// committed while a topic is momentarily unsubscribed) is out of this layer's
    /// reach and is covered by the reconnect replay→reconcile path.
    #[tokio::test]
    async fn token_rotation_delivers_every_broadcast_and_carries_new_token() {
        let mut sink = RecordingSink::default();
        let mut state = SessionState::new("tenant_demo", &tables());
        let cli = client(None);
        let (tx, mut rx) = mpsc::channel(16);

        // Join + confirm both channels with the OLD token.
        drive_joins(&mut sink, "tenant_demo", "OLD", &mut state)
            .await
            .expect("join");
        let (r0, r1) = (
            join_ref_of(&state, 0).unwrap(),
            join_ref_of(&state, 1).unwrap(),
        );
        cli.on_message(&mut state, reply(&r0, true), &tx).await;
        cli.on_message(&mut state, reply(&r1, true), &tx).await;
        let joins_before = sent_text(&sink)
            .iter()
            .filter(|t| t.contains("phx_join"))
            .count();
        assert_eq!(joins_before, 2);

        // Rotation begins: leave both channels (leaves pending, not yet acked).
        leave_for_rotation(&mut sink, &mut state).await;

        // A broadcast races the leave — it must still reach the apply channel.
        cli.on_message(&mut state, change_frame("nodes"), &tx).await;
        assert!(rx.try_recv().is_ok(), "broadcast during leave not dropped");

        // Leaves ack → channels return to Left → re-join with the NEW token.
        let (l0, l1) = (
            leave_ref_of(&state, 0).unwrap(),
            leave_ref_of(&state, 1).unwrap(),
        );
        cli.on_message(&mut state, reply(&l0, true), &tx).await;
        cli.on_message(&mut state, reply(&l1, true), &tx).await;
        drive_joins(&mut sink, "tenant_demo", "NEW", &mut state)
            .await
            .expect("re-join");

        // Another broadcast arrives mid re-join (new joins not yet confirmed).
        cli.on_message(&mut state, change_frame("relationships"), &tx)
            .await;
        assert!(
            rx.try_recv().is_ok(),
            "broadcast during re-join not dropped"
        );

        // Confirm the new joins.
        let (nr0, nr1) = (
            join_ref_of(&state, 0).unwrap(),
            join_ref_of(&state, 1).unwrap(),
        );
        cli.on_message(&mut state, reply(&nr0, true), &tx).await;
        cli.on_message(&mut state, reply(&nr1, true), &tx).await;
        for i in 0..2 {
            assert_eq!(state_of(&state, i), JoinState::Joined, "ch{i} re-joined");
        }

        // The re-join carried the new token; the leaves preceded it.
        let all = sent_text(&sink);
        let new_joins = all
            .iter()
            .filter(|t| t.contains("phx_join") && t.contains("NEW"))
            .count();
        let leaves = all.iter().filter(|t| t.contains("phx_leave")).count();
        assert_eq!(new_joins, 2, "both channels re-joined with the new token");
        assert_eq!(leaves, 2, "both channels were left before re-joining");
        assert!(
            !all.iter()
                .any(|t| t.contains("phx_join") && t.contains("NEW") && t.contains("OLD")),
            "no frame mixes tokens"
        );
    }

    // ── reconnect / rotation gaps, driven over a real websocket ───────────────

    /// A scriptable stand-in for Supabase Realtime, over a real loopback socket, so
    /// the reconnect and rotation paths below run the ACTUAL transport
    /// (connect → join → read loop → reconnect) rather than a hand-driven state
    /// machine.
    ///
    /// It acks every `phx_join` / `phx_leave` / `heartbeat`, tracks which topics are
    /// currently joined, and each time all `tables` topics are joined pushes one
    /// `postgres_changes` row tagged with the round number — so a test can tell
    /// "delivered before the interruption" from "delivered after it" by row id.
    /// `close_after_round` sends a close frame at the end of that round, which is
    /// the socket drop the client self-heals from.
    ///
    /// Returns the base URL to point a [`RealtimeConfig`] at, plus the server task.
    async fn fake_realtime(
        tables: usize,
        close_after_round: Option<u32>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        use tokio::net::TcpListener;
        use tokio_tungstenite::accept_async;

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let server = tokio::spawn(async move {
            let mut round = 0u32;
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let Ok(mut ws) = accept_async(stream).await else {
                    return;
                };
                let mut joined: std::collections::HashSet<String> = Default::default();
                while let Some(Ok(msg)) = ws.next().await {
                    let Message::Text(text) = msg else { continue };
                    let Ok(pm) = PhxMessage::decode(&text) else {
                        continue;
                    };
                    let reply = json!({
                        "topic": pm.topic,
                        "event": "phx_reply",
                        "ref": pm.msg_ref.clone().unwrap_or_default(),
                        "payload": { "status": "ok", "response": {} },
                    });
                    if ws.send(Message::Text(reply.to_string())).await.is_err() {
                        return;
                    }
                    match pm.event.as_str() {
                        "phx_join" => {
                            joined.insert(pm.topic.clone());
                        }
                        "phx_leave" => {
                            joined.remove(&pm.topic);
                            continue;
                        }
                        _ => continue,
                    }
                    if joined.len() != tables {
                        continue;
                    }
                    // Fully subscribed for this round — broadcast one row.
                    round += 1;
                    let change = json!({
                        "topic": pm.topic,
                        "event": "postgres_changes",
                        "ref": Value::Null,
                        "payload": { "data": {
                            "schema": "tenant_demo", "table": "nodes", "type": "INSERT",
                            "record": { "id": format!("r{round}") }, "old_record": null,
                        }},
                    });
                    if ws.send(Message::Text(change.to_string())).await.is_err() {
                        return;
                    }
                    if close_after_round == Some(round) {
                        let _ = ws.send(Message::Close(None)).await;
                        break; // drop the socket; the client reconnects
                    }
                }
            }
        });
        (format!("http://{addr}"), server)
    }

    /// Render a pull stream as short labels so an assert reads as the timeline it is.
    fn labels(events: &[PullEvent]) -> Vec<String> {
        events
            .iter()
            .map(|e| match e {
                PullEvent::Change(c) => format!(
                    "change:{}",
                    c.record.get("id").and_then(Value::as_str).unwrap_or("?")
                ),
                PullEvent::SubscriptionLost => "lost".to_string(),
                PullEvent::Subscribed => "subscribed".to_string(),
            })
            .collect()
    }

    /// Drain `n` events, or fewer if the stream stalls — a timeout yields what
    /// arrived so the assert reports the actual (short) timeline rather than hanging.
    async fn drain(rx: &mut mpsc::Receiver<PullEvent>, n: usize) -> Vec<PullEvent> {
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            match tokio::time::timeout(Duration::from_secs(15), rx.recv()).await {
                Ok(Some(e)) => out.push(e),
                _ => break,
            }
        }
        out
    }

    /// A client wired to `url`, with the heartbeat pushed out of the way so it can't
    /// interleave with the frames a test is asserting on.
    fn client_for(url: &str, tables: Vec<String>) -> RealtimeClient {
        let mut cfg = RealtimeConfig::new(url, "anon", "SEED", "tenant_demo", tables);
        cfg.heartbeat = Duration::from_secs(3600);
        RealtimeClient::new(cfg)
    }

    /// REGRESSION (pull gap): a transport reconnect MID-STREAM must be bracketed on
    /// the pull channel — `SubscriptionLost` before it, `Subscribed` after — so the
    /// apply side can hold its `sync_seq` cursor across the window.
    ///
    /// Realtime delivers only rows committed while subscribed, and `run` hides the
    /// whole drop→backoff→reconnect→re-join dance from its caller. Without these
    /// markers the post-reconnect row (`r2`) is indistinguishable from the
    /// pre-drop one (`r1`), so its higher `sync_seq` advances the cursor past
    /// everything committed during the outage and the `sync_seq > cursor` replay can
    /// never fetch those rows again.
    #[tokio::test]
    async fn transport_reconnect_mid_stream_is_bracketed_by_gap_markers() {
        let (url, server) = fake_realtime(1, Some(1)).await;
        let client = client_for(&url, vec!["nodes".into()]);
        let cancel = CancellationToken::new();
        let (tx, mut rx) = mpsc::channel(16);
        let run = {
            let cancel = cancel.clone();
            tokio::spawn(async move { client.run(cancel, tx).await })
        };

        let events = drain(&mut rx, 5).await;
        assert_eq!(
            labels(&events),
            [
                "subscribed", // initial join confirmed
                "change:r1",  // delivered while subscribed
                "lost",       // socket dropped — the gap opens HERE
                "subscribed", // reconnected + re-joined
                "change:r2",  // delivered after the gap
            ],
            "a reconnect must separate pre- and post-outage rows with an explicit gap"
        );

        cancel.cancel();
        let _ = run.await;
        server.abort();
    }

    /// REGRESSION (pull gap): a token rotation is a leave + re-join on a LIVE socket,
    /// so it never reaches the reconnect path above — yet it is the same gap (the
    /// server stops broadcasting to a left channel). It must be bracketed too.
    ///
    /// The `lost` marker lands as soon as the leaves are SENT, not when they are
    /// acked: from that moment the channel may already be missing broadcasts.
    #[tokio::test]
    async fn token_rotation_rejoin_is_bracketed_by_gap_markers() {
        let (url, server) = fake_realtime(2, None).await;
        let (token_tx, token_rx) = watch::channel("OLD".to_string());
        let client = client_for(&url, vec!["nodes".into(), "relationships".into()])
            .with_token_source(token_rx);
        let cancel = CancellationToken::new();
        let (tx, mut rx) = mpsc::channel(16);
        let run = {
            let cancel = cancel.clone();
            tokio::spawn(async move { client.run(cancel, tx).await })
        };

        // Both channels joined under the OLD identity, one row delivered.
        assert_eq!(
            labels(&drain(&mut rx, 2).await),
            ["subscribed", "change:r1"],
            "initial subscription delivers live"
        );

        // Rotate the access token: leave every channel, re-join with the new one.
        token_tx.send("NEW".to_string()).expect("publish rotation");

        assert_eq!(
            labels(&drain(&mut rx, 3).await),
            ["lost", "subscribed", "change:r2"],
            "a rotation's leave + re-join must open and close a gap, not look continuous"
        );

        cancel.cancel();
        let _ = run.await;
        server.abort();
    }

    /// The `established` signal follows the connection, not only its first join: it
    /// reads `false` from the moment the socket drops until every channel is joined
    /// again, so a status built on it can leave `Connected` while the client
    /// reconnects.
    ///
    /// Read at the points the pull stream fixes: the signal is lowered before `lost`
    /// is sent, and the reconnect waits its backoff (at least 375 ms) after it, so
    /// it still reads the drop when `lost` arrives; the re-join raises it before the
    /// second `subscribed` is sent.
    #[tokio::test]
    async fn established_signal_drops_with_the_socket_and_returns_with_the_rejoin() {
        let (url, server) = fake_realtime(1, Some(1)).await;
        let (est_tx, est_rx) = watch::channel(false);
        let client = client_for(&url, vec!["nodes".into()]).with_established_signal(est_tx);
        let cancel = CancellationToken::new();
        let (tx, mut rx) = mpsc::channel(16);
        let run = {
            let cancel = cancel.clone();
            tokio::spawn(async move { client.run(cancel, tx).await })
        };

        assert_eq!(
            labels(&drain(&mut rx, 3).await),
            ["subscribed", "change:r1", "lost"],
            "joined, then the socket dropped"
        );
        assert!(
            !*est_rx.borrow(),
            "the drop lowers the signal until the channels are joined again"
        );

        assert_eq!(
            labels(&drain(&mut rx, 2).await),
            ["subscribed", "change:r2"],
            "the client reconnected and re-joined"
        );
        assert!(*est_rx.borrow(), "the re-join raises the signal again");

        cancel.cancel();
        let _ = run.await;
        server.abort();
    }

    // ── an expired access token is never joined with ──────────────────────────

    /// What a [`fake_realtime_refusing`] server saw: how many sockets were opened and
    /// the access token of every `phx_join`, in order.
    #[derive(Default)]
    struct JoinLog {
        connects: usize,
        join_tokens: Vec<String>,
    }

    /// A stand-in for Supabase Realtime that refuses every `phx_join` carrying one of
    /// `refused` the way Supabase refuses an expired token, and acks everything else.
    async fn fake_realtime_refusing(
        refused: Vec<String>,
    ) -> (
        String,
        std::sync::Arc<std::sync::Mutex<JoinLog>>,
        tokio::task::JoinHandle<()>,
    ) {
        use tokio::net::TcpListener;
        use tokio_tungstenite::accept_async;

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let log = std::sync::Arc::new(std::sync::Mutex::new(JoinLog::default()));
        let seen = log.clone();
        let server = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let Ok(mut ws) = accept_async(stream).await else {
                    continue;
                };
                seen.lock().unwrap().connects += 1;
                while let Some(Ok(msg)) = ws.next().await {
                    let Message::Text(text) = msg else { continue };
                    let Ok(pm) = PhxMessage::decode(&text) else {
                        continue;
                    };
                    let mut payload = json!({ "status": "ok", "response": {} });
                    if pm.event == "phx_join" {
                        let token = pm.payload["access_token"]
                            .as_str()
                            .unwrap_or_default()
                            .to_string();
                        if refused.contains(&token) {
                            payload = json!({
                                "status": "error",
                                "response": { "reason": "Token has expired 27342 seconds ago" },
                            });
                        }
                        seen.lock().unwrap().join_tokens.push(token);
                    }
                    let reply = json!({
                        "topic": pm.topic,
                        "event": "phx_reply",
                        "ref": pm.msg_ref.clone().unwrap_or_default(),
                        "payload": payload,
                    });
                    if ws.send(Message::Text(reply.to_string())).await.is_err() {
                        break;
                    }
                }
            }
        });
        (format!("http://{addr}"), log, server)
    }

    /// An unsigned access token whose `exp` claim is `exp` (seconds since the epoch).
    fn jwt_expiring_at(exp: i64) -> String {
        use base64::Engine as _;
        let b64 = |v: Value| {
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(v.to_string().as_bytes())
        };
        format!(
            "{}.{}.sig",
            b64(json!({ "alg": "HS256", "typ": "JWT" })),
            b64(json!({ "sub": "u1", "exp": exp }))
        )
    }

    /// The machine woke from sleep and the access token on the bus expired hours ago
    /// (the production log saw one 27,342 seconds old), and the refresh keeps failing,
    /// so the bus does not change. The client must not open a socket and send joins the
    /// server can only refuse: before the fix it joined, was refused five times, tore
    /// the socket down and reconnected, in a loop for as long as the refresh failed.
    /// It waits for the refreshed token instead, and joins once with that one.
    #[tokio::test]
    async fn an_expired_token_waits_for_the_refresh_instead_of_rejoining_in_a_loop() {
        let expired = jwt_expiring_at(unix_now() - 27_342);
        let fresh = jwt_expiring_at(unix_now() + 3600);
        let (url, log, server) = fake_realtime_refusing(vec![expired.clone()]).await;
        let (token_tx, token_rx) = watch::channel(expired.clone());
        let client = client_for(&url, tables()).with_token_source(token_rx);
        let cancel = CancellationToken::new();
        let (tx, mut rx) = mpsc::channel(16);
        let run = {
            let cancel = cancel.clone();
            tokio::spawn(async move { client.run(cancel, tx).await })
        };

        // The refresh is failing: nothing new reaches the bus for a while.
        tokio::time::sleep(Duration::from_secs(3)).await;
        {
            let log = log.lock().unwrap();
            assert_eq!(
                log.join_tokens.iter().filter(|t| **t == expired).count(),
                0,
                "no join is sent with an expired token (connects: {}, joins: {})",
                log.connects,
                log.join_tokens.len()
            );
            assert_eq!(log.connects, 0, "no socket is opened to be refused");
        }

        // The refresh succeeds: the client joins with the new token and is subscribed.
        token_tx
            .send(fresh.clone())
            .expect("publish the refreshed token");
        assert_eq!(
            labels(&drain(&mut rx, 1).await),
            ["subscribed"],
            "the refreshed token joins every channel"
        );
        {
            let log = log.lock().unwrap();
            assert_eq!(log.connects, 1, "one socket, opened after the refresh");
            assert_eq!(
                log.join_tokens,
                [fresh.clone(), fresh.clone()],
                "one join per channel, each with the refreshed token"
            );
        }

        cancel.cancel();
        let _ = run.await;
        server.abort();
    }

    /// The local clock can be behind the server's, so a token the client thinks is
    /// still valid can be refused as expired. A refusal that says the token expired is
    /// not retried with the same token and does not tear the socket down: the channels
    /// wait for the next token on the bus and join with it.
    #[tokio::test]
    async fn a_join_refused_as_expired_waits_for_a_new_token_on_the_open_socket() {
        let (url, log, server) = fake_realtime_refusing(vec!["OLD".to_string()]).await;
        let (token_tx, token_rx) = watch::channel("OLD".to_string());
        let (est_tx, est_rx) = watch::channel(false);
        let dir = tempfile::tempdir().unwrap();
        let sync_state = std::sync::Arc::new(tokio::sync::Mutex::new(
            crate::state::SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        let client = client_for(&url, tables())
            .with_token_source(token_rx)
            .with_established_signal(est_tx)
            .with_expiry_report(sync_state.clone());
        let cancel = CancellationToken::new();
        let (tx, mut rx) = mpsc::channel(16);
        let run = {
            let cancel = cancel.clone();
            tokio::spawn(async move { client.run(cancel, tx).await })
        };

        tokio::time::sleep(Duration::from_secs(3)).await;
        {
            let log = log.lock().unwrap();
            assert_eq!(
                log.join_tokens,
                ["OLD", "OLD"],
                "each channel tried the token once and then waited"
            );
            assert_eq!(log.connects, 1, "the refusal did not reconnect");
        }
        assert!(!*est_rx.borrow(), "not connected while the joins wait");
        assert!(
            sync_state.lock().await.jwt_expired_reported(),
            "the refusal asks for a refresh now"
        );

        token_tx
            .send("NEW".to_string())
            .expect("publish the new token");
        assert_eq!(
            labels(&drain(&mut rx, 1).await),
            ["subscribed"],
            "the new token joins every channel on the same socket"
        );
        assert!(*est_rx.borrow(), "connected once the new token joined");
        {
            let log = log.lock().unwrap();
            assert_eq!(log.connects, 1, "still the first socket");
            assert_eq!(log.join_tokens, ["OLD", "OLD", "NEW", "NEW"]);
        }

        cancel.cancel();
        let _ = run.await;
        server.abort();
    }

    #[test]
    fn a_token_is_expired_for_a_join_within_the_margin_of_its_exp() {
        let now = 1_000_000;
        let margin = JOIN_EXPIRY_MARGIN.as_secs() as i64;
        assert!(expired_for_join(&jwt_expiring_at(now - 27_342), now));
        assert!(expired_for_join(&jwt_expiring_at(now + margin), now));
        assert!(!expired_for_join(&jwt_expiring_at(now + margin + 1), now));
        // A token whose expiry cannot be read is left to the server to judge.
        assert!(!expired_for_join("opaque", now));
        assert!(!expired_for_join("a.!!!.c", now));
        assert_eq!(token_expiry(&jwt_expiring_at(42)), Some(42));
    }

    #[test]
    fn only_a_refusal_that_says_expired_counts_as_an_expired_token() {
        assert!(refused_as_expired(
            &json!({ "reason": "Token has expired 27342 seconds ago" })
        ));
        assert!(refused_as_expired(
            &json!({ "reason": "InvalidJWTToken: Token has expired 3 seconds ago" })
        ));
        assert!(!refused_as_expired(&json!({ "reason": "nope" })));
        assert!(!refused_as_expired(&json!({})));
        // Another refusal that mentions something expired is not an expired token.
        assert!(!refused_as_expired(
            &json!({ "reason": "Subscription expired for this project" })
        ));
        assert!(!refused_as_expired(
            &json!({ "error": "Token has expired", "reason": "nope" })
        ));
    }

    /// A refusal that is not about the token, even one that says something expired,
    /// keeps the bounded retry: it counts toward the reconnect and holds no token.
    #[tokio::test]
    async fn a_refusal_that_is_not_an_expired_token_keeps_the_retry_and_reconnect() {
        let mut sink = RecordingSink::default();
        let mut state = SessionState::new("tenant_demo", &tables());
        let cli = client(None);
        let (tx, _rx) = mpsc::channel(16);
        drive_joins(&mut sink, "tenant_demo", "TOK", &mut state)
            .await
            .expect("join");
        let r0 = join_ref_of(&state, 0).unwrap();
        let refusal = PhxMessage {
            topic: "realtime:tenant_demo:nodes".into(),
            event: "phx_reply".into(),
            payload: json!({ "status": "error", "response": { "reason": "Subscription expired for this project" } }),
            msg_ref: Some(r0),
            join_ref: None,
        };
        cli.on_message(&mut state, refusal, &tx).await;
        assert_eq!(attempts_of(&state, 0), 1, "counted toward the reconnect");
        assert!(state.joins_allowed("TOK"), "the token is not held");
    }

    /// A refusal of a join sent with an earlier token, arriving after the token
    /// changed, does not hold the joins of the new one.
    #[tokio::test]
    async fn a_late_refusal_of_an_old_token_does_not_hold_the_new_one() {
        let mut sink = RecordingSink::default();
        let mut state = SessionState::new("tenant_demo", &tables());
        let cli = client(None);
        let (tx, _rx) = mpsc::channel(16);
        drive_joins(&mut sink, "tenant_demo", "OLD", &mut state)
            .await
            .expect("join");
        let r0 = join_ref_of(&state, 0).unwrap();
        // The token changes while the join is in flight.
        state.token_generation += 1;
        let refusal = PhxMessage {
            topic: "realtime:tenant_demo:nodes".into(),
            event: "phx_reply".into(),
            payload: json!({ "status": "error", "response": { "reason": "Token has expired 5 seconds ago" } }),
            msg_ref: Some(r0),
            join_ref: None,
        };
        let step = cli.on_message(&mut state, refusal, &tx).await;
        assert!(matches!(step, Step::Continue), "no reconnect");
        assert_eq!(state_of(&state, 0), JoinState::Left, "the channel re-joins");
        assert_eq!(attempts_of(&state, 0), 0, "not counted toward a reconnect");
        assert!(state.joins_allowed("NEW"), "the new token is not held");
        // A refusal of the current token holds it.
        drive_joins(&mut sink, "tenant_demo", "NEW", &mut state)
            .await
            .expect("join");
        let r0 = join_ref_of(&state, 0).unwrap();
        let refusal = PhxMessage {
            topic: "realtime:tenant_demo:nodes".into(),
            event: "phx_reply".into(),
            payload: json!({ "status": "error", "response": { "reason": "Token has expired 1 seconds ago" } }),
            msg_ref: Some(r0),
            join_ref: None,
        };
        cli.on_message(&mut state, refusal, &tx).await;
        assert!(!state.joins_allowed("NEW"), "the refused token is held");
    }

    /// Wait until `rx` reads `want`, at most a few seconds.
    async fn signal_reads(rx: &mut watch::Receiver<bool>, want: bool) -> bool {
        tokio::time::timeout(Duration::from_secs(5), rx.wait_for(|v| *v == want))
            .await
            .is_ok()
    }

    /// The status must not read `Connected` while channels wait for a token: the
    /// `established` signal drops when a hold begins on the open socket, whether the
    /// token on the bus is already expired by the local clock or the server refuses
    /// it as expired, and comes back when the next token joins. Before, a hold on a
    /// live socket left the signal raised for as long as the refresh kept failing.
    #[tokio::test]
    async fn the_connection_is_not_reported_while_joins_wait_for_a_token() {
        let (url, log, server) = fake_realtime_refusing(vec!["REFUSED".to_string()]).await;
        let (token_tx, token_rx) = watch::channel("GOOD".to_string());
        let (est_tx, mut est_rx) = watch::channel(false);
        let client = client_for(&url, tables())
            .with_token_source(token_rx)
            .with_established_signal(est_tx);
        let cancel = CancellationToken::new();
        let (tx, mut rx) = mpsc::channel(16);
        let run = {
            let cancel = cancel.clone();
            tokio::spawn(async move { client.run(cancel, tx).await })
        };
        assert_eq!(labels(&drain(&mut rx, 1).await), ["subscribed"]);
        assert!(signal_reads(&mut est_rx, true).await, "connected");

        // A token the local clock says has expired: the channels leave and wait.
        let expired = jwt_expiring_at(unix_now() - 10);
        token_tx.send(expired.clone()).unwrap();
        assert_eq!(labels(&drain(&mut rx, 1).await), ["lost"]);
        assert!(
            signal_reads(&mut est_rx, false).await,
            "a hold on the open socket is not connected"
        );

        token_tx.send("NEW".to_string()).unwrap();
        assert_eq!(labels(&drain(&mut rx, 1).await), ["subscribed"]);
        assert!(signal_reads(&mut est_rx, true).await, "connected again");

        // A token the server refuses as expired: the same.
        token_tx.send("REFUSED".to_string()).unwrap();
        assert_eq!(labels(&drain(&mut rx, 1).await), ["lost"]);
        assert!(
            signal_reads(&mut est_rx, false).await,
            "a refused token is not connected"
        );

        token_tx.send("NEWER".to_string()).unwrap();
        assert_eq!(labels(&drain(&mut rx, 1).await), ["subscribed"]);
        assert!(signal_reads(&mut est_rx, true).await, "connected again");
        {
            let log = log.lock().unwrap();
            assert_eq!(log.connects, 1, "every hold waited on the one socket");
            assert!(
                !log.join_tokens.contains(&expired),
                "no join with the expired token"
            );
        }

        cancel.cancel();
        let _ = run.await;
        server.abort();
    }

    /// When the token bus closes with an expired token on it, that token is still the
    /// one a session would join with, so the client keeps waiting rather than judging
    /// the seed token and connecting.
    #[tokio::test]
    async fn a_closed_bus_with_an_expired_token_does_not_connect() {
        let (url, log, server) = fake_realtime_refusing(Vec::new()).await;
        let (token_tx, token_rx) = watch::channel(jwt_expiring_at(unix_now() - 60));
        drop(token_tx);
        let client = client_for(&url, tables()).with_token_source(token_rx);
        let cancel = CancellationToken::new();
        let (tx, _rx) = mpsc::channel(16);
        let run = {
            let cancel = cancel.clone();
            tokio::spawn(async move { client.run(cancel, tx).await })
        };
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(
            log.lock().unwrap().connects,
            0,
            "no socket for an expired token"
        );
        cancel.cancel();
        tokio::time::timeout(Duration::from_secs(5), run)
            .await
            .expect("the wait ends on cancel")
            .unwrap()
            .unwrap();
        server.abort();
    }

    // ── token refresh in place, and the closes of replaced channel instances ──

    /// A JWT-shaped token (unsigned: the client never verifies one) for `sub`
    /// with `role`, expiring at `exp`.
    fn jwt_for(sub: &str, role: &str, exp: i64) -> String {
        use base64::Engine as _;
        let b64 = |v: Value| {
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(v.to_string().as_bytes())
        };
        format!(
            "{}.{}.sig",
            b64(json!({ "alg": "HS256", "typ": "JWT" })),
            b64(json!({ "sub": sub, "role": role, "exp": exp }))
        )
    }

    /// A token for `sub` that stays valid for the test (an hour ahead).
    fn fresh_jwt(sub: &str, nonce: u32) -> String {
        jwt_for(sub, "authenticated", unix_now() + 3600 + i64::from(nonce))
    }

    #[test]
    fn a_refresh_is_handed_over_in_place_only_for_the_same_identity() {
        let now = 1_000_000;
        let a = jwt_for("u1", "authenticated", now + 3600);
        let renewed = jwt_for("u1", "authenticated", now + 7200);
        assert!(refresh_in_place(&a, &renewed, now), "same person and role");
        assert!(
            !refresh_in_place(&a, &jwt_for("u2", "authenticated", now + 7200), now),
            "another person re-joins"
        );
        assert!(
            !refresh_in_place(&a, &jwt_for("u1", "anon", now + 7200), now),
            "another role re-joins"
        );
        assert!(
            !refresh_in_place(&a, &jwt_for("u1", "authenticated", now - 5), now),
            "an expired token is not handed over"
        );
        assert!(
            !refresh_in_place("OLD", "NEW", now),
            "unreadable tokens re-join"
        );
        assert!(
            !refresh_in_place("OLD", &renewed, now),
            "an unreadable previous token re-joins"
        );
    }

    fn server_event_for(topic: &str, event: &str, join_ref: Option<&str>) -> PhxMessage {
        PhxMessage {
            msg_ref: join_ref.map(str::to_string),
            ..server_event(topic, event)
        }
    }

    /// A close that names an instance of the topic other than the current one (the
    /// instance a leave already took down) changes nothing; a close of the current
    /// instance is still a loss.
    #[tokio::test]
    async fn the_close_of_a_replaced_channel_instance_is_not_a_loss() {
        let mut sink = RecordingSink::default();
        let mut state = SessionState::new("tenant_demo", &tables());
        let cli = client(None);
        let (tx, _rx) = mpsc::channel(16);
        drive_joins(&mut sink, "tenant_demo", "TOK", &mut state)
            .await
            .unwrap();
        let first = join_ref_of(&state, 0).unwrap();
        for i in 0..2 {
            let r = join_ref_of(&state, i).unwrap();
            cli.on_message(&mut state, reply(&r, true), &tx).await;
        }
        // Leave and re-join the nodes channel, as an identity change does.
        leave_for_rotation(&mut sink, &mut state).await;
        let l0 = leave_ref_of(&state, 0).unwrap();
        cli.on_message(&mut state, reply(&l0, true), &tx).await;
        drive_joins(&mut sink, "tenant_demo", "TOK", &mut state)
            .await
            .unwrap();
        let second = join_ref_of(&state, 0).unwrap();
        assert_ne!(first, second);

        // The server's close of the instance that was left arrives now.
        cli.on_message(
            &mut state,
            server_event_for("realtime:tenant_demo:nodes", "phx_close", Some(&first)),
            &tx,
        )
        .await;
        assert_eq!(
            state_of(&state, 0),
            JoinState::Joining,
            "the new join stands"
        );
        assert_eq!(join_ref_of(&state, 0), Some(second.clone()));
        assert_eq!(state.channels[0].ended_count, 0, "not counted as an end");

        // A close of the current instance is a loss and re-joins.
        cli.on_message(
            &mut state,
            server_event_for("realtime:tenant_demo:nodes", "phx_close", Some(&second)),
            &tx,
        )
        .await;
        assert_eq!(state_of(&state, 0), JoinState::Left);
        assert_eq!(state.channels[0].ended_count, 1);
    }

    /// The frames a [`fake_phoenix`] server received, in order: `(event, topic,
    /// access token)` for joins and token refreshes, `(event, topic, "")` otherwise.
    #[derive(Default)]
    struct PhoenixLog {
        connects: usize,
        frames: Vec<(String, String, String)>,
    }

    impl PhoenixLog {
        fn events(&self, event: &str) -> Vec<String> {
            self.frames
                .iter()
                .filter(|(e, _, _)| e == event)
                .map(|(_, _, token)| token.clone())
                .collect()
        }
    }

    /// A stand-in for Supabase Realtime that answers the way its Phoenix socket does,
    /// so the leave, re-join and refresh paths meet the server's real ordering:
    ///
    /// - it keeps, per topic, the join ref the join carried (none when the client sent
    ///   none, as the server does for this protocol version) and stamps it as the `ref`
    ///   of every `phx_close` that ends that instance;
    /// - a `phx_leave` is acknowledged, then the left instance is closed;
    /// - a `phx_join` on a topic it still holds closes the held instance first;
    /// - an `access_token` is answered with nothing; with `refuse_refresh` it is refused
    ///   the way a refused token is (a `system` error, then the channel is closed).
    ///
    /// Each time every topic is joined it broadcasts a row `r{n}`, and each accepted
    /// token refresh broadcasts a row `t{n}`, so a test can see which side of an
    /// interruption a row was delivered on.
    async fn fake_phoenix(
        tables: usize,
        refuse_refresh: bool,
    ) -> (
        String,
        std::sync::Arc<std::sync::Mutex<PhoenixLog>>,
        tokio::task::JoinHandle<()>,
    ) {
        use tokio::net::TcpListener;
        use tokio_tungstenite::accept_async;

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let log = std::sync::Arc::new(std::sync::Mutex::new(PhoenixLog::default()));
        let seen = log.clone();
        let server = tokio::spawn(async move {
            let (mut joins, mut refreshes) = (0u32, 0u32);
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let Ok(mut ws) = accept_async(stream).await else {
                    continue;
                };
                seen.lock().unwrap().connects += 1;
                // topic -> join ref of the instance the server holds
                let mut held: std::collections::HashMap<String, Option<String>> =
                    Default::default();
                while let Some(Ok(msg)) = ws.next().await {
                    let Message::Text(text) = msg else { continue };
                    let Ok(pm) = PhxMessage::decode(&text) else {
                        continue;
                    };
                    let token = pm.payload["access_token"]
                        .as_str()
                        .unwrap_or_default()
                        .to_string();
                    seen.lock().unwrap().frames.push((
                        pm.event.clone(),
                        pm.topic.clone(),
                        token.clone(),
                    ));
                    let frame = |topic: &str, event: &str, r: Option<&String>, payload: Value| {
                        Message::Text(
                            json!({ "topic": topic, "event": event, "ref": r, "payload": payload })
                                .to_string(),
                        )
                    };
                    let ok = json!({ "status": "ok", "response": {} });
                    let mut out = Vec::new();
                    match pm.event.as_str() {
                        "phx_join" => {
                            if let Some(old) = held.remove(&pm.topic) {
                                out.push(frame(&pm.topic, "phx_close", old.as_ref(), json!({})));
                            }
                            out.push(frame(&pm.topic, "phx_reply", pm.msg_ref.as_ref(), ok));
                            held.insert(pm.topic.clone(), pm.join_ref.clone());
                            if held.len() == tables {
                                joins += 1;
                                out.push(frame(
                                    &pm.topic,
                                    "postgres_changes",
                                    None,
                                    json!({ "data": {
                                        "schema": "tenant_demo", "table": "nodes", "type": "INSERT",
                                        "record": { "id": format!("r{joins}") }, "old_record": null,
                                    }}),
                                ));
                            }
                        }
                        "phx_leave" => {
                            out.push(frame(&pm.topic, "phx_reply", pm.msg_ref.as_ref(), ok));
                            if let Some(old) = held.remove(&pm.topic) {
                                out.push(frame(&pm.topic, "phx_close", old.as_ref(), json!({})));
                            }
                        }
                        "access_token" if refuse_refresh => {
                            if let Some(old) = held.remove(&pm.topic) {
                                out.push(frame(
                                    &pm.topic,
                                    "system",
                                    None,
                                    json!({ "extension": "system", "status": "error",
                                            "message": "Invalid token", "channel": "x" }),
                                ));
                                out.push(frame(&pm.topic, "phx_close", old.as_ref(), json!({})));
                            }
                        }
                        "access_token" => {
                            refreshes += 1;
                            out.push(frame(
                                &pm.topic,
                                "postgres_changes",
                                None,
                                json!({ "data": {
                                    "schema": "tenant_demo", "table": "nodes", "type": "INSERT",
                                    "record": { "id": format!("t{refreshes}") }, "old_record": null,
                                }}),
                            ));
                        }
                        _ => out.push(frame(&pm.topic, "phx_reply", pm.msg_ref.as_ref(), ok)),
                    }
                    for m in out {
                        if ws.send(m).await.is_err() {
                            break;
                        }
                    }
                }
            }
        });
        (format!("http://{addr}"), log, server)
    }

    /// Nothing more arrives on the pull stream for `quiet`.
    async fn stays_quiet(rx: &mut mpsc::Receiver<PullEvent>, quiet: Duration) -> Vec<String> {
        let mut extra = Vec::new();
        while let Ok(Some(e)) = tokio::time::timeout(quiet, rx.recv()).await {
            extra.push(e);
        }
        labels(&extra)
    }

    /// REGRESSION (hourly replay): a refreshed token for the same sign-in is handed to
    /// the joined channels in place. No channel is left or re-joined, so the
    /// subscription never stops covering the tables: no `lost` / `subscribed` pair,
    /// and so no gap catch-up replay, and rows keep arriving throughout.
    #[tokio::test]
    async fn a_refresh_of_the_same_sign_in_keeps_every_channel_joined() {
        let (url, log, server) = fake_phoenix(2, false).await;
        let (old, new) = (fresh_jwt("u1", 0), fresh_jwt("u1", 1));
        let (token_tx, token_rx) = watch::channel(old.clone());
        let client = client_for(&url, tables()).with_token_source(token_rx);
        let cancel = CancellationToken::new();
        let (tx, mut rx) = mpsc::channel(16);
        let run = {
            let cancel = cancel.clone();
            tokio::spawn(async move { client.run(cancel, tx).await })
        };
        assert_eq!(
            labels(&drain(&mut rx, 2).await),
            ["subscribed", "change:r1"]
        );

        token_tx.send(new.clone()).expect("publish the refresh");
        assert_eq!(
            labels(&drain(&mut rx, 2).await),
            ["change:t1", "change:t2"],
            "each channel took the new token and kept delivering, with no gap"
        );
        assert_eq!(
            stays_quiet(&mut rx, Duration::from_millis(1500)).await,
            Vec::<String>::new(),
            "no coverage change follows: nothing to replay"
        );
        {
            let log = log.lock().unwrap();
            assert_eq!(log.connects, 1);
            assert_eq!(log.events("phx_join"), [old.clone(), old.clone()]);
            assert_eq!(log.events("access_token"), [new.clone(), new.clone()]);
            assert!(log.events("phx_leave").is_empty(), "no channel was left");
        }

        cancel.cancel();
        let _ = run.await;
        server.abort();
    }

    /// The fallback: a refreshed token the server refuses in place ends each channel,
    /// and the client re-joins with the current token. The interruption is announced
    /// (`lost` then `subscribed`), so the window it opened is replayed.
    #[tokio::test]
    async fn a_refresh_the_server_refuses_rejoins_and_opens_a_gap() {
        let (url, log, server) = fake_phoenix(2, true).await;
        let (old, new) = (fresh_jwt("u1", 0), fresh_jwt("u1", 1));
        let (token_tx, token_rx) = watch::channel(old.clone());
        let client = client_for(&url, tables()).with_token_source(token_rx);
        let cancel = CancellationToken::new();
        let (tx, mut rx) = mpsc::channel(16);
        let run = {
            let cancel = cancel.clone();
            tokio::spawn(async move { client.run(cancel, tx).await })
        };
        assert_eq!(
            labels(&drain(&mut rx, 2).await),
            ["subscribed", "change:r1"]
        );

        token_tx.send(new.clone()).expect("publish the refresh");
        assert_eq!(
            labels(&drain(&mut rx, 3).await),
            ["lost", "subscribed", "change:r2"],
            "the refused refresh is a gap, replayed once the channels are back"
        );
        {
            let log = log.lock().unwrap();
            assert_eq!(log.connects, 1, "re-joined on the same socket");
            assert_eq!(
                log.events("phx_join"),
                [old.clone(), old.clone(), new.clone(), new.clone()],
                "the re-joins carry the current token"
            );
        }

        cancel.cancel();
        let _ = run.await;
        server.abort();
    }

    /// REGRESSION (five closes, then a reconnect): after a leave the server closes the
    /// instance that was left, and that close arrives while the re-join is in flight.
    /// Read as the end of the new instance it re-joined the channel, whose join closed
    /// the instance before it, five times over, until the client reconnected (a second
    /// gap). The close names the instance it ends, so the re-join stands.
    #[tokio::test]
    async fn an_identity_change_rejoins_once_without_a_reconnect() {
        let (url, log, server) = fake_phoenix(2, false).await;
        let (old, new) = (fresh_jwt("u1", 0), fresh_jwt("u2", 0));
        let (token_tx, token_rx) = watch::channel(old.clone());
        let client = client_for(&url, tables()).with_token_source(token_rx);
        let cancel = CancellationToken::new();
        let (tx, mut rx) = mpsc::channel(16);
        let run = {
            let cancel = cancel.clone();
            tokio::spawn(async move { client.run(cancel, tx).await })
        };
        assert_eq!(
            labels(&drain(&mut rx, 2).await),
            ["subscribed", "change:r1"]
        );

        token_tx
            .send(new.clone())
            .expect("publish the other identity");
        assert_eq!(
            labels(&drain(&mut rx, 3).await),
            ["lost", "subscribed", "change:r2"],
            "one leave and re-join"
        );
        assert_eq!(
            stays_quiet(&mut rx, Duration::from_secs(3)).await,
            Vec::<String>::new(),
            "the closes of the left instances end nothing"
        );
        {
            let log = log.lock().unwrap();
            assert_eq!(log.connects, 1, "no reconnect");
            assert_eq!(
                log.events("phx_join"),
                [old.clone(), old.clone(), new.clone(), new.clone()],
                "each channel joined once per identity"
            );
            assert!(log.events("access_token").is_empty());
        }

        cancel.cancel();
        let _ = run.await;
        server.abort();
    }

    /// Live smoke test against a real Supabase project. Ignored by default;
    /// run with credentials in the environment:
    ///
    /// ```bash
    /// SUPABASE_URL=https://vorydxpabgkmikbhwdse.supabase.co \
    /// SUPABASE_ANON_KEY=… SUPABASE_TEST_JWT=… SUPABASE_TEST_SCHEMA=tenant_demo \
    /// cargo test -p nodespace-sync realtime::tests::live_join_smoke -- --ignored --nocapture
    /// ```
    ///
    /// Proves connect → phx_join → "Subscribed to PostgreSQL" handshake. With an
    /// anon JWT, RLS filters all rows, so it asserts the subscription confirms,
    /// not row delivery (that needs an authenticated user — exercised in T6).
    #[tokio::test]
    #[ignore = "requires live Supabase credentials in env"]
    async fn live_join_smoke() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .try_init();
        let url = std::env::var("SUPABASE_URL").expect("SUPABASE_URL");
        let anon = std::env::var("SUPABASE_ANON_KEY").expect("SUPABASE_ANON_KEY");
        let jwt = std::env::var("SUPABASE_TEST_JWT").unwrap_or_else(|_| anon.clone());
        let schema = std::env::var("SUPABASE_TEST_SCHEMA").unwrap_or_else(|_| "tenant_demo".into());

        let cfg = RealtimeConfig::new(url, anon, jwt, schema, vec!["nodes".into()]);
        let client = RealtimeClient::new(cfg);
        let cancel = CancellationToken::new();
        let (tx, _rx) = mpsc::channel(16);
        let handle = {
            let cancel = cancel.clone();
            tokio::spawn(async move { client.run(cancel, tx).await })
        };
        // Give the handshake time, then stop.
        tokio::time::sleep(Duration::from_secs(8)).await;
        cancel.cancel();
        handle.await.expect("task join").expect("client run");
    }
}
