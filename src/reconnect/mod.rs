//! 5-phase reconnect flow run by the orchestrator (`nodespaced-pro`)
//! after the LIVE SELECT stream drops, the WebSocket dies, or a
//! crash-restart leaves local + cloud out of step.
//!
//! ```text
//! Phase 1 — Re-authenticate         (delegates to auth module — #11)
//! Phase 2 — Membership reconcile    (needs cloud-worker /memberships)
//! Phase 3 — Pull remote changes     (replay events since cursor)
//! Phase 4 — Reconciliation sweep    (push local-ahead nodes, topo-ordered)
//! Phase 5 — Resume LIVE SELECT      (signal back to orchestrator)
//! ```
//!
//! ## Slice 1 (this module) — phases 3, 4, 5
//!
//! Phase 4 is the value-producing core and has all its semantics
//! captured here: topological ordering (parent-before-child), OCC
//! collisions surface as `WriteOutcome::NotApplied` and are recorded
//! against the node's sync-state for the orchestrator to disambiguate,
//! RLS rejection is the same shape and gets the same treatment, network
//! failures abort the sweep so the next reconnect retries from the
//! same cursor without double-pushing.
//!
//! Phase 3 walks the persisted [`crate::state::SyncStateManager`]
//! pending-confirmation set first, then asks the orchestrator to fetch
//! all cloud rows changed since `last_sync_cursor` — same apply path
//! the steady-state pull uses, so cross-window propagation rules
//! (echo gate, `source_client_id = "sync-service"`) are automatic.
//!
//! Phase 5 returns a [`ResumeSignal`] the orchestrator interprets:
//! re-subscribe the LIVE streams, transition status to `Connected`.
//!
//! ## Slices 2 + 3 (follow-ups)
//!
//! - **#14-auth**: Phase 1 wiring once the PKCE / `--auto-signin`
//!   re-auth surface from #11 is stable. [`flow::ReconnectFlow`]
//!   currently delegates to a caller-supplied `reauth` closure that
//!   defaults to `Ok(())`.
//! - **#14-membership**: Phase 2 wiring once the cloud-worker exposes
//!   a memberships listing. The [`membership`] module captures the
//!   intent; today it returns an empty `MembershipDelta` so the rest
//!   of the flow runs unobstructed.
//!
//! ## Integration shape
//!
//! The orchestrator in `nodespaced-pro` owns the connection
//! state machine ([`crate::connection::ConnectionStateMachine`]) and
//! decides when to call `ReconnectFlow::run`. The flow does NOT spawn
//! tasks or own the `tokio::sync::watch` channel — it's a one-shot
//! async function the orchestrator awaits between
//! `CloudSyncService::run` invocations.

pub mod flow;
pub mod membership;
pub mod sweep;

pub use flow::{ReconnectFlow, ReconnectReport, ResumeSignal};
pub use membership::MembershipDelta;
pub use sweep::{ReconciliationSweep, SweepReport};
