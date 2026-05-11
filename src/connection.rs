//! WebSocket connection state machine with exponential backoff and outage detection.
//!
//! Manages the lifecycle of the sync service's connection to SurrealDB Cloud.
//! **No I/O lives here.** The machine holds state and produces transition
//! results; the surrounding Tokio orchestrator in `sync_service.rs` drives it
//! based on real network events (WS open/close/error, heartbeat timeouts, etc.).
//!
//! ## State diagram
//!
//! ```text
//!                    on_connecting()
//!   Disconnected ─────────────────────→ Connecting ─── on_connected() ───→ Connected
//!        ↑                                   │                                 │
//!        │                                   │ on_disconnected()               │ on_disconnected()
//!        │ (initial connect failed)          ↓                                 ↓
//!        └────────────────────────────  Disconnected                  Reconnecting { 0 }
//!                                                                            │ ↑
//!                                                                            │ │ on_reconnect_failed()
//!                                                                            │ │ (attempt += 1)
//!                                                                            └─┘
//!                                                                            │
//!                                                                            ▼ (max_attempts)
//!                                                                       Disconnected
//!
//!   Degraded ← on_enter_degraded() from Disconnected | Reconnecting
//!   Degraded → on_manual_retry() | on_health_check_success() ×N → Connecting
//! ```
//!
//! ## Canonical orchestrator pattern
//!
//! The retry loop lives **inside `Reconnecting`** — the orchestrator does NOT
//! pass through `Connecting` between failed retry attempts. The intended
//! per-attempt sequence is:
//!
//! 1. State is `Reconnecting { attempt: N }`. Orchestrator waits for
//!    `next_reconnect_delay(N)`.
//! 2. Orchestrator opens a WS. On success: call `on_connecting()` first to
//!    move into `Connecting`, then `on_connected()` on the open event. On
//!    failure: call `on_reconnect_failed()` directly from `Reconnecting` so
//!    `attempt` increments (or we exhaust → `Disconnected`).
//!
//! `Connecting` is reserved for (a) a fresh-cycle attempt from
//! `Disconnected`/`Degraded` (via `on_manual_retry` or explicit
//! `on_connecting`), and (b) the successful WS open path. If a fresh-cycle
//! attempt fails before `on_connected()`, the next transition is
//! `Disconnected` (not `Reconnecting{0}`), because we never established a
//! session to lose.
//!
//! See `cloud-sync-error-handling.md § WebSocket Connection State Machine`.

use std::time::Duration;

use rand::Rng;

/// WebSocket connection states.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectionState {
    /// No active connection. Initial state or after max retries exceeded.
    Disconnected,

    /// Attempting to establish a WebSocket connection.
    Connecting,

    /// WebSocket is open and healthy. LIVE SELECT subscriptions are active.
    Connected,

    /// Connection lost; waiting for backoff timer before retrying.
    Reconnecting { attempt: u32 },

    /// Extended failure — sync paused, periodic health checks running.
    ///
    /// The desktop app continues writing to the local DB normally.
    /// Exited via a successful health check or a manual retry.
    Degraded,
}

/// Configuration for exponential backoff reconnection.
///
/// See `cloud-sync-error-handling.md § Reconnection Strategy`.
#[derive(Debug, Clone)]
pub struct ReconnectionConfig {
    /// Delay before the first retry (ms). Default: 1 000.
    pub base_delay_ms: u64,
    /// Maximum backoff cap (ms). Default: 60 000.
    pub max_delay_ms: u64,
    /// Backoff multiplier. Default: 2.0.
    pub multiplier: f64,
    /// Jitter factor in [0.0, 1.0]. 0.5 = ±25% of the base delay. Default: 0.5.
    ///
    /// The effective jitter range is `±(jitter_factor / 2)` of `base` because
    /// the underlying random draw is uniform in `[-0.5, 0.5]` and the
    /// applied jitter is `base × random × jitter_factor`. So `jitter_factor = 0.5`
    /// yields a range of `[base × -0.25, base × +0.25]`. Set to `0.0` for a
    /// fully deterministic delay (used by tests).
    pub jitter_factor: f64,
    /// Maximum reconnection attempts before entering Disconnected. Default: 10.
    pub max_attempts: u32,
}

impl Default for ReconnectionConfig {
    fn default() -> Self {
        Self {
            base_delay_ms: 1_000,
            max_delay_ms: 60_000,
            multiplier: 2.0,
            jitter_factor: 0.5,
            max_attempts: 10,
        }
    }
}

/// Configuration for cloud outage detection and recovery.
///
/// See `cloud-sync-error-handling.md § SurrealDB Cloud Outages`.
#[derive(Debug, Clone)]
pub struct OutageDetectionConfig {
    /// Consecutive failures before declaring an outage. Default: 3.
    pub consecutive_failure_threshold: u32,
    /// Initial health check interval (ms). Default: 30 000 (30 s).
    pub health_check_interval_ms: u64,
    /// Maximum health check interval (ms). Default: 300 000 (5 min).
    pub health_check_max_interval_ms: u64,
    /// Consecutive health check successes required to trigger recovery. Default: 2.
    pub recovery_confirmation_count: u32,
}

impl Default for OutageDetectionConfig {
    fn default() -> Self {
        Self {
            consecutive_failure_threshold: 3,
            health_check_interval_ms: 30_000,
            health_check_max_interval_ms: 300_000,
            recovery_confirmation_count: 2,
        }
    }
}

/// Error returned when an invalid state transition is attempted.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid transition: cannot {action} from {from_state:?}")]
pub struct InvalidTransition {
    pub from_state: ConnectionState,
    pub action: &'static str,
}

/// Manages WebSocket connection state transitions and backoff timing.
///
/// All state mutations are driven by the caller based on real network events.
/// This struct is the single source of truth for *what* state the connection is
/// in, *when* to retry, and *how long* to wait between attempts.
pub struct ConnectionStateMachine {
    state: ConnectionState,
    reconnection_config: ReconnectionConfig,
    outage_config: OutageDetectionConfig,
    /// Total consecutive failures across reconnect attempts (reset on connect).
    consecutive_failures: u32,
    /// Consecutive health check successes while in Degraded (reset on failure).
    consecutive_successes: u32,
}

impl ConnectionStateMachine {
    /// Create a new state machine with default configuration.
    pub fn new() -> Self {
        Self::with_config(
            ReconnectionConfig::default(),
            OutageDetectionConfig::default(),
        )
    }

    /// Create a state machine with custom configuration (useful for tests).
    pub fn with_config(reconnection: ReconnectionConfig, outage: OutageDetectionConfig) -> Self {
        Self {
            state: ConnectionState::Disconnected,
            reconnection_config: reconnection,
            outage_config: outage,
            consecutive_failures: 0,
            consecutive_successes: 0,
        }
    }

    /// Return a reference to the current connection state.
    pub fn state(&self) -> &ConnectionState {
        &self.state
    }

    // ── State transitions ─────────────────────────────────────────────────────

    /// Transition: a connection attempt has started.
    ///
    /// Valid from: `Disconnected`, `Reconnecting`.
    pub fn on_connecting(&mut self) -> Result<(), InvalidTransition> {
        match &self.state {
            ConnectionState::Disconnected | ConnectionState::Reconnecting { .. } => {
                self.state = ConnectionState::Connecting;
                Ok(())
            }
            other => Err(InvalidTransition {
                from_state: other.clone(),
                action: "on_connecting",
            }),
        }
    }

    /// Transition: WebSocket connection established successfully.
    ///
    /// Valid from: `Connecting`.
    /// Resets all failure and success counters.
    pub fn on_connected(&mut self) -> Result<(), InvalidTransition> {
        match &self.state {
            ConnectionState::Connecting => {
                self.state = ConnectionState::Connected;
                self.reset_counters();
                Ok(())
            }
            other => Err(InvalidTransition {
                from_state: other.clone(),
                action: "on_connected",
            }),
        }
    }

    /// Transition: connection lost (close event, error, or heartbeat timeout).
    ///
    /// Valid from: `Connected`, `Connecting`.
    ///
    /// - From `Connected`: moves to `Reconnecting { attempt: 0 }` (we had a
    ///   session and lost it; enter the retry loop).
    /// - From `Connecting`: moves to `Disconnected` (initial connect failed
    ///   before any session was established; no retry loop to enter from
    ///   this path — the orchestrator owns the decision to retry via
    ///   `on_manual_retry` or `on_enter_degraded`).
    pub fn on_disconnected(&mut self) -> Result<(), InvalidTransition> {
        match &self.state {
            ConnectionState::Connected => {
                self.state = ConnectionState::Reconnecting { attempt: 0 };
                Ok(())
            }
            ConnectionState::Connecting => {
                self.state = ConnectionState::Disconnected;
                Ok(())
            }
            other => Err(InvalidTransition {
                from_state: other.clone(),
                action: "on_disconnected",
            }),
        }
    }

    /// Transition: a reconnection attempt failed.
    ///
    /// Valid from: `Reconnecting { attempt }`.
    ///
    /// - Increments `consecutive_failures`.
    /// - Moves to `Reconnecting { attempt + 1 }` unless `max_attempts` is
    ///   reached, in which case moves to `Disconnected`.
    pub fn on_reconnect_failed(&mut self) -> Result<(), InvalidTransition> {
        match &self.state {
            ConnectionState::Reconnecting { attempt } => {
                let next = attempt + 1;
                self.consecutive_failures += 1;
                if next >= self.reconnection_config.max_attempts {
                    self.state = ConnectionState::Disconnected;
                } else {
                    self.state = ConnectionState::Reconnecting { attempt: next };
                }
                Ok(())
            }
            other => Err(InvalidTransition {
                from_state: other.clone(),
                action: "on_reconnect_failed",
            }),
        }
    }

    /// Transition: enter degraded/offline mode.
    ///
    /// Valid from: `Disconnected`, `Reconnecting`.
    pub fn on_enter_degraded(&mut self) -> Result<(), InvalidTransition> {
        match &self.state {
            ConnectionState::Disconnected | ConnectionState::Reconnecting { .. } => {
                self.state = ConnectionState::Degraded;
                Ok(())
            }
            other => Err(InvalidTransition {
                from_state: other.clone(),
                action: "on_enter_degraded",
            }),
        }
    }

    /// Transition: a health check succeeded while in `Degraded`.
    ///
    /// Increments `consecutive_successes`. When
    /// `recovery_confirmation_count` is reached, transitions to `Connecting`
    /// and resets counters. Returns the resulting state.
    pub fn on_health_check_success(&mut self) -> Result<ConnectionState, InvalidTransition> {
        match &self.state {
            ConnectionState::Degraded => {
                self.consecutive_successes += 1;
                if self.consecutive_successes >= self.outage_config.recovery_confirmation_count {
                    self.state = ConnectionState::Connecting;
                    self.reset_counters();
                }
                Ok(self.state.clone())
            }
            other => Err(InvalidTransition {
                from_state: other.clone(),
                action: "on_health_check_success",
            }),
        }
    }

    /// Transition: a health check failed while in `Degraded`.
    ///
    /// Resets the consecutive success counter; state remains `Degraded`.
    pub fn on_health_check_failure(&mut self) -> Result<(), InvalidTransition> {
        match &self.state {
            ConnectionState::Degraded => {
                self.consecutive_successes = 0;
                Ok(())
            }
            other => Err(InvalidTransition {
                from_state: other.clone(),
                action: "on_health_check_failure",
            }),
        }
    }

    /// Transition: user manually triggered a retry.
    ///
    /// Valid from: `Degraded`, `Disconnected`. Moves to `Connecting` and
    /// resets counters — leaving `Degraded` or `Disconnected` ends the
    /// current outage cycle, so any in-flight `consecutive_successes` from a
    /// partial health-check sequence must not carry over into the new cycle's
    /// recovery confirmation (otherwise a single success in the next
    /// `Degraded` window could trigger recovery prematurely).
    pub fn on_manual_retry(&mut self) -> Result<(), InvalidTransition> {
        match &self.state {
            ConnectionState::Degraded | ConnectionState::Disconnected => {
                self.reset_counters();
                self.state = ConnectionState::Connecting;
                Ok(())
            }
            other => Err(InvalidTransition {
                from_state: other.clone(),
                action: "on_manual_retry",
            }),
        }
    }

    // ── Timing helpers ────────────────────────────────────────────────────────

    /// Calculate the delay before retry attempt `attempt`.
    ///
    /// Formula:
    /// ```text
    /// base   = min(base_delay_ms × multiplier^attempt, max_delay_ms)
    /// jitter = base × (random_in[-0.5, 0.5] × jitter_factor)
    /// delay  = base + jitter          (clamped to ≥ 0)
    /// ```
    ///
    /// When `jitter_factor = 0.0` the result is fully deterministic (useful
    /// in tests that assert exact delay values).
    pub fn next_reconnect_delay(&self, attempt: u32) -> Duration {
        // Clamp `attempt` before the `i32` cast so a stray large `u32`
        // (e.g. caller bug) cannot wrap into a negative exponent and yield
        // a fractional delay. 30 covers any plausible backoff growth — at
        // multiplier 2.0 and base 1s that's already 2^30 seconds ≈ 34 years
        // before the max-cap clamp kicks in.
        let safe_attempt = attempt.min(30) as i32;
        let base = (self.reconnection_config.base_delay_ms as f64
            * self.reconnection_config.multiplier.powi(safe_attempt))
        .min(self.reconnection_config.max_delay_ms as f64);

        let jitter = if self.reconnection_config.jitter_factor > 0.0 {
            let random: f64 = rand::thread_rng().gen_range(-0.5..=0.5);
            base * random * self.reconnection_config.jitter_factor
        } else {
            0.0
        };

        let ms = (base + jitter).max(0.0) as u64;
        Duration::from_millis(ms)
    }

    /// Calculate the health check poll interval for check number `check_number`.
    ///
    /// Starts at `health_check_interval_ms`, doubles each check, capped at
    /// `health_check_max_interval_ms`.
    pub fn health_check_interval(&self, check_number: u32) -> Duration {
        // Same clamp rationale as `next_reconnect_delay`.
        let safe_n = check_number.min(30) as i32;
        let ms = (self.outage_config.health_check_interval_ms as f64 * 2_f64.powi(safe_n))
            .min(self.outage_config.health_check_max_interval_ms as f64) as u64;
        Duration::from_millis(ms)
    }

    // ── Query methods ─────────────────────────────────────────────────────────

    /// Whether sync operations can proceed (only true when `Connected`).
    pub fn is_operational(&self) -> bool {
        self.state == ConnectionState::Connected
    }

    /// Whether an outage has been detected (`consecutive_failures` ≥ threshold).
    pub fn is_outage_detected(&self) -> bool {
        self.consecutive_failures >= self.outage_config.consecutive_failure_threshold
    }

    /// Reset all failure and success counters.
    ///
    /// Called automatically on every transition that ends the current outage
    /// cycle: `on_connected`, `on_health_check_success` (when the recovery
    /// threshold is reached), and `on_manual_retry`. Restricted to
    /// `pub(crate)` so external callers can't silently break outage-detection
    /// invariants by zeroing counters mid-cycle.
    pub(crate) fn reset_counters(&mut self) {
        self.consecutive_failures = 0;
        self.consecutive_successes = 0;
    }
}

impl Default for ConnectionStateMachine {
    fn default() -> Self {
        Self::new()
    }
}

// ── Helpers for tests ─────────────────────────────────────────────────────────

/// Build a zero-jitter config useful for deterministic delay assertions.
#[cfg(test)]
fn zero_jitter_config() -> ReconnectionConfig {
    ReconnectionConfig {
        jitter_factor: 0.0,
        ..ReconnectionConfig::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // 1. Initial state
    #[test]
    fn initial_state_is_disconnected() {
        let sm = ConnectionStateMachine::new();
        assert_eq!(sm.state(), &ConnectionState::Disconnected);
    }

    // 2. Happy path
    #[test]
    fn happy_path_connect() {
        let mut sm = ConnectionStateMachine::new();
        sm.on_connecting().unwrap();
        assert_eq!(sm.state(), &ConnectionState::Connecting);
        sm.on_connected().unwrap();
        assert_eq!(sm.state(), &ConnectionState::Connected);
    }

    // 3. Disconnect from Connected
    #[test]
    fn disconnect_from_connected_enters_reconnecting() {
        let mut sm = ConnectionStateMachine::new();
        sm.on_connecting().unwrap();
        sm.on_connected().unwrap();
        sm.on_disconnected().unwrap();
        assert_eq!(sm.state(), &ConnectionState::Reconnecting { attempt: 0 });
    }

    // 4. Reconnect cycle increments attempt
    #[test]
    fn reconnect_failed_increments_attempt() {
        let mut sm = ConnectionStateMachine::new();
        sm.on_connecting().unwrap();
        sm.on_connected().unwrap();
        sm.on_disconnected().unwrap();
        sm.on_reconnect_failed().unwrap();
        assert_eq!(sm.state(), &ConnectionState::Reconnecting { attempt: 1 });
        sm.on_reconnect_failed().unwrap();
        assert_eq!(sm.state(), &ConnectionState::Reconnecting { attempt: 2 });
    }

    // 5. Max retries → Disconnected
    #[test]
    fn max_retries_reached_enters_disconnected() {
        let config = ReconnectionConfig {
            max_attempts: 3,
            ..ReconnectionConfig::default()
        };
        let mut sm = ConnectionStateMachine::with_config(config, OutageDetectionConfig::default());
        sm.on_connecting().unwrap();
        sm.on_connected().unwrap();
        sm.on_disconnected().unwrap();
        sm.on_reconnect_failed().unwrap(); // attempt 1
        sm.on_reconnect_failed().unwrap(); // attempt 2
        sm.on_reconnect_failed().unwrap(); // attempt 3 → max → Disconnected
        assert_eq!(sm.state(), &ConnectionState::Disconnected);
    }

    // 6. Enter Degraded from Disconnected
    #[test]
    fn enter_degraded_from_disconnected() {
        let mut sm = ConnectionStateMachine::new();
        sm.on_enter_degraded().unwrap();
        assert_eq!(sm.state(), &ConnectionState::Degraded);
    }

    // 7. Health check recovery after threshold
    #[test]
    fn health_check_recovery_after_threshold() {
        let outage_config = OutageDetectionConfig {
            recovery_confirmation_count: 2,
            ..OutageDetectionConfig::default()
        };
        let mut sm =
            ConnectionStateMachine::with_config(ReconnectionConfig::default(), outage_config);
        sm.on_enter_degraded().unwrap();
        let s1 = sm.on_health_check_success().unwrap();
        assert_eq!(s1, ConnectionState::Degraded); // not yet recovered
        let s2 = sm.on_health_check_success().unwrap();
        assert_eq!(s2, ConnectionState::Connecting); // recovered → Connecting
    }

    // 8. Health check failure resets success counter
    #[test]
    fn health_check_failure_resets_success_counter() {
        let outage_config = OutageDetectionConfig {
            recovery_confirmation_count: 2,
            ..OutageDetectionConfig::default()
        };
        let mut sm =
            ConnectionStateMachine::with_config(ReconnectionConfig::default(), outage_config);
        sm.on_enter_degraded().unwrap();
        sm.on_health_check_success().unwrap(); // count = 1
        sm.on_health_check_failure().unwrap(); // count reset to 0
        let s = sm.on_health_check_success().unwrap(); // count = 1 (not 2)
        assert_eq!(s, ConnectionState::Degraded); // still degraded
    }

    // 9. Manual retry from Degraded
    #[test]
    fn manual_retry_from_degraded() {
        let mut sm = ConnectionStateMachine::new();
        sm.on_enter_degraded().unwrap();
        sm.on_manual_retry().unwrap();
        assert_eq!(sm.state(), &ConnectionState::Connecting);
    }

    // 10. Manual retry from Disconnected
    #[test]
    fn manual_retry_from_disconnected() {
        let mut sm = ConnectionStateMachine::new();
        sm.on_manual_retry().unwrap();
        assert_eq!(sm.state(), &ConnectionState::Connecting);
    }

    // 11. Invalid: on_connecting from Connected
    #[test]
    fn invalid_on_connecting_from_connected() {
        let mut sm = ConnectionStateMachine::new();
        sm.on_connecting().unwrap();
        sm.on_connected().unwrap();
        assert!(sm.on_connecting().is_err());
    }

    // 12. Invalid: on_connected from Disconnected
    #[test]
    fn invalid_on_connected_from_disconnected() {
        let mut sm = ConnectionStateMachine::new();
        assert!(sm.on_connected().is_err());
    }

    // 13. Backoff delay doubles each attempt (zero jitter → deterministic)
    #[test]
    fn backoff_delay_doubles_each_attempt() {
        let sm = ConnectionStateMachine::with_config(
            zero_jitter_config(),
            OutageDetectionConfig::default(),
        );
        let d0 = sm.next_reconnect_delay(0).as_millis();
        let d1 = sm.next_reconnect_delay(1).as_millis();
        let d2 = sm.next_reconnect_delay(2).as_millis();
        assert_eq!(d1, d0 * 2, "attempt 1 should be 2× attempt 0");
        assert_eq!(d2, d1 * 2, "attempt 2 should be 2× attempt 1");
    }

    // 14. Backoff capped at max_delay
    #[test]
    fn backoff_delay_capped_at_max() {
        let sm = ConnectionStateMachine::with_config(
            zero_jitter_config(),
            OutageDetectionConfig::default(),
        );
        let cap = sm.next_reconnect_delay(20).as_millis();
        assert_eq!(cap, 60_000, "delay should be capped at max_delay_ms");
    }

    // 15. Backoff jitter within expected bounds (100 iterations)
    #[test]
    fn backoff_jitter_within_bounds() {
        let sm = ConnectionStateMachine::new(); // default jitter_factor = 0.5
        let base_ms = 1_000_f64; // attempt 0, base = 1s
        let min_ms = (base_ms * 0.75) as u128; // base - 25%
        let max_ms = (base_ms * 1.25) as u128; // base + 25%

        for _ in 0..100 {
            let d = sm.next_reconnect_delay(0).as_millis();
            assert!(
                d >= min_ms && d <= max_ms,
                "jittered delay {d}ms outside [{min_ms}, {max_ms}]"
            );
        }
    }

    // 16. Health check interval doubles and caps
    #[test]
    fn health_check_interval_doubles_and_caps() {
        let sm = ConnectionStateMachine::new();
        assert_eq!(sm.health_check_interval(0).as_millis(), 30_000);
        assert_eq!(sm.health_check_interval(1).as_millis(), 60_000);
        assert_eq!(sm.health_check_interval(2).as_millis(), 120_000);
        assert_eq!(sm.health_check_interval(3).as_millis(), 240_000);
        // check 4 would be 480_000 but cap is 300_000
        assert_eq!(sm.health_check_interval(4).as_millis(), 300_000);
        assert_eq!(sm.health_check_interval(10).as_millis(), 300_000);
    }

    // 17. is_operational only in Connected
    #[test]
    fn is_operational_only_when_connected() {
        let mut sm = ConnectionStateMachine::new();
        assert!(!sm.is_operational()); // Disconnected
        sm.on_connecting().unwrap();
        assert!(!sm.is_operational()); // Connecting
        sm.on_connected().unwrap();
        assert!(sm.is_operational()); // Connected ✓
        sm.on_disconnected().unwrap();
        assert!(!sm.is_operational()); // Reconnecting
    }

    // 18. is_outage_detected after threshold failures
    #[test]
    fn is_outage_detected_after_threshold_failures() {
        let outage_config = OutageDetectionConfig {
            consecutive_failure_threshold: 3,
            ..OutageDetectionConfig::default()
        };
        let mut sm =
            ConnectionStateMachine::with_config(ReconnectionConfig::default(), outage_config);
        sm.on_connecting().unwrap();
        sm.on_connected().unwrap();
        sm.on_disconnected().unwrap();
        assert!(!sm.is_outage_detected());
        sm.on_reconnect_failed().unwrap(); // failures = 1
        assert!(!sm.is_outage_detected());
        sm.on_reconnect_failed().unwrap(); // failures = 2
        assert!(!sm.is_outage_detected());
        sm.on_reconnect_failed().unwrap(); // failures = 3 → threshold
        assert!(sm.is_outage_detected());
    }

    // 19. reset_counters clears all counters
    #[test]
    fn reset_counters_clears_all_fields() {
        let mut sm = ConnectionStateMachine::new();
        sm.on_connecting().unwrap();
        sm.on_connected().unwrap();
        sm.on_disconnected().unwrap();
        sm.on_reconnect_failed().unwrap();
        sm.on_reconnect_failed().unwrap();
        sm.reset_counters();
        assert!(!sm.is_outage_detected());
    }

    // 20a. on_manual_retry resets consecutive_successes (regression for review #1).
    //
    // Scenario the reviewer flagged:
    //   1. Enter Degraded, accumulate one health-check success (count=1).
    //   2. on_manual_retry → Connecting.
    //   3. New outage cycle eventually re-enters Degraded with
    //      recovery_confirmation_count=2.
    //   4. A single success in the new cycle must NOT trigger recovery — the
    //      reset on manual retry should have wiped the in-flight count.
    #[test]
    fn manual_retry_resets_consecutive_successes_across_cycles() {
        let outage_config = OutageDetectionConfig {
            recovery_confirmation_count: 2,
            ..OutageDetectionConfig::default()
        };
        let mut sm =
            ConnectionStateMachine::with_config(ReconnectionConfig::default(), outage_config);

        // Cycle 1: accumulate a partial success in Degraded.
        sm.on_enter_degraded().unwrap();
        let s = sm.on_health_check_success().unwrap();
        assert_eq!(s, ConnectionState::Degraded); // count=1 of 2

        // User clicks Retry → Connecting; counters MUST be reset.
        sm.on_manual_retry().unwrap();
        assert_eq!(sm.state(), &ConnectionState::Connecting);

        // Cycle 2: connect fails, drop into Degraded again via the documented path.
        sm.on_disconnected().unwrap(); // Connecting → Disconnected
        sm.on_enter_degraded().unwrap();

        // Single success in the new cycle must NOT trigger recovery, because
        // recovery_confirmation_count is 2 and the previous cycle's count was
        // cleared on manual_retry. With the bug, this would return Connecting.
        let s = sm.on_health_check_success().unwrap();
        assert_eq!(
            s,
            ConnectionState::Degraded,
            "single success in a fresh cycle must not recover — \
             counters from the prior cycle leaked"
        );
    }

    // 20b. on_disconnected from Connecting → Disconnected (review #2).
    #[test]
    fn disconnect_from_connecting_goes_to_disconnected_not_reconnecting() {
        let mut sm = ConnectionStateMachine::new();
        sm.on_connecting().unwrap();
        sm.on_disconnected().unwrap();
        assert_eq!(
            sm.state(),
            &ConnectionState::Disconnected,
            "an initial-connect failure must surface as Disconnected so the \
             orchestrator owns the retry-vs-degrade decision"
        );
    }

    // 20. Outage detected after consecutive failures (explicit counter check)
    #[test]
    fn outage_detected_after_consecutive_failures() {
        let config = OutageDetectionConfig {
            consecutive_failure_threshold: 3,
            ..OutageDetectionConfig::default()
        };
        let mut sm = ConnectionStateMachine::with_config(ReconnectionConfig::default(), config);
        sm.on_connecting().unwrap();
        sm.on_connected().unwrap();
        sm.on_disconnected().unwrap();
        for _ in 0..3 {
            let _ = sm.on_reconnect_failed(); // may reach max_attempts first
        }
        assert!(sm.is_outage_detected());
    }
}
