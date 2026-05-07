//! Integration tests for `ConnectionStateMachine`.
//!
//! These tests exercise multi-step lifecycle scenarios that cross multiple
//! transitions in sequence, simulating realistic orchestrator behaviour.
//! All tests are synchronous — no I/O, no async, no mocks needed.

use nodespace_sync::connection::{
    ConnectionState, ConnectionStateMachine, OutageDetectionConfig, ReconnectionConfig,
};

/// Build a state machine with small limits for faster integration scenarios.
fn fast_sm() -> ConnectionStateMachine {
    ConnectionStateMachine::with_config(
        ReconnectionConfig {
            base_delay_ms: 10,
            max_delay_ms: 100,
            multiplier: 2.0,
            jitter_factor: 0.0, // deterministic delays
            max_attempts: 5,
        },
        OutageDetectionConfig {
            consecutive_failure_threshold: 3,
            health_check_interval_ms: 10,
            health_check_max_interval_ms: 80,
            recovery_confirmation_count: 2,
        },
    )
}

/// Helper: drive through a full Disconnected → Connected path.
fn connect(sm: &mut ConnectionStateMachine) {
    sm.on_connecting().unwrap();
    sm.on_connected().unwrap();
}

// ── I1: Full connect → disconnect → reconnect cycle ───────────────────────────

#[test]
fn full_connect_disconnect_reconnect_cycle() {
    let mut sm = fast_sm();

    // First connect
    connect(&mut sm);
    assert!(sm.is_operational());

    // Drop connection — enters Reconnecting
    sm.on_disconnected().unwrap();
    assert_eq!(sm.state(), &ConnectionState::Reconnecting { attempt: 0 });

    // Retry from Reconnecting (back to Connecting) then succeed
    sm.on_connecting().unwrap();
    sm.on_connected().unwrap();
    assert!(sm.is_operational());
    assert!(
        !sm.is_outage_detected(),
        "counters should be reset on connect"
    );
}

// ── I2: Exhaust retries → enter degraded → full recovery ─────────────────────

#[test]
fn exhaust_retries_degraded_then_full_recovery() {
    let mut sm = fast_sm(); // max_attempts = 5
    connect(&mut sm);
    sm.on_disconnected().unwrap();

    // Exhaust all retries
    for _ in 0..5 {
        let _ = sm.on_reconnect_failed();
    }
    assert_eq!(sm.state(), &ConnectionState::Disconnected);
    assert!(sm.is_outage_detected());

    // Enter degraded manually
    sm.on_enter_degraded().unwrap();
    assert_eq!(sm.state(), &ConnectionState::Degraded);

    // Two health check successes → recovery → Connecting
    sm.on_health_check_success().unwrap(); // 1st
    assert_eq!(sm.state(), &ConnectionState::Degraded);
    sm.on_health_check_success().unwrap(); // 2nd — triggers recovery
    assert_eq!(sm.state(), &ConnectionState::Connecting);

    // Complete the connection
    sm.on_connected().unwrap();
    assert!(sm.is_operational());
    assert!(
        !sm.is_outage_detected(),
        "counters reset after full recovery"
    );
}

// ── I3: Flapping connection (repeated cycles, no stale counter accumulation) ──

#[test]
fn flapping_connection_counters_reset_on_each_connect() {
    let mut sm = fast_sm();

    for i in 0..10 {
        connect(&mut sm);
        assert!(
            sm.is_operational(),
            "should be operational after connect #{i}"
        );
        assert!(
            !sm.is_outage_detected(),
            "outage flag should be clear after connect #{i}"
        );

        sm.on_disconnected().unwrap();
        // One failed retry — leaves us in Reconnecting{1}, which is a valid
        // source for on_connecting() so the next iteration's connect() works.
        sm.on_reconnect_failed().unwrap();
    }
}

// ── I4: Health check interval backoff progression ─────────────────────────────

#[test]
fn health_check_interval_progression() {
    let sm = fast_sm(); // base=10ms, max=80ms

    assert_eq!(sm.health_check_interval(0).as_millis(), 10);
    assert_eq!(sm.health_check_interval(1).as_millis(), 20);
    assert_eq!(sm.health_check_interval(2).as_millis(), 40);
    assert_eq!(sm.health_check_interval(3).as_millis(), 80); // hits cap
    assert_eq!(sm.health_check_interval(4).as_millis(), 80); // stays capped
    assert_eq!(sm.health_check_interval(10).as_millis(), 80);
}

// ── I5: Partial reconnect → outage detection → health check recovery ──────────

#[test]
fn partial_failures_then_outage_then_recovery() {
    let mut sm = fast_sm(); // failure threshold = 3
    connect(&mut sm);
    sm.on_disconnected().unwrap();

    // 2 failures — not yet outage
    sm.on_reconnect_failed().unwrap();
    sm.on_reconnect_failed().unwrap();
    assert!(!sm.is_outage_detected());

    // 3rd failure → outage
    sm.on_reconnect_failed().unwrap();
    assert!(sm.is_outage_detected());

    // Orchestrator enters degraded
    sm.on_enter_degraded().unwrap();

    // 1 health check fails — resets success counter
    sm.on_health_check_success().unwrap();
    sm.on_health_check_failure().unwrap();

    // Two consecutive successes now needed for recovery
    sm.on_health_check_success().unwrap();
    let final_state = sm.on_health_check_success().unwrap();
    assert_eq!(final_state, ConnectionState::Connecting);
}

// ── I6: Manual retry skips remaining backoff attempts ─────────────────────────

#[test]
fn manual_retry_overrides_auto_backoff() {
    let mut sm = fast_sm();
    connect(&mut sm);
    sm.on_disconnected().unwrap();

    // 2 failures (still within max_attempts=5)
    sm.on_reconnect_failed().unwrap();
    sm.on_reconnect_failed().unwrap();
    assert_eq!(sm.state(), &ConnectionState::Reconnecting { attempt: 2 });

    // Enter degraded (orchestrator decides to skip remaining auto-retries)
    sm.on_enter_degraded().unwrap();
    assert_eq!(sm.state(), &ConnectionState::Degraded);

    // User clicks "Retry" → immediately jumps to Connecting
    sm.on_manual_retry().unwrap();
    assert_eq!(sm.state(), &ConnectionState::Connecting);

    // And can complete the connection
    sm.on_connected().unwrap();
    assert!(sm.is_operational());
}

// ── I7: Backoff delay sequence is monotonically non-decreasing ────────────────

#[test]
fn backoff_delay_sequence_is_non_decreasing() {
    // Zero jitter for a fully deterministic test
    let sm = ConnectionStateMachine::with_config(
        ReconnectionConfig {
            jitter_factor: 0.0,
            ..ReconnectionConfig::default()
        },
        OutageDetectionConfig::default(),
    );

    let delays: Vec<u128> = (0..8)
        .map(|a| sm.next_reconnect_delay(a).as_millis())
        .collect();

    for i in 1..delays.len() {
        assert!(
            delays[i] >= delays[i - 1],
            "delay at attempt {i} ({}) < delay at attempt {} ({})",
            delays[i],
            i - 1,
            delays[i - 1]
        );
    }

    // Also confirm the cap kicks in somewhere before attempt 7
    assert_eq!(
        *delays.last().unwrap(),
        60_000,
        "delay at attempt 7 should be at the 60s cap"
    );
}
