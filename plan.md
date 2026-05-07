# Issue #6 — WebSocket Connection State Machine: Implementation Plan

## What We're Building

A pure state machine (`ConnectionStateMachine`) in `src/connection.rs` that manages the lifecycle of the sync service's WebSocket connection to SurrealDB Cloud. **No actual I/O.** The machine holds state and produces transition results; the surrounding Tokio orchestrator drives it based on real network events.

Architecture source: `cloud-sync-error-handling.md § WebSocket Connection State Machine`.

---

## State Diagram

```
                    on_connecting()
  Disconnected ─────────────────────→ Connecting
       ↑                                  │
       │ on_reconnect_failed()            │ on_connected()
       │ (max attempts reached)           ↓
       │                             Connected
       │                                  │
       │                                  │ on_disconnected()
       │                                  ↓
       │              on_reconnect_failed()
       │       Reconnecting { attempt } ──────────── (attempt+1)
       │              │                                  │
       │              │ on_connecting()                  │ (loops back to Connecting)
       │              ▼                                  │
       └─────────── (max_attempts reached) ─────────────┘

  Degraded ← on_enter_degraded() from Disconnected or Reconnecting
  Degraded → on_manual_retry() or on_health_check_success() (×N) → Connecting
```

---

## Data Structures

### `ConnectionState` (5 variants)
```
Disconnected | Connecting | Connected | Reconnecting { attempt: u32 } | Degraded
```

### `ReconnectionConfig` (defaults: 1s base, 60s max, 2× multiplier, 0.5 jitter, 10 max attempts)

### `OutageDetectionConfig` (defaults: 3 failure threshold, 30s health check, 300s max, 2 recovery confirmations)

### `ConnectionStateMachine`
Fields: `state`, `reconnection_config`, `outage_config`, `consecutive_failures: u32`, `consecutive_successes: u32`

### `InvalidTransition` — `thiserror::Error` for illegal state transitions

---

## Method Contracts

| Method | Valid from | Moves to | Side effects |
|--------|-----------|----------|--------------|
| `on_connecting()` | Disconnected, Reconnecting | Connecting | — |
| `on_connected()` | Connecting | Connected | reset_counters() |
| `on_disconnected()` | Connected, Connecting | Reconnecting{0} | — |
| `on_reconnect_failed()` | Reconnecting{n} | Reconnecting{n+1} or Disconnected | consecutive_failures++ |
| `on_enter_degraded()` | Disconnected, Reconnecting | Degraded | — |
| `on_health_check_success()` | Degraded | Degraded or Connecting | consecutive_successes++; if >= threshold → Connecting |
| `on_health_check_failure()` | Degraded | Degraded | consecutive_successes = 0 |
| `on_manual_retry()` | Degraded, Disconnected | Connecting | — |

### Backoff Formula
```
base = min(base_delay_ms * multiplier^attempt, max_delay_ms)
jitter = base * (random_float_in_[-0.5, 0.5] * jitter_factor)
delay = base + jitter
```
Valid range for attempt N: `[base*(1-jitter_factor/2), base*(1+jitter_factor/2)]`

### Health Check Interval Formula
```
min(health_check_interval_ms * 2^check_number, health_check_max_interval_ms)
```

---

## Test Plan

### Unit Tests (20 required by issue spec)

| # | Test name | What it validates |
|---|-----------|-------------------|
| 1 | `initial_state_is_disconnected` | Machine starts in Disconnected |
| 2 | `happy_path_connect` | Disconnected → Connecting → Connected |
| 3 | `disconnect_from_connected_enters_reconnecting` | Connected → Reconnecting{0} |
| 4 | `reconnect_failed_increments_attempt` | Reconnecting{n} → Reconnecting{n+1} |
| 5 | `max_retries_reached_enters_disconnected` | After max_attempts → Disconnected |
| 6 | `enter_degraded_from_disconnected` | Disconnected → Degraded |
| 7 | `health_check_recovery_after_threshold` | 2× success in Degraded → Connecting |
| 8 | `health_check_failure_resets_success_counter` | Success then failure resets counter |
| 9 | `manual_retry_from_degraded` | Degraded → Connecting |
| 10 | `manual_retry_from_disconnected` | Disconnected → Connecting |
| 11 | `invalid_on_connecting_from_connected` | Returns InvalidTransition error |
| 12 | `invalid_on_connected_from_disconnected` | Returns InvalidTransition error |
| 13 | `backoff_delay_doubles_each_attempt` | attempt 1 delay ≈ 2× attempt 0 delay (jitter stripped by using zero-jitter config) |
| 14 | `backoff_delay_capped_at_max` | attempt 20 delay ≤ max_delay_ms |
| 15 | `backoff_jitter_within_bounds` | 100 iterations all within [base*0.75, base*1.25] for default jitter |
| 16 | `health_check_interval_doubles_and_caps` | interval 0=30s, interval 1=60s, interval 10=300s (capped) |
| 17 | `is_operational_only_when_connected` | true in Connected, false in all others |
| 18 | `is_outage_detected_after_threshold_failures` | true after 3 failures (default) |
| 19 | `reset_counters_clears_all_fields` | consecutive_failures and successes go to 0 |
| 20 | `outage_detected_after_consecutive_failures` | 3× on_reconnect_failed → is_outage_detected() |

### Integration Tests (`tests/connection_integration.rs`)

Integration tests exercise multi-step scenarios that cross module boundaries and simulate realistic connection lifecycle sequences. They are slower and more scenario-driven than unit tests.

| # | Scenario | What it validates |
|---|----------|-------------------|
| I1 | **Full connect → disconnect → reconnect cycle** | Machine drives through the complete Disconnected→Connecting→Connected→Reconnecting→Connecting→Connected path; counters reset correctly at each connect |
| I2 | **Exhaust retries → enter degraded → recover** | max_attempts failures → Disconnected → enter_degraded → N health check successes → Connecting → Connected; confirms counters clean after full recovery |
| I3 | **Flapping connection** | Repeated connect/disconnect cycles (10 iterations) without accumulating stale counter state; verifies consecutive_failures resets on connect |
| I4 | **Degraded mode health check backoff progression** | Verify health check intervals grow correctly: check 0 = 30s, check 1 = 60s, check 2 = 120s, check 3 = 240s, check 4+ = 300s (capped) |
| I5 | **Partial reconnect then outage then recovery** | 2 reconnect failures → not yet outage → 1 more failure → outage detected → health checks → recovery → state is Connecting |
| I6 | **Manual retry overrides auto backoff** | After 5 reconnect failures (not yet max), user triggers manual_retry → skips remaining backoff → jumps to Connecting |
| I7 | **Backoff delay sequence is monotonically non-decreasing (median)** | Collect 50 samples per attempt level 0–7 using zero-jitter config; median per level is non-decreasing; confirms exponential growth + cap |

---

## Implementation Steps

### Step 1 — Add `rand` dependency
Add `rand = "0.8"` to `[dependencies]` in `Cargo.toml` (required for jitter).

### Step 2 — Implement `src/connection.rs`
In order:
1. `ConnectionState`, `InvalidTransition`, configs
2. `ConnectionStateMachine::new()` / `with_config()`
3. State transition methods (validate → mutate → return)
4. `next_reconnect_delay()` — backoff + jitter using `rand::thread_rng()`
5. `health_check_interval()` — exponential growth with cap
6. Query methods: `state()`, `is_operational()`, `is_outage_detected()`
7. `reset_counters()`

### Step 3 — Unit tests (inline in `src/connection.rs`)
All 20 tests. Use `with_config` to set jitter_factor=0.0 for deterministic delay tests; use default config with range assertions for jitter test.

### Step 4 — Integration tests (`tests/connection_integration.rs`)
All 7 scenarios. Scenarios are fully synchronous (no I/O, no async) — just state machine method calls in sequence. No mock infrastructure needed.

### Step 5 — Quality gate
```bash
cargo test                             # all unit + integration tests
cargo clippy --all-targets -- -D warnings
cargo fmt -- --check
```

---

## Key Design Decisions

1. **No I/O in this module.** Timer scheduling, actual WS connect calls, and retry loops all belong to the future `sync_service.rs` orchestrator. This module is the source of truth for *when* and *how long* to wait.

2. **`rand` for jitter, not `thread_rng` seeding in tests.** Tests that need deterministic delays use `jitter_factor = 0.0` via `with_config` — no mocking of the RNG required.

3. **`on_reconnect_failed` increments consecutive_failures.** The outage threshold check (`is_outage_detected`) is a read-only query — the orchestrator decides whether to call `on_enter_degraded` based on it. This keeps transition logic clean.

4. **`on_health_check_success` returns the new `ConnectionState`.** This avoids the caller having to inspect `state()` after every health check to decide whether recovery triggered a transition.

5. **Integration tests live in `tests/`** (Rust integration test directory) so they test the module's public API exactly as downstream code will.

---

## Files Changed

| File | Change |
|------|--------|
| `Cargo.toml` | Add `rand = "0.8"` |
| `src/connection.rs` | New — full state machine + 20 unit tests |
| `tests/connection_integration.rs` | New — 7 integration scenarios |
