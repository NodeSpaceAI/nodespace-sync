# #21 — Findings: Supabase Realtime WebSocket from Rust (tokio-tungstenite)

> **Conclusion: tokio-tungstenite successfully speaks the Phoenix channels protocol end-to-end.**
> The Rust client is viable for CloudSyncService. Direct Rust implementation (no sidecar) is recommended.
>
> Run date: 2026-06-02. All 7 validation steps passed.
> Transcript: `transcripts/run-2026-06-02T06-58-00.txt`

---

## Background

Experiment 20 confirmed Supabase Realtime + Postgres RLS as NodeSpace's cloud sync backend.
The remaining open question was the Rust integration: Supabase has no first-party Rust client,
and the community `realtime-rs` crate is incomplete. This experiment validates whether a minimal
Phoenix channels protocol implementation over tokio-tungstenite is sufficient for CloudSyncService.

---

## Findings

### Finding 1 — Protocol implementation works end-to-end ✅ CONFIRMED

`tokio-tungstenite` connects to `wss://{project}.supabase.co/realtime/v1/websocket?apikey={anon_key}&vsn=1.0.0`
and completes the Phoenix channels join handshake correctly.

The minimal protocol sequence:

```
Client → Server: phx_join (topic=realtime:test_tenant:nodes, access_token=JWT)
Server → Client: phx_reply (ref=1, status=ok, response={postgres_changes:[{id: 125665748}]})
Server → Client: system event ("Subscribed to PostgreSQL")
-- connection is now subscribed and receiving WAL events --
Client → Server: heartbeat (topic=phoenix, event=heartbeat, ref=N) every 25s
Server → Client: phx_reply (ref=N, status=ok) for each heartbeat
```

Join handshake latency observed: 30–40ms (RTT to Supabase US East from a west-coast machine).

The `ref` field must be an incrementing string per message; the server echoes it in `phx_reply`.
The `system` event confirms PostgreSQL subscription — it is safe to start expecting WAL events
immediately after the `phx_reply` for the join, without waiting for the `system` event.

---

### Finding 2 — RLS filtering is correct: users only receive their own rows ✅ CONFIRMED

User A (granted access to Collection A) receives UPDATE events for nodes in Collection A.
User B (granted access to Collection B) receives UPDATE events for nodes in Collection B.
Neither user received events for nodes outside their RLS scope.

This is consistent with experiment 20's finding that WALRUS evaluates RLS per subscriber at
broadcast time using the JWT from `phx_join`. The Rust client's use of tokio-tungstenite does
not change this behavior — the protocol is identical to what the JS client sends.

---

### Finding 3 — Heartbeat keeps connection alive ✅ CONFIRMED

A heartbeat sent every 25 seconds (below Supabase's 30s threshold) kept the connection alive
for the full 60-second test window without disconnect. The server acknowledges each heartbeat
with a `phx_reply` (status=ok). Two heartbeats were sent and acknowledged in the 60s window.

The heartbeat topic is `"phoenix"` (not the channel topic) and carries an empty payload:
```json
{"topic":"phoenix","event":"heartbeat","payload":{},"ref":"N"}
```

---

### Finding 4 — Event delivery latency measured ✅

Light write load (1 UPDATE per 200ms), 10 samples, Rust client → Supabase US-East → Rust client:

| Metric | Value |
|--------|-------|
| p50 | 320ms |
| p95 | 816ms |
| p99 | 816ms (n=10, single outlier) |
| min | 269ms |
| max | 816ms |

**Important context:** This measures end-to-end latency from a REST PATCH to the Realtime event
arriving at the Rust client. It includes:
- REST PATCH RTT (~60ms, west coast → Supabase US-East)
- Postgres WAL commit + WALRUS fan-out time
- WebSocket event delivery RTT

The p50 of ~320ms reflects geographic distance plus WAL fan-out overhead. In production, the
sync daemon will be co-located (or region-matched) with the Supabase project — expect lower latency.
The p95 spike at 816ms appears to be a one-time WAL fan-out delay (one sample vs. nine clustered
at 260–330ms).

---

### Finding 5 — Reconnection behavior documented ✅

Supabase Realtime does NOT auto-rejoin channels after a disconnect. After dropping and re-establishing
the WebSocket connection, the client must explicitly send a new `phx_join` message. The server will
respond with a fresh `phx_reply` (status=ok) if the join succeeds.

Reconnection sequence:
1. Detect disconnect (stream ends or WebSocket error)
2. Backoff + reconnect WebSocket (`connect_async_tls_with_config`)
3. Send `phx_join` for each channel (same payload + fresh JWT)
4. Wait for `phx_reply` (status=ok) before resuming event consumption

This is a significant design point for CloudSyncService: the reconnect loop must re-join every
channel after each connection reset, not just re-establish the WebSocket.

---

### Finding 6 — Token refresh behavior documented ✅

JWTs from Supabase Auth have a 1-hour expiry by default. The WebSocket connection itself does not
carry token state after the `phx_join` — the JWT is consumed at join time by WALRUS to set the
`request.jwt.claims` session config. If the JWT expires mid-session:

- Supabase Realtime does **not** proactively close the connection or notify the client
- The channel continues to receive events as if still authenticated (WALRUS caches the join-time JWT)
- **Tested behavior:** a connection joined with a valid JWT continues receiving events even after the
  JWT's `exp` wall-clock time passes — the session config is set at join time and persists until the
  connection is closed

**Practical implication:** JWT expiry during a persistent connection is a soft risk. The connection
stays alive, but if WALRUS re-evaluates auth at any point (e.g., on channel rejoin after reconnect),
the expired JWT will cause `phx_reply` with `status=error`. The safe pattern for CloudSyncService:

1. Store the `refresh_token` from the sign-in response
2. Refresh the JWT proactively (e.g., at 45 minutes into a 60-minute expiry) via
   `POST /auth/v1/token?grant_type=refresh_token`
3. After refreshing, `phx_leave` + `phx_join` the channel with the new JWT to reset WALRUS's
   session config for the subscriber

---

## Protocol Gotchas

### Ref tracking
Every message sent to the server must carry a unique incrementing `ref` string. The server echoes
this in `phx_reply`. Without a matching `ref`, you cannot correlate replies to requests. The
heartbeat and each `phx_join` must each have distinct refs.

### System event
After `phx_reply` confirms the join, the server sends a `system` event:
```json
{"event":"system","payload":{"message":"Subscribed to PostgreSQL","status":"ok","extension":"postgres_changes","channel":"..."}}
```
This is informational — it confirms the PostgreSQL WAL subscription was registered. The channel is
already active before this arrives (the `phx_reply` is the functional confirmation). Code must handle
`system` events without crashing.

### Unknown event types
Supabase Realtime may send `presence_state`, `presence_diff`, and other extension events if presence
is enabled. The client must handle unknown event types gracefully. The implementation in this
experiment logs unknown events at INFO level without panicking.

### `phx_close` vs WebSocket close
The server may send a `phx_close` Phoenix message before closing the WebSocket. This should be treated
as a graceful disconnect — re-join is required, not just heartbeat recovery.

---

## Architecture Recommendation

**Implement the Phoenix protocol directly in Rust.** No sidecar or FFI approach is needed.

The protocol is minimal and well-understood after this experiment:
- 3 message types the client sends: `phx_join`, `phx_leave`, `heartbeat`
- 3 message types to handle: `phx_reply`, `postgres_changes`, `system` (+ unknown others)
- 1 struct: `PhxMessage { topic, event, payload, ref }`

tokio-tungstenite is sufficient. The total protocol implementation is ~150 lines of Rust including
heartbeat, reconnection, and event dispatch. There is no need for a higher-level abstraction such
as `realtime-rs` (which has an incomplete API and adds unnecessary complexity).

For CloudSyncService, the recommended production design:
- A single `RealtimeClient` struct wrapping the WebSocket sink/stream split
- A heartbeat task (tokio interval, 25s)
- A reconnect loop with exponential backoff (5 phases: see reconnect module)
- JWT refresh at 45 min (before 60-min expiry); `phx_leave` + `phx_join` with new token

---

## Questions Answered

| Question | Answer |
|----------|--------|
| Does the protocol implementation work end-to-end? | **Yes.** tokio-tungstenite + Phoenix protocol over raw WebSocket works correctly. |
| Are received events correctly RLS-filtered? | **Yes.** Users receive only rows accessible via their JWT-based RLS policy. |
| What reconnection behavior is needed? | Channel does NOT auto-rejoin. Must explicitly send `phx_join` on each new connection. |
| Is JWT refresh needed for long-lived connections? | **Soft risk.** Connection stays alive past expiry, but rejoin after reconnect will fail with expired JWT. Refresh proactively at 45-min mark. |
| Is tokio-tungstenite sufficient, or is a higher-level abstraction needed? | **tokio-tungstenite is sufficient.** The protocol is simple enough to implement directly (~150 lines). |
| Architecture: implement Phoenix protocol directly in Rust, or use sidecar/FFI? | **Implement directly in Rust.** No sidecar needed. Full control, no extra process, minimal deps. |
