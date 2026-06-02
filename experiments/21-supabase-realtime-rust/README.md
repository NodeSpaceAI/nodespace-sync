# #21 — Supabase Realtime WebSocket Protocol from Rust (tokio-tungstenite)

Validates whether a minimal Rust binary using tokio-tungstenite can speak the Phoenix channels
protocol, authenticate with a user JWT, and receive RLS-filtered WAL events from Supabase Realtime.

This experiment does NOT re-validate RLS correctness — that is proven in experiment 20.
This is purely about the Rust client protocol.

## Layout

```
experiments/21-supabase-realtime-rust/
├── README.md          — this file
├── findings.md        — all 6 findings questions answered
├── Cargo.toml         — standalone workspace (not part of nodespace-sync workspace)
├── src/
│   └── main.rs        — the Rust binary (7-step validation harness)
└── transcripts/       — raw terminal output from runs (gitignored)
```

## Prerequisites

1. The `test_tenant` schema from experiment 20 must be deployed on the Supabase project.
   - `experiments/20-supabase-rls-validation/sql/01-schema.sql` — schema + RLS policies
   - `experiments/20-supabase-rls-validation/sql/02-seed.sql` — seed data (fixed UUIDs)

2. Environment variables at repo root `.env`:
   ```
   SUPABASE_URL=https://vorydxpabgkmikbhwdse.supabase.co
   SUPABASE_ANON_KEY=<publishable key>
   SUPABASE_SERVICE_KEY=<service role key>
   ```

## Running

```bash
cd experiments/21-supabase-realtime-rust
cargo run --bin realtime-client
```

With debug output:
```bash
RUST_LOG=debug cargo run --bin realtime-client
```

The binary runs all 7 validation steps and prints PASS/FAIL per step. Each run creates and
deletes fresh test users (idempotent). Test users are deleted at the end of the run.

## What the Binary Validates

| Step | Validates |
|------|-----------|
| 1 | Create test users + grant collection access |
| 2 | User A connects, joins Phoenix channel, join handshake confirmed |
| 3 | User B connects (separate WebSocket, different collection access) |
| 4 | Heartbeat loop keeps connection alive for 5 minutes |
| 5 | Event delivery latency: Postgres write → Rust client receipt (p50/p95, n=10) |
| 6 | Reconnection: close + reconnect + re-join confirmed manually (no auto-rejoin) |
| 7 | Token refresh behavior documented |

## Key Results (run 2026-06-02)

- Join handshake: 30–40ms
- Heartbeat: 25s interval, server-acknowledged, connection stable for 5 minutes (11 beats)
- Latency: p50=320ms, p95=424ms (light write load, single client, west-coast → US-East)
- Reconnection: manual `phx_join` required on every new WebSocket connection
- tokio-tungstenite is sufficient; no sidecar or FFI approach needed

See `findings.md` for complete analysis and architecture recommendation.
