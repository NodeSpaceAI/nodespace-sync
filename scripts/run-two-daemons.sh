#!/usr/bin/env bash
# Stand up the full two-window Pro demo stack:
#   1. local SurrealDB (in-memory) on 127.0.0.1:8001
#   2. sync-bootstrap to apply the cloud schema (idempotent)
#   3. cloud-worker (OAuth PKCE broker) on 127.0.0.1:8787
#   4. nodespaced-pro for "alice" on /tmp/nodespace-demo/sockets/alice.sock
#   5. nodespaced-pro for "bob"   on /tmp/nodespace-demo/sockets/bob.sock
#
# Transport: ADR-033 Unix Domain Sockets. The desktop app's standard
# `GrpcClient::connect()` dials the path resolved via the
# `NODESPACED_SOCKET` env var, so each Tauri window points at one
# daemon by exporting that env var.
#
# After this script exits successfully, launch two Tauri windows in
# separate terminals (commands printed at the end).
#
# Stop everything: `kill $(cat /tmp/nodespace-demo/*.pid)` or just
# Ctrl-C this script's child processes if they were spawned in the
# foreground.
#
# Run from the nodespace-sync repo root:
#   ./scripts/run-two-daemons.sh

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$REPO_ROOT"

RUN_DIR="${RUN_DIR:-/tmp/nodespace-demo}"
LOG_DIR="$RUN_DIR/logs"
DB_DIR="$RUN_DIR/dbs"
SOCK_DIR="$RUN_DIR/sockets"
mkdir -p "$LOG_DIR" "$DB_DIR" "$SOCK_DIR"

# ----- preflight ------------------------------------------------------

require() {
    if ! command -v "$1" >/dev/null 2>&1; then
        echo "missing required binary: $1" >&2
        exit 1
    fi
}
require surreal
require cargo

# Clean up old per-daemon SurrealKV state and sockets so the demo
# always starts from a known-empty slate. Comment out if you want to
# inspect previous runs.
rm -rf "$DB_DIR" "$SOCK_DIR"
mkdir -p "$DB_DIR/alice" "$DB_DIR/bob" "$SOCK_DIR"

# ----- 1. local SurrealDB --------------------------------------------

if pgrep -f "surreal start memory --bind 127.0.0.1:8001" >/dev/null; then
    echo "≫ surreal already running on 127.0.0.1:8001"
    SURREAL_PID=""
else
    echo "≫ starting surreal on 127.0.0.1:8001"
    surreal start memory --bind 127.0.0.1:8001 --user root --pass root \
        >"$LOG_DIR/surreal.log" 2>&1 &
    SURREAL_PID=$!
    echo "$SURREAL_PID" >"$RUN_DIR/surreal.pid"
    # Give it a beat to bind.
    sleep 0.5
fi

# ----- 2. sync-bootstrap (one-shot) ----------------------------------

echo "≫ applying cloud schema via sync-bootstrap"
NODESPACE_SYNC_ROOT_PASS=root cargo run --features dev-auth --bin sync-bootstrap -- \
    --endpoint ws://127.0.0.1:8001 \
    --namespace nodespace_demo \
    --database main \
    --user root \
    >>"$LOG_DIR/bootstrap.log" 2>&1
echo "  ✓ bootstrap complete"

# ----- 3. cloud-worker -----------------------------------------------

if pgrep -f "nodespace-cloud-worker --bind 127.0.0.1:8787" >/dev/null; then
    echo "≫ cloud-worker already running on 127.0.0.1:8787"
    WORKER_PID=""
else
    echo "≫ starting cloud-worker on 127.0.0.1:8787"
    cargo run -p nodespace-cloud-worker -- \
        --bind 127.0.0.1:8787 \
        --db-endpoint ws://127.0.0.1:8001 \
        --namespace nodespace_demo \
        --database main \
        --held-tags col:demo:owner \
        >"$LOG_DIR/cloud-worker.log" 2>&1 &
    WORKER_PID=$!
    echo "$WORKER_PID" >"$RUN_DIR/cloud-worker.pid"
    sleep 0.5
fi

# ----- 4-5. nodespaced-pro × 2 ---------------------------------------

start_daemon() {
    local user_id="$1"
    local sock="$2"
    local db_path="$3"
    local log="$LOG_DIR/nspro-$user_id.log"
    local pidfile="$RUN_DIR/nspro-$user_id.pid"

    if [ -f "$pidfile" ] && kill -0 "$(cat "$pidfile")" 2>/dev/null; then
        echo "≫ nodespaced-pro [$user_id] already running ($(cat "$pidfile"))"
        return
    fi
    echo "≫ starting nodespaced-pro [$user_id] on $sock (db=$db_path)"
    NODESPACED_SOCKET="$sock" NODESPACED_DB_PATH="$db_path" \
        cargo run -p nodespaced-pro --bin nodespaced-pro -- \
            --user-id "$user_id" \
            --auto-signin \
            --cloud-endpoint ws://127.0.0.1:8001 \
            >"$log" 2>&1 &
    echo $! >"$pidfile"
}

start_daemon alice "$SOCK_DIR/alice.sock" "$DB_DIR/alice/db"
start_daemon bob   "$SOCK_DIR/bob.sock"   "$DB_DIR/bob/db"

# Give the daemons a moment to bind + connect to the cloud.
sleep 3

echo ""
echo "All services up. Logs: $LOG_DIR"
echo ""
echo "── Launch the two Tauri windows ──────────────────────────────────"
echo ""
echo "# Terminal A (vite dev server, shared by both windows):"
echo "cd ../core/packages/desktop-app && bunx vite dev --port 1420"
echo ""
echo "# Terminal B (alice):"
echo "cd ../core && NODESPACED_SOCKET='$SOCK_DIR/alice.sock' \\"
echo "    ./target/debug/nodespace-app"
echo ""
echo "# Terminal C (bob):"
echo "cd ../core && NODESPACED_SOCKET='$SOCK_DIR/bob.sock' \\"
echo "    ./target/debug/nodespace-app"
echo ""
echo "Note: cold-build the binary once before the demo so launches"
echo "      are instant — \`bun run dev:tauri\` can't run twice (port"
echo "      1420 collision), so we share one vite dev server:"
echo "      'cargo build --manifest-path ../core/packages/desktop-app/src-tauri/Cargo.toml \\"
echo "         --bin nodespace-app --no-default-features'"
echo "      (~20-30 min on M-series, then seconds.)"
echo ""
echo "── Tear down ─────────────────────────────────────────────────────"
echo ""
echo "kill \$(cat $RUN_DIR/*.pid 2>/dev/null) ; rm -rf $RUN_DIR"
echo ""
