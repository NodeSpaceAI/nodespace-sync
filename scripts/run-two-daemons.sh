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
# ## Required environment
#
# - `NODESPACE_SYNC_ROOT_PASS` — SurrealDB root password for the
#   bootstrap step. The script refuses to run without it set, so a
#   demo password doesn't get baked into a checked-in default. For
#   local dev: `export NODESPACE_SYNC_ROOT_PASS=root` once per shell.
#
# ## Optional environment
#
# - `RUN_DIR` (default `/tmp/nodespace-demo`)  — root for logs, DBs,
#   sockets, PIDs.
# - `RUN_CLEAN=1` — wipe previous SurrealKV dbs + sockets before
#   starting. **Off by default** so a failed run's state is
#   inspectable. Set this only when you want a known-empty slate.
# - `CORE_ROOT` (default `../core`) — path to the sibling
#   `nodespace-core` checkout, used in the printed launch commands.
#
# Stop everything: `kill $(cat /tmp/nodespace-demo/*.pid)` or just
# Ctrl-C this script's child processes if they were spawned in the
# foreground.
#
# Run from the nodespace-sync repo root:
#   ./scripts/run-two-daemons.sh

set -euo pipefail

# Fail loudly if the bootstrap secret isn't in the env, rather than
# baking a default into a tracked script. Devs export this once.
: "${NODESPACE_SYNC_ROOT_PASS:?must be exported (e.g. NODESPACE_SYNC_ROOT_PASS=root)}"

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$REPO_ROOT"

RUN_DIR="${RUN_DIR:-/tmp/nodespace-demo}"
LOG_DIR="$RUN_DIR/logs"
DB_DIR="$RUN_DIR/dbs"
SOCK_DIR="$RUN_DIR/sockets"
CORE_ROOT="${CORE_ROOT:-../core}"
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
# The runbook leans on bunx for the vite dev server; flag missing
# bun early instead of surprising the user after the daemons are up.
require bunx

# Default: preserve previous run's KV + sockets so a flaky propagation
# bug can be re-inspected. Opt-in `RUN_CLEAN=1` to wipe.
if [ "${RUN_CLEAN:-0}" = "1" ]; then
    echo "≫ RUN_CLEAN=1: wiping $DB_DIR and $SOCK_DIR"
    rm -rf "$DB_DIR" "$SOCK_DIR"
fi
mkdir -p "$DB_DIR/alice" "$DB_DIR/bob" "$SOCK_DIR"

# ----- 1. local SurrealDB --------------------------------------------

if pgrep -f "surreal start memory --bind 127.0.0.1:8001" >/dev/null; then
    echo "≫ surreal already running on 127.0.0.1:8001"
    SURREAL_PID=""
else
    echo "≫ starting surreal on 127.0.0.1:8001"
    surreal start memory --bind 127.0.0.1:8001 --user root \
        --pass "$NODESPACE_SYNC_ROOT_PASS" \
        >"$LOG_DIR/surreal.log" 2>&1 &
    SURREAL_PID=$!
    echo "$SURREAL_PID" >"$RUN_DIR/surreal.pid"
    # Wait until the port is actually accepting connections, not a
    # fixed sleep — busy machines need longer, fast ones don't need
    # the wait at all.
    until nc -z 127.0.0.1 8001 >/dev/null 2>&1; do sleep 0.1; done
fi

# ----- 2. sync-bootstrap (one-shot) ----------------------------------

echo "≫ applying cloud schema via sync-bootstrap"
echo "  (first run cold-builds sync-bootstrap, cloud-worker, and"
echo "   nodespaced-pro — expect 5-10 min on a clean cargo cache;"
echo "   subsequent runs are seconds.)"
cargo run --features dev-auth --bin sync-bootstrap -- \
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
    until nc -z 127.0.0.1 8787 >/dev/null 2>&1; do sleep 0.1; done
fi

# ----- 4-5. nodespaced-pro × 2 ---------------------------------------

start_daemon() {
    local user_id="$1"
    local sock="$2"
    local db_path="$3"
    local log="$LOG_DIR/nspro-$user_id.log"
    local pidfile="$RUN_DIR/nspro-$user_id.pid"

    # `pgrep -F pidfile` ties the liveness check to the pid AND to
    # the original command pattern, so a PID-recycled-after-reboot
    # process doesn't trip the "already running" branch.
    if [ -f "$pidfile" ] && pgrep -F "$pidfile" -f "nodespaced-pro --user-id $user_id" >/dev/null 2>&1; then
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
    # Poll for the socket to appear (the daemon creates it after
    # SurrealKV init + auto-signin). 30s budget covers slow first
    # boots on a cold cargo cache.
    local waited=0
    until [ -S "$sock" ] || [ "$waited" -ge 300 ]; do
        sleep 0.1
        waited=$((waited + 1))
    done
    if [ ! -S "$sock" ]; then
        echo "  ! nodespaced-pro [$user_id] socket never appeared at $sock (tail $log)" >&2
    fi
}

start_daemon alice "$SOCK_DIR/alice.sock" "$DB_DIR/alice/db"
start_daemon bob   "$SOCK_DIR/bob.sock"   "$DB_DIR/bob/db"

echo ""
echo "All services up. Logs: $LOG_DIR"
echo ""
echo "── Launch the two Tauri windows ──────────────────────────────────"
echo ""
echo "# Terminal A (vite dev server, shared by both windows):"
echo "cd $CORE_ROOT/packages/desktop-app && bunx vite dev --port 1420"
echo ""
echo "# Terminal B (alice):"
echo "cd $CORE_ROOT && NODESPACED_SOCKET='$SOCK_DIR/alice.sock' \\"
echo "    ./target/debug/nodespace-app"
echo ""
echo "# Terminal C (bob):"
echo "cd $CORE_ROOT && NODESPACED_SOCKET='$SOCK_DIR/bob.sock' \\"
echo "    ./target/debug/nodespace-app"
echo ""
echo "Note: cold-build the desktop binary once before the demo so"
echo "      launches are instant — \`bun run dev:tauri\` can't run"
echo "      twice (port 1420 collision), so we share one vite dev"
echo "      server. From $CORE_ROOT:"
echo "      'cargo build --manifest-path packages/desktop-app/src-tauri/Cargo.toml \\"
echo "         --bin nodespace-app --no-default-features'"
echo "      (~20-30 min on M-series, then seconds.)"
echo ""
echo "── Tear down ─────────────────────────────────────────────────────"
echo ""
echo "kill \$(cat $RUN_DIR/*.pid 2>/dev/null) ; rm -rf $RUN_DIR"
echo ""
