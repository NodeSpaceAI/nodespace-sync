#!/usr/bin/env bash
# ──────────────────────────────────────────────────────────────────────────────
# Headless check: a missing plist environment must not stop the daemon.
#
# Boots the Sync daemon with NONE of NODESPACED_SYNC_SUPABASE_URL,
# NODESPACED_SYNC_ANON_KEY, NODESPACED_SYNC_HOST set, in an isolated home with no
# model, and asserts that it
#   1. logs that cloud sync is unavailable (and which variable is missing),
#   2. still serves gRPC (databases open and work as local), and
#   3. is still running afterwards (it did not exit).
#
# No network, no Supabase, no Worker. Never touches the real ~/.nodespace.
#
# Usage:  bash scripts/sync-unavailable-check.sh [path-to-nodespaced]
#         (defaults to target/debug/nodespaced)
# ──────────────────────────────────────────────────────────────────────────────
set -uo pipefail

SYNC="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${1:-$SYNC/target/debug/nodespaced}"
[ -x "$BIN" ] || { echo "✗ daemon binary not found/executable: $BIN (build it first: cargo build -p nodespaced-sync)"; exit 1; }

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
LOG="$TMP/daemon.log"
mkdir -p "$TMP/home"

env -u NODESPACED_SYNC_SUPABASE_URL -u NODESPACED_SYNC_ANON_KEY -u NODESPACED_SYNC_HOST \
  HOME="$TMP/home" NODESPACE_HOME="$TMP/home" NODESPACED_MODEL_PATH="$TMP/no-model.gguf" RUST_LOG=info \
  "$BIN" --db-path "$TMP/db" --socket "$TMP/d.sock" --user-id check > "$LOG" 2>&1 &
pid=$!

served=""
for _ in $(seq 1 200); do
  grep -q "gRPC: serving" "$LOG" 2>/dev/null && { served=1; break; }
  kill -0 "$pid" 2>/dev/null || break
  sleep 0.1
done
sleep 1
alive=""
kill -0 "$pid" 2>/dev/null && alive=1
kill "$pid" 2>/dev/null
wait "$pid" 2>/dev/null

[ -n "$served" ] || { echo "✗ the daemon never started serving gRPC"; cat "$LOG"; exit 1; }
[ -n "$alive" ] || { echo "✗ the daemon exited instead of staying up with sync unavailable"; cat "$LOG"; exit 1; }
grep -q "cloud sync is unavailable" "$LOG" \
  || { echo "✗ the daemon did not report that cloud sync is unavailable"; cat "$LOG"; exit 1; }
grep "cloud sync is unavailable" "$LOG" | grep -q "NODESPACED_SYNC_SUPABASE_URL" \
  || { echo "✗ the message does not name the missing variable"; cat "$LOG"; exit 1; }
echo "✓ PASS — a missing plist environment leaves sync unavailable; the daemon keeps serving local databases"
