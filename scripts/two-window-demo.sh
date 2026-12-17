#!/usr/bin/env bash
# Two-window NodeSpace Sync demo on Supabase (M3).
#
# Launches two `nodespaced` daemons (two devices of the same Supabase user
# sharing the collection) and two NodeSpace desktop windows, each pointed at its
# own daemon over UDS. An edit in window A appears in window B through Supabase.
#
# Prereqs:
#   - sync:  cargo build -p nodespaced-sync --bin nodespaced   (target/debug/nodespaced)
#   - core:  cd core/packages/desktop-app && bunx tauri build      (the NodeSpace.app bundle)
#   - $NODESPACE_WORKSPACE_DIR/.env (default: the parent directory of this repo) with SUPABASE_ACCESS_TOKEN
#
#   bash scripts/two-window-demo.sh
set -uo pipefail

# Resolve this script's real location (following symlinks; no `readlink -f`, which macOS bash 3.2 lacks).
_src="${BASH_SOURCE[0]}"
while [ -h "$_src" ]; do
  _dir="$(cd -P "$(dirname "$_src")" && pwd)"
  _src="$(readlink "$_src")"
  case "$_src" in /*) ;; *) _src="$_dir/$_src" ;; esac
done
REPO_ROOT="$(cd -P "$(dirname "$_src")/.." && pwd)"
SYNC="$REPO_ROOT"
# Directory holding the .env with SUPABASE_ACCESS_TOKEN (default: the parent of this repo)
WORKSPACE_DIR="${NODESPACE_WORKSPACE_DIR:-$(dirname "$REPO_ROOT")}"
CORE="${NODESPACE_CORE_DIR:-$WORKSPACE_DIR/core}"
. "$(dirname "${BASH_SOURCE[0]}")/lib/dev-ref.sh"; ns_dev_ref || exit 1   # REF/URL from NS_SUPABASE_REF (non-production only)
# the retired default id: no collection row exists any more; as a binding it means "unfiled", so new nodes are pushed with no collection
SCHEMA=tenant_demo; COLL=c0000000-0000-0000-0000-000000000001
DAEMON="$SYNC/target/debug/nodespaced"
# The built app's inner binary (run directly so we can pass per-instance env).
# tauri emits into the workspace target dir; CFBundleExecutable is `nodespace-app`.
APP_BIN="$CORE/target/release/bundle/macos/NodeSpace.app/Contents/MacOS/nodespace-app"
SOCK_A=/tmp/ns-demo-a.sock; SOCK_B=/tmp/ns-demo-b.sock

[ -x "$DAEMON" ] || { echo "missing daemon: $DAEMON (cargo build -p nodespaced-sync)"; exit 1; }
[ -x "$APP_BIN" ] || { echo "missing app: $APP_BIN (cd $CORE/packages/desktop-app && bunx tauri build)"; exit 1; }

cd "$WORKSPACE_DIR" || exit 1; set -a; . ./.env; set +a

# --- mint an owner JWT headlessly (admin generate_link -> verify) ---
KEYS=$(curl -s "https://api.supabase.com/v1/projects/$REF/api-keys?reveal=true" -H "Authorization: Bearer $SUPABASE_ACCESS_TOKEN")
ANON=$(printf '%s' "$KEYS" | python3 -c "import sys,json;print(next((k['api_key'] for k in json.load(sys.stdin) if k['name']=='anon'),''),end='')")
SROLE=$(printf '%s' "$KEYS" | python3 -c "import sys,json;print(next((k['api_key'] for k in json.load(sys.stdin) if k['name']=='service_role'),''),end='')")
GL=$(curl -s -X POST "$URL/auth/v1/admin/generate_link" -H "apikey: $SROLE" -H "Authorization: Bearer $SROLE" -H "Content-Type: application/json" --data '{"type":"magiclink","email":"t4-owner@example.com"}')
HT=$(printf '%s' "$GL" | python3 -c "import sys,json;print(json.load(sys.stdin).get('hashed_token',''),end='')")
JWT=$(curl -s -X POST "$URL/auth/v1/verify" -H "apikey: $ANON" -H "Content-Type: application/json" --data "{\"type\":\"email\",\"token_hash\":\"$HT\"}" | python3 -c "import sys,json;print((json.load(sys.stdin) or {}).get('access_token',''),end='')")
[ -n "$JWT" ] || { echo "JWT mint failed"; exit 1; }
echo "✓ minted owner JWT"

export NODESPACED_SYNC_SUPABASE_URL="$URL" NODESPACED_SYNC_ANON_KEY="$ANON" \
       NODESPACED_SYNC_SCHEMA="$SCHEMA" NODESPACED_SYNC_COLLECTION="$COLL" \
       NODESPACED_SYNC_ACCESS_TOKEN="$JWT" RUST_LOG=info

# Wipe the daemon DBs, the per-app DBs, AND the per-user sync-state cursors.
# The cursor lives at ~/.nodespace/sync-state-<user>.json — OUTSIDE the daemon DB
# dir — so wiping only /tmp left a stale advanced cursor against an empty DB: the
# daemon thought it was caught up and never re-pulled the date page, leaving it a
# *virtual* (unpersisted) node that has_child edges can't attach to → typed lines
# never appear in the other window. Wipe all three so each launch is truly fresh.
rm -rf /tmp/ns-demo-a /tmp/ns-demo-b "$SOCK_A" "$SOCK_B" \
       "$HOME/.nodespace/sync-state-demo-a.json" "$HOME/.nodespace/sync-state-demo-b.json" \
       "$HOME/.nodespace/database/demo-a" "$HOME/.nodespace/database/demo-b"
# --- two daemons over UDS (the app dials NODESPACED_SOCKET) ---
NODESPACED_SOCKET="$SOCK_A" NODESPACED_DB_PATH=/tmp/ns-demo-a/db \
  "$DAEMON" --user-id demo-a --auto-signin >/tmp/ns-demo-a.log 2>&1 &
PID_DA=$!
NODESPACED_SOCKET="$SOCK_B" NODESPACED_DB_PATH=/tmp/ns-demo-b/db \
  "$DAEMON" --user-id demo-b --auto-signin >/tmp/ns-demo-b.log 2>&1 &
PID_DB=$!
echo "✓ launched daemons A($PID_DA) B($PID_DB); waiting to bind + sign in..."
sleep 6

# --- two desktop windows, each on its own daemon socket ---
# NS_FRONTEND_LOG captures each window's Svelte console to a file (the app's
# frontend_log command) — invaluable for diagnosing cross-window sync in the GUI.
rm -f /tmp/ns-fe-a.log /tmp/ns-fe-b.log
NODESPACED_SOCKET="$SOCK_A" NODESPACE_DB_PATH="$HOME/.nodespace/database/demo-a" \
  NS_FRONTEND_LOG=/tmp/ns-fe-a.log \
  "$APP_BIN" >/tmp/ns-window-a.log 2>&1 &
PID_WA=$!
NODESPACED_SOCKET="$SOCK_B" NODESPACE_DB_PATH="$HOME/.nodespace/database/demo-b" \
  NS_FRONTEND_LOG=/tmp/ns-fe-b.log \
  "$APP_BIN" >/tmp/ns-window-b.log 2>&1 &
PID_WB=$!
echo "✓ launched two NodeSpace windows (A=$PID_WA on $SOCK_A, B=$PID_WB on $SOCK_B)"
echo
echo "Type in window A → it appears in window B (through Supabase). Ctrl-C to stop."
trap 'kill $PID_WA $PID_WB $PID_DA $PID_DB 2>/dev/null' INT TERM
wait $PID_WA $PID_WB
kill $PID_DA $PID_DB 2>/dev/null
