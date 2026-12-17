#!/usr/bin/env bash
# Two-daemon propagation smoke on Supabase (M3, headless precursor to the
# two-window UI demo). Launches two real `nodespaced` daemons — two devices of
# the same Supabase user sharing the collection — and asserts an edit on A
# round-trips to B through Supabase (Realtime + PostgREST).
#
# Auth is headless: mint an owner JWT via the admin generate_link -> verify flow
# and inject it with NODESPACED_SYNC_ACCESS_TOKEN (no password needed). Secrets stay
# in shell vars; only progress + the smoke PASS/FAIL print.
#
#   bash scripts/two-daemon-smoke.sh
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
. "$(dirname "${BASH_SOURCE[0]}")/lib/dev-ref.sh"; ns_dev_ref || exit 1   # REF/URL from NS_SUPABASE_REF (non-production only)
# the retired default id: no collection row exists any more; as a binding it means "unfiled", so new nodes are pushed with no collection
SCHEMA=tenant_demo; COLL=c0000000-0000-0000-0000-000000000001
BIN="$SYNC/target/debug/nodespaced"
SMOKE="$SYNC/target/debug/examples/propagation_smoke"

cd "$WORKSPACE_DIR" || exit 1; set -a; . ./.env; set +a

# --- mint an owner JWT headlessly ---
KEYS=$(curl -s "https://api.supabase.com/v1/projects/$REF/api-keys?reveal=true" -H "Authorization: Bearer $SUPABASE_ACCESS_TOKEN")
ANON=$(printf '%s' "$KEYS" | python3 -c "import sys,json;print(next((k['api_key'] for k in json.load(sys.stdin) if k['name']=='anon'),''),end='')")
SROLE=$(printf '%s' "$KEYS" | python3 -c "import sys,json;print(next((k['api_key'] for k in json.load(sys.stdin) if k['name']=='service_role'),''),end='')")
GL=$(curl -s -X POST "$URL/auth/v1/admin/generate_link" -H "apikey: $SROLE" -H "Authorization: Bearer $SROLE" -H "Content-Type: application/json" --data '{"type":"magiclink","email":"t4-owner@example.com"}')
HT=$(printf '%s' "$GL" | python3 -c "import sys,json;print(json.load(sys.stdin).get('hashed_token',''),end='')")
JWT=$(curl -s -X POST "$URL/auth/v1/verify" -H "apikey: $ANON" -H "Content-Type: application/json" --data "{\"type\":\"email\",\"token_hash\":\"$HT\"}" | python3 -c "import sys,json;print((json.load(sys.stdin) or {}).get('access_token',''),end='')")
[ -n "$JWT" ] || { echo "JWT mint failed"; exit 1; }
echo "✓ minted owner JWT"

# --- launch two daemons (two devices, same user, shared collection) ---
rm -rf /tmp/nssync-a /tmp/nssync-b /tmp/daemon-a.log /tmp/daemon-b.log
export NODESPACED_SYNC_SUPABASE_URL="$URL" NODESPACED_SYNC_ANON_KEY="$ANON" \
       NODESPACED_SYNC_SCHEMA="$SCHEMA" NODESPACED_SYNC_COLLECTION="$COLL" \
       NODESPACED_SYNC_ACCESS_TOKEN="$JWT" RUST_LOG=warn

NODESPACED_ADDR='[::1]:50071' NODESPACED_DB_PATH=/tmp/nssync-a/db \
  "$BIN" --user-id smoke-a --auto-signin >/tmp/daemon-a.log 2>&1 &
PID_A=$!
NODESPACED_ADDR='[::1]:50072' NODESPACED_DB_PATH=/tmp/nssync-b/db \
  "$BIN" --user-id smoke-b --auto-signin >/tmp/daemon-b.log 2>&1 &
PID_B=$!
echo "✓ launched daemons A($PID_A) B($PID_B); waiting to bind..."
sleep 5

# --- run the propagation smoke (it waits for both to reach CONNECTED) ---
"$SMOKE"; RC=$?

kill "$PID_A" "$PID_B" 2>/dev/null
wait "$PID_A" "$PID_B" 2>/dev/null
exit $RC
