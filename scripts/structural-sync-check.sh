#!/usr/bin/env bash
# Structural-sync diagnostic. Two headless `nodespaced`
# daemons (two devices of the same Supabase user, shared collection) + the
# `structural_sync_check` example, which drives parent/child + ordering + reparent
# + reorder + outdent on A and asserts the graph structure round-trips to B.
#
# Prints a PASS/FAIL matrix. Known gaps (G1–G6) show ❌ until S2–S4 land; pass
# STRICT=1 to make those gaps fail the run (the regression gate once fixed).
#
#   bash scripts/structural-sync-check.sh           # diagnostic (baseline must pass)
#   STRICT=1 bash scripts/structural-sync-check.sh   # full gate (all checks must pass)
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

# --- build the daemon + example if missing ---
[ -x "$BIN" ] || { echo "▶ building nodespaced (debug)…"; ( cd "$SYNC" && cargo build -p nodespaced-sync --bin nodespaced ) || exit 1; }
( cd "$SYNC" && cargo build -p nodespaced-sync --example structural_sync_check ) || exit 1

# --- launch two daemons (two devices, same user, shared collection) ---
rm -rf /tmp/nsss-a /tmp/nsss-b /tmp/nsss-a.log /tmp/nsss-b.log \
       "$HOME/.nodespace/sync-state-ss-a.json" "$HOME/.nodespace/sync-state-ss-b.json"
export NODESPACED_SYNC_SUPABASE_URL="$URL" NODESPACED_SYNC_ANON_KEY="$ANON" \
       NODESPACED_SYNC_SCHEMA="$SCHEMA" NODESPACED_SYNC_COLLECTION="$COLL" \
       NODESPACED_SYNC_ACCESS_TOKEN="$JWT" RUST_LOG=warn

NODESPACED_ADDR='[::1]:50071' NODESPACED_DB_PATH=/tmp/nsss-a/db \
  "$BIN" --user-id ss-a --auto-signin >/tmp/nsss-a.log 2>&1 &
PID_A=$!
NODESPACED_ADDR='[::1]:50072' NODESPACED_DB_PATH=/tmp/nsss-b/db \
  "$BIN" --user-id ss-b --auto-signin >/tmp/nsss-b.log 2>&1 &
PID_B=$!
echo "✓ launched daemons A($PID_A) B($PID_B); waiting to bind..."
sleep 5

# --- run the structural diagnostic ---
( cd "$SYNC" && cargo run -q -p nodespaced-sync --example structural_sync_check )
RC=$?

kill "$PID_A" "$PID_B" 2>/dev/null
wait "$PID_A" "$PID_B" 2>/dev/null
exit $RC
