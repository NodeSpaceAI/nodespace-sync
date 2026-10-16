#!/usr/bin/env bash
# Live concurrent-edit LWW round-trip.
#
# Two headless `nodespaced` daemons (two devices of one Supabase user, shared
# collection). They create one shared node, then BOTH edit it; the `conflict_lww_check`
# example asserts OCC + true Last-Writer-Wins converges both devices on the newer
# writer's content (no orphan / duplicate / lost node).
#
# Non-destructive: only touches its own run's future-dated page + child.
#
# Prereqs: <repo-parent>/.env with SUPABASE_ACCESS_TOKEN (override via NS_ENV_FILE).
#   bash scripts/conflict-lww-check.sh
set -uo pipefail

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
SYNC=$(cd "$SCRIPT_DIR/.." && pwd)
ENV_FILE="${NS_ENV_FILE:-$SYNC/../.env}"
. "$SCRIPT_DIR/lib/dev-ref.sh"; ns_dev_ref || exit 1   # REF/URL from NS_SUPABASE_REF (non-production only)
SCHEMA=tenant_demo; COLL=c0000000-0000-0000-0000-000000000001   # the retired default id: no collection row exists any more; as a binding it means "unfiled", so new nodes are pushed with no collectionBIN="$SYNC/target/debug/nodespaced"

[ -f "$ENV_FILE" ] || { echo "missing env file: $ENV_FILE (set NS_ENV_FILE)"; exit 1; }
set -a; . "$ENV_FILE"; set +a

# --- mint an owner JWT headlessly (admin generate_link -> verify) ---
KEYS=$(curl -s "https://api.supabase.com/v1/projects/$REF/api-keys?reveal=true" -H "Authorization: Bearer $SUPABASE_ACCESS_TOKEN")
ANON=$(printf '%s' "$KEYS" | python3 -c "import sys,json;print(next((k['api_key'] for k in json.load(sys.stdin) if k['name']=='anon'),''),end='')")
SROLE=$(printf '%s' "$KEYS" | python3 -c "import sys,json;print(next((k['api_key'] for k in json.load(sys.stdin) if k['name']=='service_role'),''),end='')")
GL=$(curl -s -X POST "$URL/auth/v1/admin/generate_link" -H "apikey: $SROLE" -H "Authorization: Bearer $SROLE" -H "Content-Type: application/json" --data '{"type":"magiclink","email":"t4-owner@example.com"}')
HT=$(printf '%s' "$GL" | python3 -c "import sys,json;print(json.load(sys.stdin).get('hashed_token',''),end='')")
JWT=$(curl -s -X POST "$URL/auth/v1/verify" -H "apikey: $ANON" -H "Content-Type: application/json" --data "{\"type\":\"email\",\"token_hash\":\"$HT\"}" | python3 -c "import sys,json;print((json.load(sys.stdin) or {}).get('access_token',''),end='')")
[ -n "$JWT" ] || { echo "JWT mint failed"; exit 1; }
echo "✓ minted owner JWT"

[ -x "$BIN" ] || { echo "▶ building nodespaced…"; ( cd "$SYNC" && cargo build -p nodespaced-sync --bin nodespaced ) || exit 1; }
( cd "$SYNC" && cargo build -q -p nodespaced-sync --example conflict_lww_check ) || exit 1

rm -rf /tmp/cf-a /tmp/cf-b /tmp/ns-cf-a.sock /tmp/ns-cf-b.sock \
       "$HOME/.nodespace/sync-state-cf-a.json" "$HOME/.nodespace/sync-state-cf-b.json"
export NODESPACED_SYNC_SUPABASE_URL="$URL" NODESPACED_SYNC_ANON_KEY="$ANON" \
       NODESPACED_SYNC_SCHEMA="$SCHEMA" NODESPACED_SYNC_COLLECTION="$COLL" \
       NODESPACED_SYNC_ACCESS_TOKEN="$JWT" RUST_LOG="warn,nodespaced_sync=warn"

NODESPACED_SOCKET=/tmp/ns-cf-a.sock NODESPACED_DB_PATH=/tmp/cf-a/db "$BIN" --user-id cf-a --auto-signin >/tmp/cf-a.log 2>&1 &
PA=$!
NODESPACED_SOCKET=/tmp/ns-cf-b.sock NODESPACED_DB_PATH=/tmp/cf-b/db "$BIN" --user-id cf-b --auto-signin >/tmp/cf-b.log 2>&1 &
PB=$!
cleanup() { kill "$PA" "$PB" 2>/dev/null; }
trap cleanup EXIT

echo "✓ launched A($PA) B($PB); waiting 12s for bind + sign-in…"
sleep 12
( cd "$SYNC" && NS_SOCK_A=/tmp/ns-cf-a.sock NS_SOCK_B=/tmp/ns-cf-b.sock \
    cargo run -q -p nodespaced-sync --example conflict_lww_check )
