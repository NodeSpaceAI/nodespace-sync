#!/usr/bin/env bash
# Live embedding round-trip check (#97 data plane + #180 generation).
#
# Two headless `nodespaced-pro` daemons (two devices of one Supabase user,
# shared collection). A creates a TOP-LEVEL text node (its own embeddable root —
# date pages are containers and aren't embedded); the daemon GENERATES a vector
# (#180), the PUSH sweep mirrors it to Supabase (#178), and B's PULL sweep
# applies it locally (#179). Prints a GENERATE / PUSH / PULL count matrix scoped
# to THIS run's node — all three == 1 means the full A → cloud → B round-trip works.
#
# Non-destructive: it only ever touches its own run's node embeddings (created
# here, cleaned up via the user JWT on exit — RLS-scoped to that user). It does
# NOT delete other rows on the shared tenant.
#
# Prereqs:
#   - NLP model at ~/.nodespace/models/nomic-embed-text-v1.5.Q8_0.gguf
#     (or set NODESPACED_MODEL_PATH). Absent → generation disabled (0/0/0).
#   - <repo-parent>/.env with SUPABASE_ACCESS_TOKEN (override via NS_ENV_FILE).
#   - Supabase project ref defaults below; override via NS_SUPABASE_REF.
#
#   bash scripts/embedding-roundtrip-check.sh
set -uo pipefail

# Derive the sync repo root from this script's location — runnable from anywhere.
SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
SYNC=$(cd "$SCRIPT_DIR/.." && pwd)
ENV_FILE="${NS_ENV_FILE:-$SYNC/../.env}"
REF="${NS_SUPABASE_REF:-vorydxpabgkmikbhwdse}"
URL="https://$REF.supabase.co"
SCHEMA=tenant_demo; COLL=c0000000-0000-0000-0000-000000000001
BIN="$SYNC/target/debug/nodespaced-pro"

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

[ -x "$BIN" ] || { echo "▶ building nodespaced-pro…"; ( cd "$SYNC" && cargo build -p nodespaced-pro --bin nodespaced-pro ) || exit 1; }
( cd "$SYNC" && cargo build -q -p nodespaced-pro --example emb_gen_check ) || exit 1

rm -rf /tmp/emb-a /tmp/emb-b /tmp/ns-demo-a.sock /tmp/ns-demo-b.sock \
       "$HOME/.nodespace/sync-state-emb-a.json" "$HOME/.nodespace/sync-state-emb-b.json"
export NODESPACED_PRO_SUPABASE_URL="$URL" NODESPACED_PRO_ANON_KEY="$ANON" \
       NODESPACED_PRO_SCHEMA="$SCHEMA" NODESPACED_PRO_COLLECTION="$COLL" \
       NODESPACED_PRO_ACCESS_TOKEN="$JWT" RUST_LOG="warn,nodespaced_pro=info"

NODESPACED_SOCKET=/tmp/ns-demo-a.sock NODESPACED_DB_PATH=/tmp/emb-a/db "$BIN" --user-id emb-a --auto-signin >/tmp/emb-a.log 2>&1 &
PA=$!
NODESPACED_SOCKET=/tmp/ns-demo-b.sock NODESPACED_DB_PATH=/tmp/emb-b/db "$BIN" --user-id emb-b --auto-signin >/tmp/emb-b.log 2>&1 &
PB=$!

NODE_ID=""
cleanup() {
  # Only ever delete THIS run's own node embeddings, via the user JWT (RLS-scoped
  # to this user) — never a blanket delete of the shared tenant.
  [ -n "$NODE_ID" ] && curl -s -X DELETE "$URL/rest/v1/embeddings?node_id=eq.$NODE_ID" \
    -H "apikey: $ANON" -H "Authorization: Bearer $JWT" -H "Content-Profile: $SCHEMA" -H "Prefer: return=minimal" >/dev/null
  kill "$PA" "$PB" 2>/dev/null
}
trap cleanup EXIT

echo "✓ launched A($PA) B($PB); waiting 18s for bind + sign-in + model load..."
sleep 18
OUT=$( cd "$SYNC" && cargo run -q -p nodespaced-pro --example emb_gen_check )
echo "$OUT"
NODE_ID=$(printf '%s' "$OUT" | grep -oE 'id=[0-9a-fA-F-]+' | head -1 | cut -d= -f2)
[ -n "$NODE_ID" ] || { echo "could not determine created node id"; exit 1; }
echo "waiting 50s for generation + push sweep (15s) + pull sweep (15s)..."
sleep 50

A_EMB=$(sqlite3 /tmp/emb-a/db "SELECT count(*) FROM embedding WHERE node_id='$NODE_ID' AND stale=0;" 2>/dev/null || echo ERR)
CLOUD_EMB=$(curl -s "$URL/rest/v1/embeddings?node_id=eq.$NODE_ID&select=node_id" -H "apikey: $ANON" -H "Authorization: Bearer $JWT" -H "Accept-Profile: $SCHEMA" | python3 -c "import sys,json;print(len(json.load(sys.stdin)))" 2>/dev/null || echo ERR)
B_EMB=$(sqlite3 /tmp/emb-b/db "SELECT count(*) FROM embedding WHERE node_id='$NODE_ID' AND stale=0;" 2>/dev/null || echo ERR)
echo "════════════ EMBEDDING ROUND-TRIP (node $NODE_ID) ════════════"
echo "GENERATE (A local non-stale):  $A_EMB   (#180)"
echo "PUSH     (cloud):              $CLOUD_EMB   (#178)"
echo "PULL     (B local non-stale):  $B_EMB   (#179)"
echo "═════════════════════════════════════════════════════════════"
[ "$A_EMB" = "1" ] && [ "$CLOUD_EMB" -ge 1 ] && [ "$B_EMB" = "1" ] && echo "✅ PASS — full A → cloud → B round-trip" || echo "❌ FAIL"
