#!/usr/bin/env bash
# Offline pull-before-push convergence (#189) — proves the #191 apply LWW gate.
#
# Scenario: A + B share a node. B goes OFFLINE and edits it (simulated by a direct
# sqlite write to B's local DB while its daemon is down — same version, OLDER
# timestamp). A edits the same node online (cloud, NEWER timestamp). B reconnects.
# Both land at the same version (a TIE), so the OLD gate (`local.version >= cloud`)
# skipped the pull forever and B stayed stranded on its losing content. With the
# #191 LWW-by-modified_at tie-break, B's reconnect pull applies A's newer edit and
# CONVERGES.
#
#   bash scripts/conflict-offline-check.sh
set -uo pipefail

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
SYNC=$(cd "$SCRIPT_DIR/.." && pwd)
ENV_FILE="${NS_ENV_FILE:-$SYNC/../.env}"
REF="${NS_SUPABASE_REF:-vorydxpabgkmikbhwdse}"
URL="https://$REF.supabase.co"
SCHEMA=tenant_demo; COLL=c0000000-0000-0000-0000-000000000001
BIN="$SYNC/target/debug/nodespaced-pro"
DB_A=/tmp/co-a/db; DB_B=/tmp/co-b/db
SOCK_A=/tmp/ns-co-a.sock; SOCK_B=/tmp/ns-co-b.sock

[ -f "$ENV_FILE" ] || { echo "missing env file: $ENV_FILE"; exit 1; }
set -a; . "$ENV_FILE"; set +a

KEYS=$(curl -s "https://api.supabase.com/v1/projects/$REF/api-keys?reveal=true" -H "Authorization: Bearer $SUPABASE_ACCESS_TOKEN")
ANON=$(printf '%s' "$KEYS" | python3 -c "import sys,json;print(next((k['api_key'] for k in json.load(sys.stdin) if k['name']=='anon'),''),end='')")
SROLE=$(printf '%s' "$KEYS" | python3 -c "import sys,json;print(next((k['api_key'] for k in json.load(sys.stdin) if k['name']=='service_role'),''),end='')")
GL=$(curl -s -X POST "$URL/auth/v1/admin/generate_link" -H "apikey: $SROLE" -H "Authorization: Bearer $SROLE" -H "Content-Type: application/json" --data '{"type":"magiclink","email":"t4-owner@example.com"}')
HT=$(printf '%s' "$GL" | python3 -c "import sys,json;print(json.load(sys.stdin).get('hashed_token',''),end='')")
JWT=$(curl -s -X POST "$URL/auth/v1/verify" -H "apikey: $ANON" -H "Content-Type: application/json" --data "{\"type\":\"email\",\"token_hash\":\"$HT\"}" | python3 -c "import sys,json;print((json.load(sys.stdin) or {}).get('access_token',''),end='')")
[ -n "$JWT" ] || { echo "JWT mint failed"; exit 1; }
echo "✓ minted owner JWT"

( cd "$SYNC" && cargo build -q -p nodespaced-pro --bin nodespaced-pro --example conflict_offline_probe ) || exit 1

rm -rf /tmp/co-a /tmp/co-b "$SOCK_A" "$SOCK_B" \
       "$HOME/.nodespace/sync-state-co-a.json" "$HOME/.nodespace/sync-state-co-b.json" \
       "$HOME/.nodespace/recovered-items-co-a.jsonl" "$HOME/.nodespace/recovered-items-co-b.jsonl"
export NODESPACED_PRO_SUPABASE_URL="$URL" NODESPACED_PRO_ANON_KEY="$ANON" \
       NODESPACED_PRO_SCHEMA="$SCHEMA" NODESPACED_PRO_COLLECTION="$COLL" \
       NODESPACED_PRO_ACCESS_TOKEN="$JWT" RUST_LOG="warn"

start_a() { NODESPACED_SOCKET="$SOCK_A" NODESPACED_DB_PATH="$DB_A" "$BIN" --user-id co-a --auto-signin >/tmp/co-a.log 2>&1 & echo $!; }
start_b() { NODESPACED_SOCKET="$SOCK_B" NODESPACED_DB_PATH="$DB_B" "$BIN" --user-id co-b --auto-signin >/tmp/co-b.log 2>&1 & echo $!; }
probe()   { ( cd "$SYNC" && cargo run -q -p nodespaced-pro --example conflict_offline_probe ); }

PA=$(start_a); PB=$(start_b)
cleanup() { kill "$PA" "$PB" 2>/dev/null; }
trap cleanup EXIT
echo "✓ launched A($PA) B($PB); waiting 12s for bind + sign-in…"
sleep 12

# 1. Create the shared node on A; capture id + date. A unique FUTURE date (valid
#    YYYY-MM-DD) so this run never collides with demo data.
DATE="$(date -u -v+$((RANDOM%3000+5000))d +%Y-%m-%d 2>/dev/null || date -u -d "+$((RANDOM%3000+5000)) days" +%Y-%m-%d)"
OUT=$(NS_SOCK="$SOCK_A" NS_OP=create NS_DATE="$DATE" probe)
ID=$(printf '%s' "$OUT" | sed -n 's/^ID=//p')
[ -n "$ID" ] || { echo "create failed: $OUT"; exit 1; }
echo "✓ created shared node $ID under $DATE"

# 2. Wait for B to receive the base node.
for _ in $(seq 1 30); do
  [ "$(NS_SOCK="$SOCK_B" NS_OP=read NS_NODE_ID="$ID" NS_DATE="$DATE" probe | sed -n 's/^CONTENT=//p')" = "base" ] && break
  sleep 1
done
echo "✓ B has the base node"

# 3. B goes OFFLINE.
kill "$PB" 2>/dev/null; for _ in $(seq 1 10); do [ -S "$SOCK_B" ] || break; sleep 1; done
echo "✓ B offline (daemon stopped)"

# 4. A edits online → cloud, NEWER timestamp.
NS_SOCK="$SOCK_A" NS_OP=edit NS_NODE_ID="$ID" NS_CONTENT="edited-by-A-online-newer" probe >/dev/null
echo "✓ A edited online (newer); letting it push…"
sleep 4

# 5. B's OFFLINE edit: same version as A's cloud edit (a TIE), but an OLDER
#    timestamp — so A must win the LWW. Direct sqlite write while B's daemon is down.
sqlite3 "$DB_B" "UPDATE node SET content='B-offline-edit', version=2, modified_at='2026-06-16T00:00:00+00:00' WHERE id='$ID';"
echo "✓ B offline-edited its local copy (version 2, older timestamp)"

# 6. B reconnects.
PB=$(start_b)
echo "✓ B back online ($PB); waiting 45s for reconnect replay + apply…"
sleep 45

# 7. Assert B converged to A's edit (only happens with the #191 tie-break).
B_CONTENT=$(NS_SOCK="$SOCK_B" NS_OP=read NS_NODE_ID="$ID" NS_DATE="$DATE" probe | sed -n 's/^CONTENT=//p')
echo "════════════ OFFLINE A-NEWER CONVERGENCE (node $ID) ════════════"
echo "B local content after reconnect: ${B_CONTENT:-<empty>}"
echo "═══════════════════════════════════════════════════════════════"
if [ "$B_CONTENT" != "edited-by-A-online-newer" ]; then
  echo "❌ FAIL — B stranded on '${B_CONTENT}' (divergence: the version-tie gate skipped A's newer edit)"
  exit 1
fi
echo "✅ PASS — B converged to A's newer edit (offline pull-before-push, #191 gate)"

# Loser-preservation (core#1303): B's superseded offline edit must be captured in
# B's local-only recovery log, not silently dropped.
REC="$HOME/.nodespace/recovered-items-co-b.jsonl"
echo "──────────── RECOVERED ITEMS (core#1303 population) ────────────"
if [ -s "$REC" ] && grep -q 'B-offline-edit' "$REC"; then
  echo "✅ PASS — B's superseded edit preserved in $REC:"
  grep 'B-offline-edit' "$REC" | tail -1
else
  echo "❌ FAIL — superseded edit 'B-offline-edit' not found in recovery log $REC"
  exit 1
fi
