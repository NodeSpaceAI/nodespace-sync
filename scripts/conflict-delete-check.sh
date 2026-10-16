#!/usr/bin/env bash
# Delete-vs-concurrent-edit conflict — deterministic repro.
#
# Bug: under rapid/concurrent two-window editing a node DELETE can be dropped and
# the node survives on the peer. The push-side delete is already delete-wins
# (handle_node_delete, no OCC), so the failure is on the APPLY/echo side: when the
# peer has a CONCURRENT newer local edit to the same node, A's delete is not
# reflected on B — B's newer edit re-pushes / out-lives the delete, so the node
# is resurrected (and shunted nowhere — it just stays).
#
# Scenario (mirrors conflict-offline-check.sh, but A DELETES instead of edits):
#   1. A creates a shared node N → B receives it.
#   2. B goes OFFLINE and edits N (direct sqlite write, version 2, NEWER ts) —
#      the concurrent edit that races the delete.
#   3. A DELETES N online → the cloud row is hard-deleted (delete-wins push).
#   4. B reconnects. Catch-up replay is upsert-only (it never carries the delete),
#      and B's newer local edit is never superseded → N stays on B.
#
# A delete is intentional and should win: after the fix (delete-vs-edit
# resolution — tombstone / delete-wins on apply) N must be GONE on B. This script
# asserts that CORRECT post-fix behavior, so it currently FAILS — it is the red
# regression test, pending the delete-semantics decision.
#
#   bash scripts/conflict-delete-check.sh
set -uo pipefail

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
SYNC=$(cd "$SCRIPT_DIR/.." && pwd)
ENV_FILE="${NS_ENV_FILE:-$SYNC/../.env}"
. "$SCRIPT_DIR/lib/dev-ref.sh"; ns_dev_ref || exit 1   # REF/URL from NS_SUPABASE_REF (non-production only)
SCHEMA=tenant_demo; COLL=c0000000-0000-0000-0000-000000000001   # the retired default id: no collection row exists any more; as a binding it means "unfiled", so new nodes are pushed with no collectionBIN="$SYNC/target/debug/nodespaced"
DB_A=/tmp/cd-a/db; DB_B=/tmp/cd-b/db
SOCK_A=/tmp/ns-cd-a.sock; SOCK_B=/tmp/ns-cd-b.sock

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

( cd "$SYNC" && cargo build -q -p nodespaced-sync --bin nodespaced --example conflict_offline_probe ) || exit 1

rm -rf /tmp/cd-a /tmp/cd-b "$SOCK_A" "$SOCK_B" \
       "$HOME/.nodespace/sync-state-cd-a.json" "$HOME/.nodespace/sync-state-cd-b.json" \
       "$HOME/.nodespace/conflict-journal-cd-a.jsonl" "$HOME/.nodespace/conflict-journal-cd-b.jsonl"
export NODESPACED_SYNC_SUPABASE_URL="$URL" NODESPACED_SYNC_ANON_KEY="$ANON" \
       NODESPACED_SYNC_SCHEMA="$SCHEMA" NODESPACED_SYNC_COLLECTION="$COLL" \
       NODESPACED_SYNC_ACCESS_TOKEN="$JWT" RUST_LOG="warn"

start_a() { NODESPACED_SOCKET="$SOCK_A" NODESPACED_DB_PATH="$DB_A" "$BIN" --user-id cd-a --auto-signin >/tmp/cd-a.log 2>&1 & echo $!; }
start_b() { NODESPACED_SOCKET="$SOCK_B" NODESPACED_DB_PATH="$DB_B" "$BIN" --user-id cd-b --auto-signin >/tmp/cd-b.log 2>&1 & echo $!; }
probe()   { ( cd "$SYNC" && cargo run -q -p nodespaced-sync --example conflict_offline_probe ); }

PA=$(start_a); PB=$(start_b)
cleanup() { kill "$PA" "$PB" 2>/dev/null; }
trap cleanup EXIT
echo "✓ launched A($PA) B($PB); waiting 12s for bind + sign-in…"
sleep 12

# 1. Create the shared node on A under a unique future date.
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

# 4. B's OFFLINE concurrent edit: same version as the cloud, NEWER timestamp, so
#    B's copy "wins" LWW against anything older. Direct sqlite while B is down.
sqlite3 "$DB_B" "UPDATE node SET content='B-concurrent-edit', version=2, modified_at='2099-01-01T00:00:00+00:00' WHERE id='$ID';"
echo "✓ B concurrent-edited its local copy (version 2, far-future timestamp)"

# 5. A DELETES the node online → cloud row hard-deleted (delete-wins push).
NS_SOCK="$SOCK_A" NS_OP=delete NS_NODE_ID="$ID" probe >/dev/null
echo "✓ A deleted the node online; letting the delete push…"
sleep 4

# 6. B reconnects.
PB=$(start_b)
echo "✓ B back online ($PB); waiting 45s for reconnect replay + apply…"
sleep 45

# 7. A delete is intentional → it must win. Assert N is GONE on B.
B_CONTENT=$(NS_SOCK="$SOCK_B" NS_OP=read NS_NODE_ID="$ID" NS_DATE="$DATE" probe | sed -n 's/^CONTENT=//p')
echo "════════════ DELETE vs CONCURRENT EDIT (node $ID) ════════════"
echo "B local content after reconnect: ${B_CONTENT:-<gone>}"
echo "═════════════════════════════════════════════════════════════"
if [ -n "$B_CONTENT" ]; then
  echo "❌ BUG REPRODUCED — A's delete was dropped; node survives on B as '${B_CONTENT}'."
  echo "   Expected (post delete-vs-edit fix): the node is removed on B (delete wins)."
  exit 1
fi
echo "✅ PASS — A's delete won; node removed on B (delete-vs-edit resolved)."
