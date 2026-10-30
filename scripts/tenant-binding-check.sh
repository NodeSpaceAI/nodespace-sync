#!/usr/bin/env bash
# ──────────────────────────────────────────────────────────────────────────────
# Headless check for ADR-053 per-database runtime tenant binding.
#
# No live Supabase / OAuth needed. Boots the Sync daemon twice against one local
# database and asserts:
#   1. First boot (unbound DB) SEEDS the binding from the --schema/--collection
#      CLI config and resolves that tenant.
#   2. Second boot with a DIFFERENT --schema does NOT re-seed and resolves the
#      PERSISTED binding (a bound tenant wins over the CLI tenant).
#
# Usage:  bash scripts/tenant-binding-check.sh [path-to-nodespaced]
#         (defaults to target/debug/nodespaced)
# ──────────────────────────────────────────────────────────────────────────────
set -uo pipefail

SYNC="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${1:-$SYNC/target/debug/nodespaced}"
[ -x "$BIN" ] || { echo "✗ daemon binary not found/executable: $BIN (build it first: cargo build -p nodespaced-sync)"; exit 1; }

TMP="$(mktemp -d)" || exit 1
trap 'rm -rf "$TMP"' EXIT
# Isolate the daemon from the real home: it resolves ~/.nodespace (the database registry, the
# sync-state file, the lock) from HOME / NODESPACE_HOME, and this check must never write there.
mkdir -p "$TMP/home/.nodespace"
export HOME="$TMP/home"
export NODESPACE_HOME="$TMP/home/.nodespace"
export NODESPACED_MODEL_PATH="$TMP/home/no-model.gguf"
DB="$TMP/db"
SOCK="$TMP/d.sock"
COLL="c0000000-0000-0000-0000-000000000001"   # the retired default id: no collection row exists any more; as a binding it means "unfiled", so new nodes are pushed with no collection
# Boot the daemon, wait until it logs the resolved tenant, then stop it.
#   $1 = schema to pass as --schema   $2 = log file
boot() {
  RUST_LOG=info "$BIN" --db-path "$DB" --socket "$SOCK" --user-id check \
    --schema "$1" --collection "$COLL" > "$2" 2>&1 &
  local pid=$!
  local ok=""
  for _ in $(seq 1 100); do
    grep -q "effective cloud tenant" "$2" 2>/dev/null && { ok=1; break; }
    kill -0 "$pid" 2>/dev/null || break   # daemon died early
    sleep 0.1
  done
  kill "$pid" 2>/dev/null
  wait "$pid" 2>/dev/null
  [ -n "$ok" ] || { echo "✗ daemon never logged the effective tenant"; cat "$2"; exit 1; }
}

echo "▶ boot 1 — unbound DB, --schema tenant_demo (expect: seed + resolve tenant_demo)"
boot tenant_demo "$TMP/boot1.log"
grep -q "seeded cloud tenant binding from CLI/env config" "$TMP/boot1.log" \
  || { echo "✗ boot 1 did not seed the binding"; cat "$TMP/boot1.log"; exit 1; }
grep "effective cloud tenant" "$TMP/boot1.log" | grep -q "tenant_demo" \
  || { echo "✗ boot 1 did not resolve tenant_demo"; cat "$TMP/boot1.log"; exit 1; }
echo "  ✓ seeded + resolved tenant_demo"

echo "▶ boot 2 — same DB, --schema tenant_bogus (expect: NO reseed + resolve tenant_demo)"
boot tenant_bogus "$TMP/boot2.log"
if grep -q "seeded cloud tenant binding" "$TMP/boot2.log"; then
  echo "✗ boot 2 re-seeded a database that was already bound"; cat "$TMP/boot2.log"; exit 1
fi
line="$(grep "effective cloud tenant" "$TMP/boot2.log")"
echo "$line" | grep -q "tenant_demo" \
  || { echo "✗ boot 2 did not resolve the persisted binding (tenant_demo)"; echo "$line"; exit 1; }
if echo "$line" | grep -q "tenant_bogus"; then
  echo "✗ boot 2 used the CLI tenant (tenant_bogus) instead of the persisted binding"; echo "$line"; exit 1
fi
echo "  ✓ persisted binding (tenant_demo) won over the CLI tenant (tenant_bogus)"

echo "✓ PASS — runtime tenant binding: seed-once + bound-tenant-wins"
