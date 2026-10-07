#!/usr/bin/env bash
# ──────────────────────────────────────────────────────────────────────────────
# Headless check for the sync#297 per-install RESTRICTED landing collection.
#
# No live Supabase / OAuth needed. Boots the Sync daemon on fresh databases with
# NO --collection (the production default — the desktop launcher injects none) and
# asserts:
#   1. Each fresh install MINTS its OWN collection — never the legacy shared-OPEN
#      id c0000000-…-001 — so two installs cannot see each other by construction.
#   2. Two fresh installs mint DISTINCT collections.
#   3. An EXPLICIT --collection is bound verbatim (dev smokes, private tenants, and
#      the intentional shared-restricted workspace of sync#303 are never re-minted).
#
# Usage:  bash scripts/restricted-landing-check.sh [path-to-nodespaced-sync]
#         (defaults to target/debug/nodespaced-sync)
# ──────────────────────────────────────────────────────────────────────────────
set -uo pipefail

SYNC="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${1:-$SYNC/target/debug/nodespaced-sync}"
[ -x "$BIN" ] || { echo "✗ daemon binary not found/executable: $BIN (build it first: cargo build -p nodespaced-sync)"; exit 1; }

LEGACY="c0000000-0000-0000-0000-000000000001"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

# boot <db-path> <log-file> [extra daemon args…] — boot on a database, wait until
# it logs the resolved tenant, then stop it.
boot() {
  local db="$1" log="$2"; shift 2
  # A dummy https URL only satisfies the transit-scheme guard; without sign-in the
  # daemon never dials it, so no live Supabase is needed to reach the seed logic.
  # NO_COLOR keeps the log field-parseable (no ANSI around `collection=`).
  NO_COLOR=1 RUST_LOG=info "$BIN" --db-path "$db" --socket "$db.sock" --user-id check \
    --supabase-url https://localhost --schema tenant_public "$@" > "$log" 2>&1 &
  local pid=$!
  for _ in $(seq 1 150); do
    grep -q "effective cloud tenant" "$log" 2>/dev/null && break
    kill -0 "$pid" 2>/dev/null || break   # daemon died early
    sleep 0.1
  done
  kill "$pid" 2>/dev/null
  wait "$pid" 2>/dev/null
  grep -q "effective cloud tenant" "$log" \
    || { echo "✗ daemon never logged the effective tenant"; cat "$log"; exit 1; }
}

# Extract the resolved collection id from the effective-tenant log line.
coll_of() { grep "effective cloud tenant" "$1" | grep -oE 'collection=[^ ,]+' | head -1 | cut -d= -f2; }

echo "▶ boot A — fresh DB, NO --collection (expect: mint a per-install collection)"
boot "$TMP/a" "$TMP/a.log"
CA="$(coll_of "$TMP/a.log")"

echo "▶ boot B — fresh DB, NO --collection"
boot "$TMP/b" "$TMP/b.log"
CB="$(coll_of "$TMP/b.log")"

[ -n "$CA" ] && [ -n "$CB" ] \
  || { echo "✗ could not read the minted collection(s): A='$CA' B='$CB'"; exit 1; }
{ [ "$CA" != "$LEGACY" ] && [ "$CB" != "$LEGACY" ]; } \
  || { echo "✗ a fresh install still bound the legacy shared-OPEN collection (A=$CA B=$CB)"; exit 1; }
[ "$CA" != "$CB" ] \
  || { echo "✗ two fresh installs minted the SAME collection ($CA) — not isolated"; exit 1; }
echo "  ✓ two fresh installs minted DISTINCT non-legacy collections: A=$CA  B=$CB"

echo "▶ boot C — fresh DB, EXPLICIT --collection $LEGACY (expect: bound verbatim, no mint)"
boot "$TMP/c" "$TMP/c.log" --collection "$LEGACY"
CC="$(coll_of "$TMP/c.log")"
[ "$CC" = "$LEGACY" ] \
  || { echo "✗ an explicit --collection was not honored verbatim (got '$CC', expected $LEGACY)"; exit 1; }
echo "  ✓ explicit --collection honored verbatim ($CC) — dev smokes / sync#303 preserved"

echo "✓ PASS — sync#297: per-install restricted landing collection"
