#!/usr/bin/env bash
# ──────────────────────────────────────────────────────────────────────────────
# Headless check for the Sync admin/collaboration flow's daemon-driven state.
#
# The registry-driven Sync UI (ADR-053) resolves its collaboration surface
# from two DatabaseSettingsNode fields on the active database:
#   sync_enabled  → has the user opted this database into cloud sync
#   auth_status   → "local" / "connected"
# which drive the variant machine teaser → enable-prompt → sign-in → connected.
#
# No live Supabase / OAuth needed. Boots the real Sync daemon twice against fresh
# databases and asserts the states that drive the first two reachable variants:
#   1. Fresh install (no opt-in) seeds sync_enabled=false, auth_status=local
#      → the UI resolves the ENABLE-PROMPT variant. The daemon serves
#      CloudSyncService, so the frontend's Sync discovery probe succeeds.
#   2. Opting in (the --auto-signin dev/test consent path, which mirrors the
#      GUI consent modal's EnableSync) flips sync_enabled=true
#      → the UI resolves the SIGN-IN variant.
#
# The final CONNECTED variant needs a real Supabase OAuth round-trip (the daemon
# writes auth_status=connected once the session binds), so it is exercised by
# the live/device checklist, not here.
#
# Usage:  bash scripts/admin-flow-state-check.sh [path-to-nodespaced]
#         (defaults to target/debug/nodespaced)
# ──────────────────────────────────────────────────────────────────────────────
set -uo pipefail

SYNC="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${1:-$SYNC/target/debug/nodespaced}"
[ -x "$BIN" ] || { echo "✗ daemon binary not found/executable: $BIN (build it first: cargo build -p nodespaced-sync)"; exit 1; }
command -v sqlite3 >/dev/null || { echo "✗ sqlite3 not found on PATH"; exit 1; }

TMP="$(mktemp -d)" || exit 1
trap 'rm -rf "$TMP"' EXIT
# The daemon derives its registry (databases-<user>.toml), sync-state file and lock from
# HOME / NODESPACE_HOME, and this check must never write into the developer's real home.
mkdir -p "$TMP/home/.nodespace"
export HOME="$TMP/home"
export NODESPACE_HOME="$TMP/home/.nodespace"
DB="$TMP/db"
COLL="c0000000-0000-0000-0000-000000000001"   # the retired default id: no collection row exists any more; as a binding it means "unfiled", so new nodes are pushed with no collection
# Read a field of the sync settings node (the `sync-database-settings` bucket, ADR-083) from the
# daemon's local SQLite store.
settings_field() { # $1 = field name
  sqlite3 "$DB" \
    "SELECT COALESCE(json_extract(properties,'\$.\"sync-database-settings\".$1'), json_extract(properties,'\$.$1')) FROM node WHERE id='database-settings-singleton';" \
    2>/dev/null
}

# Boot the daemon until it logs the gRPC server (or dies), then stop it.
#   $1 = extra CLI args   $2 = log file
boot() {
  RUST_LOG=info \
    "$BIN" --db-path "$DB" --socket "$TMP/d$RANDOM.sock" --user-id afcheck \
    --schema tenant_public --collection "$COLL" \
    --supabase-url "http://127.0.0.1:9" --anon-key anon $1 > "$2" 2>&1 &
  local pid=$!
  local ok=""
  for _ in $(seq 1 200); do
    grep -q "gRPC: serving" "$2" 2>/dev/null && { ok=1; break; }
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.1
  done
  # Give the opt-in write (step 2) a beat to commit before we stop the daemon.
  sleep 0.6
  kill "$pid" 2>/dev/null
  wait "$pid" 2>/dev/null
  [ -n "$ok" ] || { echo "✗ daemon never started its gRPC server"; cat "$2"; exit 1; }
}

echo "▶ step 1 — fresh install, no opt-in (expect enable-prompt: sync_enabled=false, auth_status=local)"
boot "" "$TMP/step1.log"
grep -q "serving base community services + CloudSyncService" "$TMP/step1.log" \
  || { echo "✗ daemon did not advertise CloudSyncService (Sync discovery would fail)"; cat "$TMP/step1.log"; exit 1; }
[ "$(settings_field sync_enabled)" = "0" ] \
  || { echo "✗ fresh install did not seed sync_enabled=false (got: $(settings_field sync_enabled))"; exit 1; }
[ "$(settings_field auth_status)" = "local" ] \
  || { echo "✗ fresh install did not seed auth_status=local (got: $(settings_field auth_status))"; exit 1; }
echo "  ✓ serves CloudSyncService; seeds enable-prompt state (sync_enabled=false, auth_status=local)"

echo "▶ step 2 — opt in via the consent path (--auto-signin) (expect sign-in: sync_enabled=true)"
boot "--auto-signin" "$TMP/step2.log"
[ "$(settings_field sync_enabled)" = "1" ] \
  || { echo "✗ opting in did not flip sync_enabled=true (got: $(settings_field sync_enabled))"; cat "$TMP/step2.log"; exit 1; }
echo "  ✓ opt-in flips sync_enabled=true → UI advances to the sign-in variant"

echo "✓ PASS — admin flow: enable-prompt → (opt-in) → sign-in, driven by the real daemon"
