#!/usr/bin/env bash
# ──────────────────────────────────────────────────────────────────────────────
# NodeSpace Pro — single-device launcher for a REAL two-device sync test.
#
# Run this on EACH device (both with the repo + secrets set up, see Prereqs). Each
# device brings up its OWN local auth Worker + daemon + desktop app, all pointed at
# the SAME Supabase tenant. Sign in to the SAME Supabase account on both devices
# (via the app's sync pill) → your nodes sync across the two devices through the
# cloud. Run them at the same time or hours apart — the reconnect replay catches up.
#
# HOW THIS DIFFERS FROM scripts/two-window-demo.sh:
#   - two-window-demo.sh fakes auth: it mints a Supabase JWT via the admin API and
#     injects it with --auto-signin (a dev shortcut, no Worker).
#   - THIS script uses the REAL auth path: the app's sign-in pill → daemon
#     InitiateOAuth → local Worker (127.0.0.1:8787, the app's DEFAULT_WORKER_URL)
#     → Supabase Auth (password grant) → JWT + refresh → daemon → sync. It also
#     runs ONE daemon + ONE app per device (not two).
#
# DOES NOT TOUCH the two-window demo: separate user-id / socket / db paths, and the
# demo runs no Worker (port 8787 is free). Safe to run alongside it.
#
# ── Prereqs on each device ─────────────────────────────────────────────────────
#   1. Repo checked out with the sibling layout:
#        ~/nodespace/{sync,core,nodespace-cloud}
#      (adjust ROOT below if yours differs).
#   2. nodespace-cloud/cloud-worker/.dev.vars present, containing:
#        SUPABASE_ANON_KEY=<the project anon/publishable key>
#      (this is the Worker's local secret; it's gitignored, so copy it to device 2).
#   3. Toolchain: Rust (cargo), bun, and wrangler (`npx wrangler`).
#   4. Desktop app built (NodeSpace.app). This script builds it if missing.
#
# ✅ VERIFIED so far (against live tenant_demo, 2026-06-10): the sync transport,
#    the ADR-037 TEXT-id schema + open-by-default RLS, the PersonNode identity bind
#    (#125), and the restricted-collection enforcement (#126/#28/#30). The deployed
#    auth Worker is T13-validated. The one piece THIS harness exercises that the
#    headless smokes don't is the REAL AUTH PILL path: app sign-in → daemon
#    InitiateOAuth → local Worker → Supabase → JWT/refresh → sync. Treat the first
#    run as the test of that path; if sign-in stalls, check $WLOG + $DLOG.
#
# NOTE on two devices, ONE Supabase account: each install seeds its OWN local
#    PersonNode, so only the FIRST device to sign in binds it (auth_identities);
#    the second logs a benign "cross-device seed conflict" and does NOT bind. Sync
#    still works fully (it rides the JWT + open-collection access, not the person
#    binding). A shared single identity across devices is future work (#75).
#
#   Usage:  bash scripts/device-sync.sh
# ──────────────────────────────────────────────────────────────────────────────
set -uo pipefail

# ── Config ─────────────────────────────────────────────────────────────────────
ROOT="${NODESPACE_ROOT:-$HOME/nodespace}"
SYNC="$ROOT/sync"
CORE="$ROOT/core"
WORKER_DIR="$ROOT/nodespace-cloud/cloud-worker"

REF="vorydxpabgkmikbhwdse"
SUPABASE_URL="https://$REF.supabase.co"
SCHEMA="tenant_demo"
COLLECTION="c0000000-0000-0000-0000-000000000001"   # shared collection both devices join
WORKER_PORT="8787"                                   # MUST match the app's DEFAULT_WORKER_URL

DAEMON="$SYNC/target/debug/nodespaced-pro"
APP_BIN="$CORE/target/release/bundle/macos/NodeSpace.app/Contents/MacOS/nodespace-app"

# Device-unique identity so two devices (or this + the demo) never collide.
DEVICE="$(hostname -s 2>/dev/null || hostname)"
USER_ID="device-$DEVICE"
SOCK="/tmp/ns-$USER_ID.sock"
DB="/tmp/ns-$USER_ID/db"
APP_DB="$HOME/.nodespace/database/$USER_ID"
WLOG="/tmp/ns-$USER_ID-worker.log"
DLOG="/tmp/ns-$USER_ID-daemon.log"
ALOG="/tmp/ns-$USER_ID-app.log"

# ── Sanity checks ──────────────────────────────────────────────────────────────
[ -d "$WORKER_DIR" ] || { echo "missing cloud-worker dir: $WORKER_DIR (set NODESPACE_ROOT?)"; exit 1; }
[ -f "$WORKER_DIR/.dev.vars" ] || { echo "missing $WORKER_DIR/.dev.vars (needs SUPABASE_ANON_KEY) — copy it to this device"; exit 1; }

# The daemon needs the public anon key (Supabase data apikey). Reuse the Worker's
# .dev.vars so there's a single source on the device.
ANON_KEY="$(grep -E '^SUPABASE_ANON_KEY' "$WORKER_DIR/.dev.vars" | head -1 | cut -d= -f2- | tr -d '"' | tr -d "'" | xargs)"
[ -n "$ANON_KEY" ] || { echo "SUPABASE_ANON_KEY not found in $WORKER_DIR/.dev.vars"; exit 1; }

# ── Build ──────────────────────────────────────────────────────────────────────
# Daemon: ALWAYS rebuild (incremental cargo is fast) so the device picks up the
# latest core dep + sync fixes — the ADR-037 bind/auto-admin only work on a daemon
# built against core ≥ 0f5ce70. App: only when missing or REBUILD_APP=1 (tauri
# build is slow); rebuild it after a core change so the UI matches the daemon.
echo "▶ building daemon (cargo build -p nodespaced-pro)…"
( cd "$SYNC" && cargo build -p nodespaced-pro --bin nodespaced-pro ) || exit 1
if [ ! -x "$APP_BIN" ] || [ "${REBUILD_APP:-0}" = "1" ]; then
  echo "▶ building desktop app (bunx tauri build) — this takes a while…"
  # NB: the final bundle_dmg.sh step exits non-zero (harmless — only the optional
  # .dmg fails); the .app itself is complete, so don't abort on it — verify it.
  ( cd "$CORE/packages/desktop-app" && bunx tauri build ) || true
  [ -x "$APP_BIN" ] || { echo "app build failed (no $APP_BIN)"; exit 1; }
fi

# ── Clean this device's previous run (NOT the demo's paths) ────────────────────
pkill -f "nodespaced-pro --user-id $USER_ID" 2>/dev/null
# Scope the wrangler kill to THIS device's Worker port — an unscoped
# `pkill -f "wrangler dev"` would also kill unrelated Workers on the dev box.
pkill -f "wrangler dev --port $WORKER_PORT" 2>/dev/null
rm -rf "/tmp/ns-$USER_ID" "$SOCK" "$DLOG" "$ALOG" "$WLOG"
# Fresh local app+daemon state so the device re-pulls cleanly from cloud
# (mirrors the two-window-demo cursor-wipe fix; keeps the device from booting with
# an empty DB but a stale sync cursor).
rm -rf "$APP_DB" "$HOME/.nodespace/sync-state-$USER_ID.json"

# ── 1. Local auth Worker (wrangler dev on :8787, reads .dev.vars) ──────────────
echo "▶ starting local auth Worker (wrangler dev :$WORKER_PORT)…"
( cd "$WORKER_DIR" && npx wrangler dev --port "$WORKER_PORT" ) >"$WLOG" 2>&1 &
PID_W=$!
# Wait for the Worker to answer (its /authorize returns 400 on a bare GET).
for i in $(seq 1 30); do
  code="$(curl -s -o /dev/null -w '%{http_code}' --max-time 2 "http://127.0.0.1:$WORKER_PORT/authorize" 2>/dev/null)"
  [ "$code" = "400" ] || [ "$code" = "200" ] && break
  sleep 1
done
echo "  Worker up on http://127.0.0.1:$WORKER_PORT (log: $WLOG)"

# ── 2. Daemon — Supabase config, NO --auto-signin (waits for the real PKCE) ────
echo "▶ starting daemon ($USER_ID)…"
NODESPACED_SOCKET="$SOCK" NODESPACED_DB_PATH="$DB" \
NODESPACED_PRO_SUPABASE_URL="$SUPABASE_URL" NODESPACED_PRO_ANON_KEY="$ANON_KEY" \
NODESPACED_PRO_SCHEMA="$SCHEMA" NODESPACED_PRO_COLLECTION="$COLLECTION" \
RUST_LOG=info \
  "$DAEMON" --user-id "$USER_ID" >"$DLOG" 2>&1 &
PID_D=$!
sleep 3
echo "  daemon up on $SOCK (log: $DLOG)"

# ── 3. Desktop app, pointed at this device's daemon ────────────────────────────
echo "▶ starting NodeSpace app…"
NODESPACED_SOCKET="$SOCK" NODESPACE_DB_PATH="$APP_DB" \
  "$APP_BIN" >"$ALOG" 2>&1 &
PID_A=$!

cat <<EOF

────────────────────────────────────────────────────────────────────────────────
NodeSpace Pro is up on this device ($DEVICE).

  NEXT — sign in (do the SAME on the other device, SAME Supabase account):
    1. In the app, click the sync pill / "Sign in".
    2. A browser opens to the local Worker (http://127.0.0.1:$WORKER_PORT/authorize).
    3. Enter the Supabase account email + password. Both devices MUST use the
       same account to share the same notes.
    4. The daemon stores the JWT and sync starts. Type a node — it appears on the
       other device (through Supabase).

  Logs:  worker=$WLOG  daemon=$DLOG  app=$ALOG
  Stop:  Ctrl-C (kills worker + daemon + app for this device)
────────────────────────────────────────────────────────────────────────────────
EOF

trap 'kill $PID_A $PID_D $PID_W 2>/dev/null' INT TERM
wait $PID_A
kill $PID_D $PID_W 2>/dev/null
