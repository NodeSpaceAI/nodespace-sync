#!/usr/bin/env bash
# ──────────────────────────────────────────────────────────────────────────────
# NodeSpace Sync — single-device launcher for a REAL two-device sync test.
#
# Run this on EACH device (both with the repo + .env set up — see Prereqs). Each
# device brings up its OWN daemon + desktop app, all pointed at the SAME Supabase
# tenant. Sign in to the SAME Supabase account on both devices (via the app's sync
# pill) → your nodes sync across the two devices through the cloud. Run them at the
# same time or hours apart — the reconnect replay catches up.
#
# REAL auth path (no fake JWT injection): the app's sign-in pill → daemon
# InitiateOAuth → the browser on the Worker host from NODESPACED_SYNC_HOST
# (sync.nodespace.ai) → the person signs in with Google and picks the workspace in
# the browser → /token → JWT + refresh → daemon binds that workspace → sync.
# There is no password sign-in.
#
# HOW THIS DIFFERS FROM scripts/two-window-demo.sh:
#   - two-window-demo.sh fakes auth: mints a JWT via the admin API + --auto-signin
#     (a dev shortcut, two windows on ONE machine).
#   - THIS runs ONE daemon + ONE app per device and uses the REAL pill → Worker
#     auth, so it exercises the production sign-in path across TWO devices.
#
# No local Worker needed: the app talks to the deployed sync.nodespace.ai
# directly (the old per-device `wrangler dev` step is gone).
#
# ── Logs (for debugging a broken run later) ────────────────────────────────────
#   Everything lands in a DURABLE, timestamped per-run dir:
#       ~/nodespace/logs/device-sync/<device>/<YYYYmmdd-HHMMSS>/
#         ├── manifest.txt   device, config, git commits, binary versions, status
#         ├── daemon.log      nodespaced (RUST_LOG, default info)
#         ├── app.log         the desktop app (gRPC connect, sign-in, sync)
#         └── run.log         this script's own output + checkpoints
#   `…/<device>/latest` symlinks the newest run. For deeper traces:
#   `RUST_LOG=debug bash scripts/device-sync.sh`. To share for debugging:
#   `tar -czf device-logs.tgz -C ~/nodespace/logs/device-sync <device>/latest/`.
#
# ── Prereqs on each device ─────────────────────────────────────────────────────
#   1. Repo checked out at ~/nodespace/sync
#      (adjust ROOT/NODESPACE_ROOT below if yours differs).
#   2. ~/nodespace/.env present with SUPABASE_ACCESS_TOKEN (used to read the
#      publishable anon key for the daemon's Supabase data access).
#   3. Toolchain: Rust (cargo) + bun. The Sync app bundle (nodespace-sync-app, built by
#      scripts/build-sync-app.sh; this script builds it if missing; rebuild with
#      REBUILD_APP=1 after a change, PROFILE=release for a release bundle). The
#      build needs the pinned core clone at <sync>/.core (see the header of
#      scripts/build-sync-app.sh).
#   4. A Supabase account to sign into on both devices (same account = shared notes).
#
#   Usage:  bash scripts/device-sync.sh
# ──────────────────────────────────────────────────────────────────────────────
set -uo pipefail

# ── Config ─────────────────────────────────────────────────────────────────────
ROOT="${NODESPACE_ROOT:-$HOME/nodespace}"
SYNC="$ROOT/sync"
CORE="$SYNC/.core"   # the pinned core checkout build-sync-app.sh uses

REF="vorydxpabgkmikbhwdse"
SUPABASE_URL="https://$REF.supabase.co"
SCHEMA="tenant_demo"
COLLECTION="c0000000-0000-0000-0000-000000000001"   # the retired default id: no collection row exists any more; as a binding it means "unfiled", so new nodes are pushed with no collection

DAEMON="$SYNC/target/debug/nodespaced"
# The Sync app (the one with the sign-in pill), built by scripts/build-sync-app.sh into this repo's target/.
PROFILE="${PROFILE:-debug}"
APP_BIN="$SYNC/target/$PROFILE/bundle/macos/NodeSpace.app/Contents/MacOS/nodespace-sync-app"

# Device-unique identity so two devices (or this + the demo) never collide.
DEVICE="$(hostname -s 2>/dev/null || hostname)"
USER_ID="device-$DEVICE"
SOCK="/tmp/ns-$USER_ID.sock"
DB="/tmp/ns-$USER_ID/db"
APP_DB="$HOME/.nodespace/database/$USER_ID"

# ── Durable per-run log dir ────────────────────────────────────────────────────
RUN_TS="$(date +%Y%m%d-%H%M%S)"
LOGDIR="$ROOT/logs/device-sync/$DEVICE/$RUN_TS"
mkdir -p "$LOGDIR"
ln -sfn "$LOGDIR" "$ROOT/logs/device-sync/$DEVICE/latest" 2>/dev/null || true
DLOG="$LOGDIR/daemon.log"
ALOG="$LOGDIR/app.log"
MANIFEST="$LOGDIR/manifest.txt"
RUNLOG="$LOGDIR/run.log"
# Mirror this script's own stdout/stderr into run.log for later debugging.
exec > >(tee -a "$RUNLOG") 2>&1
echo "▶ device-sync run $RUN_TS on device '$DEVICE' — logs: $LOGDIR"

# ── Anon key (publishable; the daemon's Supabase data apikey) ──────────────────
[ -f "$ROOT/.env" ] || { echo "missing $ROOT/.env (needs SUPABASE_ACCESS_TOKEN) — set NODESPACE_ROOT?"; exit 1; }
set -a; . "$ROOT/.env"; set +a
[ -n "${SUPABASE_ACCESS_TOKEN:-}" ] || { echo "SUPABASE_ACCESS_TOKEN not in $ROOT/.env"; exit 1; }
ANON_KEY="$(curl -s "https://api.supabase.com/v1/projects/$REF/api-keys?reveal=true" -H "Authorization: Bearer $SUPABASE_ACCESS_TOKEN" \
  | python3 -c "import sys,json;print(next((k['api_key'] for k in json.load(sys.stdin) if k['name']=='anon'),''))" 2>/dev/null)"
[ -n "$ANON_KEY" ] || { echo "failed to fetch the anon key via the Management API"; exit 1; }
echo "✓ fetched publishable anon key"

# ── Build (daemon always — incremental; app only when missing or REBUILD_APP=1) ─
echo "▶ building daemon (cargo build -p nodespaced-sync)…"
( cd "$SYNC" && cargo build -p nodespaced-sync --bin nodespaced ) || exit 1
if [ ! -x "$APP_BIN" ] || [ "${REBUILD_APP:-0}" = "1" ]; then
  echo "▶ building the Sync app ($PROFILE, scripts/build-sync-app.sh) — this takes a while…"
  ( cd "$SYNC" && PROFILE="$PROFILE" bash scripts/build-sync-app.sh ) || exit 1
  [ -x "$APP_BIN" ] || { echo "app build failed (no $APP_BIN)"; exit 1; }
fi

# ── Write the run manifest (what's running — for debugging later) ──────────────
RUST_LOG_LEVEL="${RUST_LOG:-info}"
{
  echo "run            : $RUN_TS"
  echo "device         : $DEVICE"
  echo "user_id        : $USER_ID"
  echo "socket         : $SOCK"
  echo "daemon_db      : $DB"
  echo "app_db         : $APP_DB"
  echo "supabase_url   : $SUPABASE_URL"
  echo "schema         : $SCHEMA"
  echo "collection     : $COLLECTION"
  echo "auth_worker    : https://sync.nodespace.ai (app default)"
  echo "RUST_LOG       : $RUST_LOG_LEVEL"
  echo "sync_commit    : $(git -C "$SYNC" rev-parse --short HEAD 2>/dev/null)  ($(git -C "$SYNC" rev-parse --abbrev-ref HEAD 2>/dev/null))"
  echo "core_commit    : $(git -C "$CORE" rev-parse --short HEAD 2>/dev/null)  ($(git -C "$CORE" rev-parse --abbrev-ref HEAD 2>/dev/null))"
  echo "daemon_bin     : $DAEMON  (mtime $(stat -f '%Sm' "$DAEMON" 2>/dev/null || stat -c '%y' "$DAEMON" 2>/dev/null))"
  echo "app_bin        : $APP_BIN  (mtime $(stat -f '%Sm' "$APP_BIN" 2>/dev/null || stat -c '%y' "$APP_BIN" 2>/dev/null))"
  echo "worker_healthz : $(curl -s -o /dev/null -w '%{http_code}' --max-time 8 https://sync.nodespace.ai/healthz 2>/dev/null)"
} > "$MANIFEST"
echo "✓ wrote manifest: $MANIFEST"

# ── Clean this device's previous run (NOT the demo's paths) ────────────────────
# Recursive delete only of a directory this script owns: a real directory (not a
# symlink) owned by the current user, named exactly the expected name ($USER_ID or
# ns-$USER_ID), and directly under an allowed parent (the daemon's /tmp scratch root
# or the per-user app database directory). Anything else is refused, never deleted,
# so an unexpected HOME or USER_ID, or another user's directory under the shared /tmp,
# cannot widen it.
safe_rm_scratch() { # $1 = directory, $2 = its exact expected name, $3.. = allowed parent directories
  local target="$1" expected="$2"; shift 2
  local name parent
  name="$(basename "$target")"
  parent="$(cd "$(dirname "$target")" 2>/dev/null && pwd -P)" || return 0   # parent missing: nothing to delete
  [ -e "$target" ] || [ -L "$target" ] || return 0
  if [ -L "$target" ]; then echo "✗ refusing to delete symlink: $target" >&2; return 1; fi
  [ "$name" = "$expected" ] || { echo "✗ refusing to delete $target: not the expected name $expected" >&2; return 1; }
  [ -d "$target" ] || { echo "✗ refusing to delete $target: not a directory" >&2; return 1; }
  [ -O "$target" ] || { echo "✗ refusing to delete $target: not owned by the current user" >&2; return 1; }
  local ok="" allowed
  for allowed in "$@"; do
    allowed="$(cd "$allowed" 2>/dev/null && pwd -P)" || continue
    [ "$parent" = "$allowed" ] && ok=1
  done
  [ -n "$ok" ] || { echo "✗ refusing to delete $target: parent is not an allowed scratch directory" >&2; return 1; }
  rm -rf -- "$target"
}
pkill -f "nodespaced --user-id $USER_ID" 2>/dev/null
safe_rm_scratch "/tmp/ns-$USER_ID" "ns-$USER_ID" /tmp || exit 1
rm -f "$SOCK"
# Fresh local app+daemon state so the device re-pulls cleanly from cloud (avoids
# an empty DB booting with a stale sync cursor — the two-window-demo wipe fix).
safe_rm_scratch "$APP_DB" "$USER_ID" "$HOME/.nodespace/database" || exit 1
rm -f "$HOME/.nodespace/sync-state-$USER_ID.json"
# By default also drop the persisted Sync session for a clean run. Set
# KEEP_SESSION=1 to preserve it and exercise the resume-without-re-login path
# across runs (the daemon refreshes the saved token at boot — no pill).
if [ "${KEEP_SESSION:-0}" = "1" ]; then
  echo "  KEEP_SESSION=1 — preserving persisted Sync session (resume path)"
else
  rm -f "$HOME/.nodespace/session-$USER_ID.json"
fi

# ── 1. Daemon — Supabase config, NO --auto-signin (waits for the real pill PKCE) ─
echo "▶ starting daemon ($USER_ID)…"
NODESPACED_SOCKET="$SOCK" NODESPACED_DB_PATH="$DB" \
NODESPACED_SYNC_SUPABASE_URL="$SUPABASE_URL" NODESPACED_SYNC_ANON_KEY="$ANON_KEY" \
NODESPACED_SYNC_HOST="${SYNC_HOST:-sync.nodespace.ai}" \
NODESPACED_SYNC_SCHEMA="$SCHEMA" NODESPACED_SYNC_COLLECTION="$COLLECTION" \
RUST_LOG="$RUST_LOG_LEVEL" \
  "$DAEMON" --user-id "$USER_ID" >"$DLOG" 2>&1 &
PID_D=$!
sleep 3
echo "  daemon up on $SOCK (log: $DLOG)"

# ── 2. Desktop app, pointed at this device's daemon ────────────────────────────
echo "▶ starting NodeSpace Sync app…"
NODESPACED_SOCKET="$SOCK" \
  "$APP_BIN" >"$ALOG" 2>&1 &
PID_A=$!

cat <<EOF

────────────────────────────────────────────────────────────────────────────────
NodeSpace Sync is up on this device ($DEVICE).

  NEXT — sign in (do the SAME on the other device, SAME Supabase account):
    1. In the app, click the sync pill / "Sign in".
    2. A browser opens to https://sync.nodespace.ai/authorize (the Worker host).
    3. Sign in with Google and pick the workspace. Both devices MUST use the
       same account and workspace to share the same notes.
    4. The daemon stores the JWT and sync starts. Type a node — it appears on the
       other device (through Supabase).

  NOTE: each install seeds its own local PersonNode, so only the FIRST device to
  sign in binds it (auth_identities); the second logs a benign cross-device-seed
  conflict and rides the JWT + open-collection access. Sync still works fully.

  Logs (durable, this run):  $LOGDIR
    manifest.txt · daemon.log · app.log · run.log
  Share for debugging:  tar -czf device-logs.tgz -C "$ROOT/logs/device-sync" "$DEVICE/$RUN_TS"
  Stop:  Ctrl-C (kills daemon + app for this device)
────────────────────────────────────────────────────────────────────────────────
EOF

trap 'echo "stopped at $(date +%H:%M:%S)" >> "$MANIFEST"; kill $PID_A $PID_D 2>/dev/null' INT TERM
wait $PID_A
echo "app exited at $(date +%H:%M:%S)" >> "$MANIFEST"
kill $PID_D 2>/dev/null
