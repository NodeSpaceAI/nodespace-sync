#!/usr/bin/env bash
# ──────────────────────────────────────────────────────────────────────────────
# Build a SHAREABLE NodeSpace **Pro** .dmg (#156) — an installable bundle a
# teammate can run on another Mac without a toolchain, for thorough multi-device
# testing of team sync.
#
# This builds for the HOST architecture (e.g. arm64 on an Apple-Silicon Mac → runs
# on Apple-Silicon test devices). A single UNIVERSAL build that also runs natively
# on Intel needs the daemons (which link llama.cpp) cross-compiled for x86_64 — a
# non-trivial toolchain task tracked separately in #159.
#
# What it does:
#   1. Builds the Pro sync daemon `nodespaced-pro` (release) and stages it as the
#      app's sidecar `binaries/nodespaced-pro-<host-triple>` (the community
#      `nodespaced`/`nodespace` sidecars are already present for this arch).
#   2. Bakes the Supabase cloud config into the app via NODESPACE_PRO_* env vars
#      (the anon key is the project's PUBLISHABLE key — safe to ship) and runs
#      `tauri build` with the Pro config override, so the app installs + launches
#      `nodespaced-pro` (not the community `nodespaced`) pointed at pro.nodespace.ai.
#   3. Prints the resulting .dmg path + the Gatekeeper note.
#
# Prereqs: repo at ~/nodespace/{sync,core} (or set NODESPACE_ROOT), ~/nodespace/.env
# with SUPABASE_ACCESS_TOKEN (to read the publishable anon key), Rust + bun. Requires
# the core change from #156 (tauri.pro.conf.json + daemon_setup Pro path).
#
# Usage:  bash scripts/build-pro-dmg.sh
# ──────────────────────────────────────────────────────────────────────────────
set -uo pipefail

ROOT="${NODESPACE_ROOT:-$HOME/nodespace}"
SYNC="$ROOT/sync"
CORE="$ROOT/core"
APP="$CORE/packages/desktop-app"
SIDE_DIR="$APP/src-tauri/binaries"

# Tenant/cloud config (matches scripts/device-sync.sh).
REF="vorydxpabgkmikbhwdse"
PRO_SUPABASE_URL="https://$REF.supabase.co"
PRO_SCHEMA="tenant_demo"
PRO_COLLECTION="c0000000-0000-0000-0000-000000000001"

TRIPLE="$(rustc -vV | sed -n 's/host: //p')"
[ -n "$TRIPLE" ] || { echo "could not determine target triple from rustc"; exit 1; }
echo "▶ host triple: $TRIPLE"

# ── Anon key (publishable) — read only the token we need from .env ─────────────
[ -f "$ROOT/.env" ] || { echo "missing $ROOT/.env (needs SUPABASE_ACCESS_TOKEN)"; exit 1; }
SUPABASE_ACCESS_TOKEN="$(grep -E '^SUPABASE_ACCESS_TOKEN=' "$ROOT/.env" | head -1 | cut -d= -f2-)"
[ -n "${SUPABASE_ACCESS_TOKEN:-}" ] || { echo "SUPABASE_ACCESS_TOKEN not in $ROOT/.env"; exit 1; }
PRO_ANON_KEY="$(curl -s "https://api.supabase.com/v1/projects/$REF/api-keys?reveal=true" \
  -H "Authorization: Bearer $SUPABASE_ACCESS_TOKEN" \
  | python3 -c "import sys,json;print(next((k['api_key'] for k in json.load(sys.stdin) if k['name']=='anon'),''))" 2>/dev/null)"
[ -n "$PRO_ANON_KEY" ] || { echo "failed to fetch the publishable anon key"; exit 1; }
echo "✓ fetched publishable anon key"

# ── 1. Build the Pro daemon + stage it as a sidecar for this arch ──────────────
echo "▶ building nodespaced-pro (release)…"
( cd "$SYNC" && cargo build --release -p nodespaced-pro --bin nodespaced-pro ) || exit 1
mkdir -p "$SIDE_DIR"
cp -f "$SYNC/target/release/nodespaced-pro" "$SIDE_DIR/nodespaced-pro-$TRIPLE"
chmod +x "$SIDE_DIR/nodespaced-pro-$TRIPLE"
echo "✓ staged $SIDE_DIR/nodespaced-pro-$TRIPLE"
# The community nodespaced/nodespace sidecars must exist for this arch (they ship
# prebuilt for arm64). Fail clearly if they're missing/empty (e.g. on an Intel host
# where the committed x86_64 stubs are 0-byte — that's the #159 universal work).
for s in nodespaced nodespace; do
  f="$SIDE_DIR/$s-$TRIPLE"
  [ -s "$f" ] || { echo "missing/empty sidecar $f — build it for $TRIPLE first (see #159)"; exit 1; }
done

# ── 2. Build the app (Pro edition) ─────────────────────────────────────────────
echo "▶ bun install (core)…"
( cd "$CORE" && bun install ) || exit 1
echo "▶ tauri build (Pro edition — config + baked NODESPACE_PRO_*)…"
BUILD_START="$(date +%s)"
# The final bundle_dmg.sh step can exit non-zero (harmless styling); we verify the
# artifacts below rather than abort.
( cd "$APP" \
    && NODESPACE_PRO_SUPABASE_URL="$PRO_SUPABASE_URL" \
       NODESPACE_PRO_ANON_KEY="$PRO_ANON_KEY" \
       NODESPACE_PRO_SCHEMA="$PRO_SCHEMA" \
       NODESPACE_PRO_COLLECTION="$PRO_COLLECTION" \
       bunx tauri build --config src-tauri/tauri.pro.conf.json ) || true

# ── 3. Report ──────────────────────────────────────────────────────────────────
BUNDLE="$APP/src-tauri/target/release/bundle"
APP_OUT="$BUNDLE/macos/NodeSpace.app"
# Only a .dmg produced by THIS run (newer than build start) — never a stale one.
DMG_OUT="$(find "$BUNDLE/dmg" -name '*.dmg' -newermt "@$BUILD_START" 2>/dev/null | head -1)"
echo ""
echo "────────────────────────────────────────────────────────────────────────────────"
if [ -d "$APP_OUT" ]; then echo "✓ app : $APP_OUT"; else echo "✗ app NOT built ($APP_OUT)"; exit 1; fi
[ -n "$DMG_OUT" ] && echo "✓ dmg : $DMG_OUT" || echo "… no fresh .dmg (the .app above is still shareable)"
cat <<EOF

Built for $TRIPLE. Share the .dmg (or zip the .app) with same-arch Macs. UNSIGNED,
so on the receiving Mac, once, before first launch:

    xattr -dr com.apple.quarantine "/Applications/NodeSpace.app"

then open normally. (Friction-free distribution → Apple Developer ID sign+notarize,
#156; native Intel + universal build → #159.) Sign in via the pill; the app launches
the bundled nodespaced-pro pointed at $PRO_SUPABASE_URL / $PRO_SCHEMA, and the session
persists across restarts (#154).
────────────────────────────────────────────────────────────────────────────────
EOF
