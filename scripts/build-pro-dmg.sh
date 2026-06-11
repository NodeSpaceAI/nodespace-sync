#!/usr/bin/env bash
# ──────────────────────────────────────────────────────────────────────────────
# Build a SHAREABLE NodeSpace **Pro** .dmg (#156) — an installable bundle a
# teammate can run on another Mac without a toolchain, for thorough multi-device
# testing of team sync.
#
# What it does:
#   1. Builds the Pro sync daemon `nodespaced-pro` (release) and drops it into the
#      app's sidecar dir as `binaries/nodespaced-pro-<target-triple>`.
#   2. Bakes the Supabase cloud config into the app via NODESPACE_PRO_* env vars
#      (the anon key is the project's PUBLISHABLE key — safe to ship) and runs
#      `tauri build` with the Pro config override, so the app installs + launches
#      `nodespaced-pro` (not the community `nodespaced`) pointed at pro.nodespace.ai.
#   3. Prints the resulting .dmg path + the Gatekeeper note.
#
# Prereqs: repo at ~/nodespace/{sync,core} (or set NODESPACE_ROOT), ~/nodespace/.env
# with SUPABASE_ACCESS_TOKEN (to read the publishable anon key), Rust + bun.
#
# Usage:  bash scripts/build-pro-dmg.sh
# Requires the core change from #156 (tauri.pro.conf.json + daemon_setup Pro path).
# ──────────────────────────────────────────────────────────────────────────────
set -uo pipefail

ROOT="${NODESPACE_ROOT:-$HOME/nodespace}"
SYNC="$ROOT/sync"
CORE="$ROOT/core"
APP="$CORE/packages/desktop-app"

# Tenant/cloud config (matches scripts/device-sync.sh).
REF="vorydxpabgkmikbhwdse"
PRO_SUPABASE_URL="https://$REF.supabase.co"
PRO_SCHEMA="tenant_demo"
PRO_COLLECTION="c0000000-0000-0000-0000-000000000001"

TRIPLE="$(rustc -vV | sed -n 's/host: //p')"
[ -n "$TRIPLE" ] || { echo "could not determine target triple from rustc"; exit 1; }
echo "▶ target triple: $TRIPLE"

# ── 1. Anon key (publishable) ──────────────────────────────────────────────────
[ -f "$ROOT/.env" ] || { echo "missing $ROOT/.env (needs SUPABASE_ACCESS_TOKEN)"; exit 1; }
set -a; . "$ROOT/.env"; set +a
[ -n "${SUPABASE_ACCESS_TOKEN:-}" ] || { echo "SUPABASE_ACCESS_TOKEN not in $ROOT/.env"; exit 1; }
PRO_ANON_KEY="$(curl -s "https://api.supabase.com/v1/projects/$REF/api-keys?reveal=true" \
  -H "Authorization: Bearer $SUPABASE_ACCESS_TOKEN" \
  | python3 -c "import sys,json;print(next((k['api_key'] for k in json.load(sys.stdin) if k['name']=='anon'),''))" 2>/dev/null)"
[ -n "$PRO_ANON_KEY" ] || { echo "failed to fetch the publishable anon key"; exit 1; }
echo "✓ fetched publishable anon key"

# ── 2. Build the Pro daemon + stage it as a sidecar ────────────────────────────
echo "▶ building nodespaced-pro (release)…"
( cd "$SYNC" && cargo build --release -p nodespaced-pro --bin nodespaced-pro ) || exit 1
SIDE_DIR="$APP/src-tauri/binaries"
mkdir -p "$SIDE_DIR"
cp -f "$SYNC/target/release/nodespaced-pro" "$SIDE_DIR/nodespaced-pro-$TRIPLE"
chmod +x "$SIDE_DIR/nodespaced-pro-$TRIPLE"
echo "✓ staged $SIDE_DIR/nodespaced-pro-$TRIPLE"

# ── 3. Build the app (Pro edition) ─────────────────────────────────────────────
echo "▶ bun install (core)…"
( cd "$CORE" && bun install ) || exit 1
echo "▶ tauri build (Pro edition — config + baked NODESPACE_PRO_*)…"
# The final bundle_dmg.sh step can exit non-zero (harmless — only the optional
# .dmg styling); we verify the artifacts below rather than abort.
( cd "$APP" \
    && NODESPACE_PRO_SUPABASE_URL="$PRO_SUPABASE_URL" \
       NODESPACE_PRO_ANON_KEY="$PRO_ANON_KEY" \
       NODESPACE_PRO_SCHEMA="$PRO_SCHEMA" \
       NODESPACE_PRO_COLLECTION="$PRO_COLLECTION" \
       bunx tauri build --config src-tauri/tauri.pro.conf.json ) || true

# ── 4. Report ──────────────────────────────────────────────────────────────────
BUNDLE="$APP/src-tauri/target/release/bundle"
APP_OUT="$BUNDLE/macos/NodeSpace.app"
DMG_OUT="$(ls -t "$BUNDLE"/dmg/*.dmg 2>/dev/null | head -1)"
echo ""
echo "────────────────────────────────────────────────────────────────────────────────"
if [ -d "$APP_OUT" ]; then echo "✓ app : $APP_OUT"; else echo "✗ app NOT built ($APP_OUT)"; exit 1; fi
if [ -n "$DMG_OUT" ]; then echo "✓ dmg : $DMG_OUT"; else echo "… no .dmg (the .app above is still shareable)"; fi
cat <<EOF

Share the .dmg (or zip the .app). It is UNSIGNED, so on the receiving Mac, once,
before first launch:

    xattr -dr com.apple.quarantine "/Applications/NodeSpace.app"

then open normally. (For friction-free distribution, sign + notarize with an Apple
Developer ID — see #156.) Sign in via the pill as usual; the app launches the
bundled nodespaced-pro pointed at $PRO_SUPABASE_URL / $PRO_SCHEMA, and the session
persists across restarts (#154).
────────────────────────────────────────────────────────────────────────────────
EOF
