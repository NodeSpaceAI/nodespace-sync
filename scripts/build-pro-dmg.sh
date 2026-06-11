#!/usr/bin/env bash
# ──────────────────────────────────────────────────────────────────────────────
# Build a SHAREABLE, UNIVERSAL NodeSpace **Pro** .dmg (#156) — one installable
# bundle that runs natively on BOTH Apple Silicon (arm64) and Intel (x86_64) Macs,
# for thorough multi-device testing of team sync.
#
# What it does:
#   1. Builds every bundled daemon/CLI for BOTH arches and `lipo`s them into a
#      universal (fat) binary the app bundles:
#        - nodespaced-pro  (sync repo)      — the Pro sync daemon the app launches
#        - nodespaced      (core daemon)    } the community sidecars the bundle
#        - nodespace       (core CLI)       } still lists (CLI is used at setup)
#   2. Bakes the Supabase cloud config into the app via NODESPACE_PRO_* env vars
#      (the anon key is the project's PUBLISHABLE key — safe to ship) and runs
#      `tauri build --target universal-apple-darwin` with the Pro config override,
#      so the app installs + launches nodespaced-pro pointed at pro.nodespace.ai.
#   3. Prints the resulting universal .dmg path + the Gatekeeper note.
#
# Prereqs: repo at ~/nodespace/{sync,core} (or set NODESPACE_ROOT), ~/nodespace/.env
# with SUPABASE_ACCESS_TOKEN (to read the publishable anon key), Rust + bun, and
# `lipo` (ships with Xcode CLT). Requires the core change from #156
# (tauri.pro.conf.json + daemon_setup Pro path).
#
# NOTE: the x86_64 leg cross-compiles the daemon (which links llama.cpp) for Intel
# from an Apple-Silicon host. That needs the x86_64 Rust target (added below) and a
# working x86_64 C/C++ toolchain (Xcode CLT provides it). If the Intel build of a
# daemon fails, the error is surfaced — fix the toolchain, or build per-arch on
# each machine and `lipo` later.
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

ARCHS=(aarch64-apple-darwin x86_64-apple-darwin)
command -v lipo >/dev/null || { echo "lipo not found (install Xcode Command Line Tools)"; exit 1; }

# ── Anon key (publishable) — read only the token we need from .env ─────────────
[ -f "$ROOT/.env" ] || { echo "missing $ROOT/.env (needs SUPABASE_ACCESS_TOKEN)"; exit 1; }
SUPABASE_ACCESS_TOKEN="$(grep -E '^SUPABASE_ACCESS_TOKEN=' "$ROOT/.env" | head -1 | cut -d= -f2-)"
[ -n "${SUPABASE_ACCESS_TOKEN:-}" ] || { echo "SUPABASE_ACCESS_TOKEN not in $ROOT/.env"; exit 1; }
PRO_ANON_KEY="$(curl -s "https://api.supabase.com/v1/projects/$REF/api-keys?reveal=true" \
  -H "Authorization: Bearer $SUPABASE_ACCESS_TOKEN" \
  | python3 -c "import sys,json;print(next((k['api_key'] for k in json.load(sys.stdin) if k['name']=='anon'),''))" 2>/dev/null)"
[ -n "$PRO_ANON_KEY" ] || { echo "failed to fetch the publishable anon key"; exit 1; }
echo "✓ fetched publishable anon key"

# ── 1. Rust targets ────────────────────────────────────────────────────────────
for a in "${ARCHS[@]}"; do rustup target add "$a" >/dev/null 2>&1 || true; done

# ── 2. Build every sidecar for both arches, then lipo into a universal binary ──
mkdir -p "$SIDE_DIR"
# stage_universal <dest-name> <per-arch-path-template-with-{ARCH}>
stage_universal() {
  local name="$1" tmpl="$2" a inputs=()
  for a in "${ARCHS[@]}"; do
    local p="${tmpl//\{ARCH\}/$a}"
    [ -x "$p" ] || { echo "missing build output for $name ($a): $p"; exit 1; }
    inputs+=("$p")
  done
  lipo -create "${inputs[@]}" -output "$SIDE_DIR/$name-universal-apple-darwin"
  echo "✓ universal $name → $SIDE_DIR/$name-universal-apple-darwin"
}

for a in "${ARCHS[@]}"; do
  echo "▶ building nodespaced-pro for $a…"
  ( cd "$SYNC" && cargo build --release --target "$a" -p nodespaced-pro --bin nodespaced-pro ) || exit 1
  echo "▶ building core sidecars (nodespaced + nodespace) for $a…"
  ( cd "$CORE" && cargo build --release --target "$a" -p nodespace-daemon -p nodespace-cli ) || exit 1
done
stage_universal "nodespaced-pro" "$SYNC/target/{ARCH}/release/nodespaced-pro"
stage_universal "nodespaced"     "$CORE/target/{ARCH}/release/nodespaced"
stage_universal "nodespace"      "$CORE/target/{ARCH}/release/nodespace"

# ── 3. Build the app (Pro edition, universal) ──────────────────────────────────
echo "▶ bun install (core)…"
( cd "$CORE" && bun install ) || exit 1
echo "▶ tauri build --target universal-apple-darwin (Pro edition)…"
BUILD_START="$(date +%s)"
# The final bundle_dmg.sh step can exit non-zero (harmless styling); we verify
# the artifacts below rather than abort.
( cd "$APP" \
    && NODESPACE_PRO_SUPABASE_URL="$PRO_SUPABASE_URL" \
       NODESPACE_PRO_ANON_KEY="$PRO_ANON_KEY" \
       NODESPACE_PRO_SCHEMA="$PRO_SCHEMA" \
       NODESPACE_PRO_COLLECTION="$PRO_COLLECTION" \
       bunx tauri build --target universal-apple-darwin --config src-tauri/tauri.pro.conf.json ) || true

# ── 4. Report ──────────────────────────────────────────────────────────────────
BUNDLE="$APP/src-tauri/target/universal-apple-darwin/release/bundle"
APP_OUT="$BUNDLE/macos/NodeSpace.app"
# Only a .dmg produced by THIS run (newer than build start) — never a stale one.
DMG_OUT="$(find "$BUNDLE/dmg" -name '*.dmg' -newermt "@$BUILD_START" 2>/dev/null | head -1)"
echo ""
echo "────────────────────────────────────────────────────────────────────────────────"
if [ -d "$APP_OUT" ]; then
  echo "✓ universal app : $APP_OUT"
  lipo -archs "$APP_OUT/Contents/MacOS/"* 2>/dev/null | head -1 | sed 's/^/  app arches    : /'
else
  echo "✗ app NOT built ($APP_OUT)"; exit 1
fi
[ -n "$DMG_OUT" ] && echo "✓ universal dmg : $DMG_OUT" || echo "… no fresh .dmg (the universal .app above is still shareable)"
cat <<EOF

This build runs natively on BOTH Apple Silicon and Intel Macs. Share the .dmg (or
zip the .app). It is UNSIGNED, so on the receiving Mac, once, before first launch:

    xattr -dr com.apple.quarantine "/Applications/NodeSpace.app"

then open normally. (For friction-free distribution, sign + notarize with an Apple
Developer ID — see #156.) Sign in via the pill; the app launches the bundled
nodespaced-pro pointed at $PRO_SUPABASE_URL / $PRO_SCHEMA, and the session persists
across restarts (#154).
────────────────────────────────────────────────────────────────────────────────
EOF
