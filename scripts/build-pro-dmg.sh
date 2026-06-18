#!/usr/bin/env bash
# ──────────────────────────────────────────────────────────────────────────────
# Build a SHAREABLE NodeSpace **Pro** .dmg (#156) — an installable bundle a
# teammate can run on another Mac without a toolchain, for thorough multi-device
# testing of team sync.
#
# By default this builds for the HOST architecture (e.g. arm64 on an Apple-Silicon
# Mac → runs on Apple-Silicon test devices).
#
# Pass UNIVERSAL=1 to build a single UNIVERSAL artifact that runs NATIVELY on both
# Apple Silicon and Intel (#159). That cross-compiles every bundled daemon — which
# link llama.cpp via the nlp-engine — for BOTH aarch64 and x86_64 from this host
# (CMAKE_OSX_ARCHITECTURES drives the C/C++ leg), stages both arch sidecars, and
# runs `tauri build --target universal-apple-darwin` so the app binary is lipo'd.
# At runtime the app resolves its daemon sidecar by the running slice's triple
# (`tauri::utils::platform::target_triple()`), so both arch sidecars ship and the
# correct one is used per machine — no lipo of the daemons needed.
#
# What it does:
#   1. Builds the Pro sync daemon `nodespaced-pro` (release) and stages it as the
#      app's sidecar `binaries/nodespaced-pro-<triple>`. In host mode the community
#      `nodespaced`/`nodespace` sidecars must already be present for this arch; in
#      UNIVERSAL mode it also cross-builds those (from core) for both arches, since
#      `tauri build --target universal-apple-darwin` requires non-empty externalBin
#      sidecars for BOTH triples.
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
# Usage:  bash scripts/build-pro-dmg.sh              # host-arch build (fast)
#         UNIVERSAL=1 bash scripts/build-pro-dmg.sh  # universal (arm64 + x86_64)
# ──────────────────────────────────────────────────────────────────────────────
set -uo pipefail

UNIVERSAL="${UNIVERSAL:-0}"

ROOT="${NODESPACE_ROOT:-$HOME/nodespace}"
SYNC="$ROOT/sync"
CORE="$ROOT/core"
APP="$CORE/packages/desktop-app"
SIDE_DIR="$APP/src-tauri/binaries"

# Tenant/cloud config (matches scripts/device-sync.sh). PRO_SCHEMA / PRO_COLLECTION
# are env-overridable so one machine can cut a build per tenant; BUILD_LABEL names
# the artifact (NodeSpace-<label>.zip) so the shared builds are self-describing —
# e.g. `PRO_SCHEMA=tenant_deutnet BUILD_LABEL=deutnet UNIVERSAL=1 bash scripts/build-pro-dmg.sh`.
REF="vorydxpabgkmikbhwdse"
PRO_SUPABASE_URL="https://$REF.supabase.co"
PRO_SCHEMA="${PRO_SCHEMA:-tenant_demo}"
PRO_COLLECTION="${PRO_COLLECTION:-c0000000-0000-0000-0000-000000000001}"

TRIPLE="$(rustc -vV | sed -n 's/host: //p')"
[ -n "$TRIPLE" ] || { echo "could not determine target triple from rustc"; exit 1; }
echo "▶ host triple: $TRIPLE"

# Which arches to build sidecars for, and how to invoke `tauri build`.
if [ "$UNIVERSAL" = 1 ]; then
  TARGETS=(aarch64-apple-darwin x86_64-apple-darwin)
  TAURI_TARGET=(--target universal-apple-darwin)
  BUNDLE_BASE="$CORE/target/universal-apple-darwin/release/bundle"
  echo "▶ UNIVERSAL build: ${TARGETS[*]} → universal-apple-darwin"
  for t in "${TARGETS[@]}"; do
    rustup target list --installed 2>/dev/null | grep -qx "$t" \
      || { echo "▶ rustup target add $t"; rustup target add "$t" || exit 1; }
  done
else
  TARGETS=("$TRIPLE")
  TAURI_TARGET=()
  BUNDLE_BASE="$CORE/target/release/bundle"
fi

# CMAKE_OSX_ARCHITECTURES value for a given rust triple (drives the llama.cpp C/C++
# cross-compile so the x86_64 leg builds cleanly from an Apple-Silicon host).
osx_arch_for() { case "$1" in x86_64-*) echo x86_64;; aarch64-*) echo arm64;; *) echo "";; esac; }

# ── Anon key (publishable) — read only the token we need from .env ─────────────
[ -f "$ROOT/.env" ] || { echo "missing $ROOT/.env (needs SUPABASE_ACCESS_TOKEN)"; exit 1; }
SUPABASE_ACCESS_TOKEN="$(grep -E '^SUPABASE_ACCESS_TOKEN=' "$ROOT/.env" | head -1 | cut -d= -f2-)"
[ -n "${SUPABASE_ACCESS_TOKEN:-}" ] || { echo "SUPABASE_ACCESS_TOKEN not in $ROOT/.env"; exit 1; }
PRO_ANON_KEY="$(curl -s "https://api.supabase.com/v1/projects/$REF/api-keys?reveal=true" \
  -H "Authorization: Bearer $SUPABASE_ACCESS_TOKEN" \
  | python3 -c "import sys,json;print(next((k['api_key'] for k in json.load(sys.stdin) if k['name']=='anon'),''))" 2>/dev/null)"
[ -n "$PRO_ANON_KEY" ] || { echo "failed to fetch the publishable anon key"; exit 1; }
echo "✓ fetched publishable anon key"

# ── 1. Build the daemons + stage them as sidecars ──────────────────────────────
mkdir -p "$SIDE_DIR"
if [ "$UNIVERSAL" = 1 ]; then
  # Cross-build all three daemons for BOTH arches and stage per-triple. The
  # community nodespaced/nodespace come from core; nodespaced-pro from sync. All
  # link llama.cpp, so CMAKE_OSX_ARCHITECTURES drives the per-arch C/C++ build.
  for T in "${TARGETS[@]}"; do
    OSX="$(osx_arch_for "$T")"
    echo "▶ [$T] building nodespaced-pro (sync) + nodespaced/nodespace (core)…"
    ( cd "$SYNC" && CMAKE_OSX_ARCHITECTURES="$OSX" \
        cargo build --release -p nodespaced-pro --bin nodespaced-pro --target "$T" ) || exit 1
    ( cd "$CORE" && CMAKE_OSX_ARCHITECTURES="$OSX" \
        cargo build --release -p nodespace-daemon -p nodespace-cli --target "$T" ) || exit 1
    cp -f "$SYNC/target/$T/release/nodespaced-pro" "$SIDE_DIR/nodespaced-pro-$T"
    cp -f "$CORE/target/$T/release/nodespaced"     "$SIDE_DIR/nodespaced-$T"
    cp -f "$CORE/target/$T/release/nodespace"      "$SIDE_DIR/nodespace-$T"
    chmod +x "$SIDE_DIR/nodespaced-pro-$T" "$SIDE_DIR/nodespaced-$T" "$SIDE_DIR/nodespace-$T"
    echo "✓ [$T] staged nodespaced-pro / nodespaced / nodespace"
  done
  # `tauri build --target universal-apple-darwin` resolves externalBin sidecars by
  # the `universal-apple-darwin` triple, so each needs a single lipo'd fat binary.
  # (The per-arch copies above are what the RUNTIME resolves, by slice triple, from
  # Resources/binaries — these universal ones only satisfy the bundler.)
  for n in nodespaced-pro nodespaced nodespace; do
    lipo -create "$SIDE_DIR/$n-aarch64-apple-darwin" "$SIDE_DIR/$n-x86_64-apple-darwin" \
      -output "$SIDE_DIR/$n-universal-apple-darwin" || exit 1
    chmod +x "$SIDE_DIR/$n-universal-apple-darwin"
  done
  echo "✓ lipo'd universal sidecars for externalBin"
else
  echo "▶ building nodespaced-pro (release)…"
  ( cd "$SYNC" && cargo build --release -p nodespaced-pro --bin nodespaced-pro ) || exit 1
  cp -f "$SYNC/target/release/nodespaced-pro" "$SIDE_DIR/nodespaced-pro-$TRIPLE"
  chmod +x "$SIDE_DIR/nodespaced-pro-$TRIPLE"
  echo "✓ staged $SIDE_DIR/nodespaced-pro-$TRIPLE"
  # The community nodespaced/nodespace sidecars must exist for this arch (they ship
  # prebuilt for arm64). Fail clearly if they're missing/empty (e.g. on an Intel host
  # where the committed x86_64 stubs are 0-byte — use UNIVERSAL=1 to build them).
  for s in nodespaced nodespace; do
    f="$SIDE_DIR/$s-$TRIPLE"
    [ -s "$f" ] || { echo "missing/empty sidecar $f — build it for $TRIPLE first (UNIVERSAL=1 or see #159)"; exit 1; }
  done
fi

# ── 2. Build the app (Pro edition) ─────────────────────────────────────────────
echo "▶ bun install (core)…"
( cd "$CORE" && bun install ) || exit 1
# core is a cargo WORKSPACE, so artifacts land in core/target, NOT the per-crate
# src-tauri/target. A universal build lands under target/universal-apple-darwin/.
# (the .dmg styler bundle_dmg.sh leaves read-write temp images on failure — clean
# them + detach any mounted volume so it starts from a clean slate.)
BUNDLE="$BUNDLE_BASE"
rm -f "$BUNDLE/macos/"rw.*.dmg 2>/dev/null
hdiutil detach "/Volumes/NodeSpace" 2>/dev/null || true

echo "▶ tauri build (Pro edition — config + baked NODESPACE_PRO_*)…"
# The final bundle_dmg.sh step can exit non-zero (only the optional .dmg styling —
# the .app is complete); we verify the artifacts below rather than abort.
( cd "$APP" \
    && NODESPACE_PRO_SUPABASE_URL="$PRO_SUPABASE_URL" \
       NODESPACE_PRO_ANON_KEY="$PRO_ANON_KEY" \
       NODESPACE_PRO_SCHEMA="$PRO_SCHEMA" \
       NODESPACE_PRO_COLLECTION="$PRO_COLLECTION" \
       bunx tauri build ${TAURI_TARGET[@]+"${TAURI_TARGET[@]}"} --config src-tauri/tauri.pro.conf.json ) || true

# ── 3. Report ──────────────────────────────────────────────────────────────────
APP_OUT="$BUNDLE/macos/NodeSpace.app"
[ -d "$APP_OUT" ] || { echo "✗ app NOT built ($APP_OUT)"; exit 1; }
# The app's daemon_setup extractor resolves sidecars from Contents/Resources/binaries/
# <name>-<triple> (BaseDirectory::Resource), NOT Contents/MacOS where externalBin lands.
# tauri.pro.conf.json ships them via bundle.resources so they end up here. Verify both the
# Pro daemon and the CLI are present — otherwise the app builds fine but shows "background
# service not running" because it can't stage the daemon into ~/.nodespace/bin.
RES_BIN="$APP_OUT/Contents/Resources/binaries"
# The runtime resolves its sidecar by the running slice's triple, so verify the Pro
# daemon + CLI are present for EVERY arch this build targets.
for T in "${TARGETS[@]}"; do
  for b in "nodespaced-pro-$T" "nodespace-$T"; do
    [ -s "$RES_BIN/$b" ] || {
      echo "✗ daemon sidecar missing from bundle: Contents/Resources/binaries/$b"
      echo "  (the app extracts from here — check bundle.resources in tauri.pro.conf.json)"
      exit 1
    }
  done
done
echo "✓ daemon sidecars staged in bundle Resources/binaries (${TARGETS[*]})"
# In universal mode the app's own binary must be a fat Mach-O carrying both arches.
if [ "$UNIVERSAL" = 1 ]; then
  APP_BIN="$APP_OUT/Contents/MacOS/NodeSpace"
  ARCHS="$(lipo -archs "$APP_BIN" 2>/dev/null)"
  case "$ARCHS" in
    *arm64*x86_64*|*x86_64*arm64*) echo "✓ universal app binary: $ARCHS" ;;
    *) echo "✗ app binary is not universal (lipo -archs: '$ARCHS')"; exit 1 ;;
  esac
  # The resources glob also copies the lipo'd `*-universal-apple-darwin` sidecars
  # into Resources/binaries, but the runtime resolves per-arch (by slice triple) —
  # drop the fat duplicates to keep the bundle lean (they remain in MacOS/ for
  # externalBin). Only per-arch sidecars are needed at runtime.
  rm -f "$RES_BIN/"*-universal-apple-darwin
  echo "✓ trimmed redundant universal sidecars from Resources (per-arch retained)"
fi
# Always produce a reliable shareable artifact by zipping the .app — hdiutil/
# bundle_dmg.sh is flaky in CI/headless, so don't depend on the .dmg.
[ "$UNIVERSAL" = 1 ] && ARTIFACT_TAG="universal" || ARTIFACT_TAG="$TRIPLE"
# BUILD_LABEL (e.g. a tenant name) makes the shared artifact self-describing:
# NodeSpace-<label>.zip; otherwise the generic NodeSpace-pro-<arch>.zip.
ZIP_OUT="$ROOT/NodeSpace-${BUILD_LABEL:-pro-$ARTIFACT_TAG}.zip"
rm -f "$ZIP_OUT"
( cd "$BUNDLE/macos" && ditto -c -k --sequesterRsrc --keepParent NodeSpace.app "$ZIP_OUT" )
# A .dmg only if bundle_dmg.sh actually produced a compressed image (not a rw.* temp).
DMG_OUT="$(find "$BUNDLE/dmg" -name '*.dmg' ! -name 'rw.*' 2>/dev/null | head -1)"
echo ""
echo "────────────────────────────────────────────────────────────────────────────────"
echo "✓ app : $APP_OUT"
echo "✓ zip : $ZIP_OUT   ← share this ($(du -h "$ZIP_OUT" 2>/dev/null | cut -f1))"
[ -n "$DMG_OUT" ] && echo "✓ dmg : $DMG_OUT" || echo "… .dmg styling (bundle_dmg.sh) flaked — share the .zip above instead"
if [ "$UNIVERSAL" = 1 ]; then SHARE_NOTE="Universal build — runs NATIVELY on Apple Silicon AND Intel Macs."
else SHARE_NOTE="Built for $TRIPLE. Share with same-arch Macs (use UNIVERSAL=1 for a cross-arch build)."; fi
cat <<EOF

$SHARE_NOTE UNSIGNED, so on the
receiving Mac, once, after unzipping into /Applications, before first launch:

    xattr -dr com.apple.quarantine "/Applications/NodeSpace.app"

then open normally. (Friction-free distribution → Apple Developer ID sign+notarize,
#156.) Sign in via the pill; the app launches the bundled nodespaced-pro pointed at
$PRO_SUPABASE_URL / $PRO_SCHEMA, and the session persists across restarts (#154).
────────────────────────────────────────────────────────────────────────────────
EOF
