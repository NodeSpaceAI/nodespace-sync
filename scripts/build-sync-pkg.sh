#!/bin/bash
# build-sync-pkg.sh — build a (signed + notarized) macOS .pkg installer for
# NodeSpace **Sync**, mirroring the community installer from nodespace-core's
# scripts/build-pkg.sh. Produces a flat package that installs:
#
#   /usr/local/bin/nodespace                       (CLI)
#   /usr/local/bin/nodespaced                       (Sync daemon, replaces core's)
#   /Applications/NodeSpace.app                    (Sync GUI)
#   /Library/LaunchAgents/com.nodespace.daemon.plist
#
# The .pkg is a single NodeSpace Sync build: only the deployment-wide Supabase endpoint (URL +
# publishable anon key) is substituted into the LaunchAgent plist. The tenant a
# database syncs to is bound per database at runtime, not baked here; the per-user JWT
# comes from the keychain session, not the plist. Run this AFTER build-sync-dmg.sh has
# produced the Sync .app + the lipo'd sidecar binaries.
#
# Usage (from repo root, after build-sync-dmg.sh with UNIVERSAL=1):
#   bash scripts/build-sync-pkg.sh              # label defaults to 'sync'
#   BUILD_LABEL=demo bash scripts/build-sync-pkg.sh
#
# Signing (all optional — omit for a local UNSIGNED .pkg):
#   APPLE_SIGNING_IDENTITY    — "Developer ID Application: … (TEAMID)" (binaries + app)
#   APPLE_INSTALLER_IDENTITY  — "Developer ID Installer: … (TEAMID)"   (the .pkg)
#   APPLE_ID / APPLE_PASSWORD / APPLE_TEAM_ID — notarization creds
#   SKIP_NOTARIZATION=1       — skip notarytool (implied when unsigned)

set -euo pipefail

# ── Configuration ──────────────────────────────────────────────────────────────
ROOT="${NODESPACE_ROOT:-$HOME/nodespace}"
SYNC="$ROOT/sync"
CORE="$ROOT/core"
SIDE_DIR="$CORE/packages/desktop-app/src-tauri/binaries"
SCRIPTS_DIR="$SYNC/scripts"
PKG_RESOURCES="$SCRIPTS_DIR/pkg-resources"

UNIVERSAL="${UNIVERSAL:-1}"
if [ "$UNIVERSAL" = 1 ]; then
    APP_TRIPLE="universal-apple-darwin"
    BIN_TRIPLE="universal-apple-darwin"
    BUNDLE_BASE="$CORE/target/universal-apple-darwin/release/bundle"
else
    APP_TRIPLE="$(rustc -vV | sed -n 's/host: //p')"
    BIN_TRIPLE="$APP_TRIPLE"
    BUNDLE_BASE="$CORE/target/release/bundle"
fi

TAURI_APP_PATH="${SYNC_APP:-$BUNDLE_BASE/macos/NodeSpace.app}"
# The ONE daemon name (no suffix); must equal the [[bin]] name in nodespaced-sync/Cargo.toml
# and the plist/postinstall paths (scripts/names-agree.test.ts asserts this).
DAEMON_BIN_NAME="nodespaced"
NODESPACED_SYNC_BIN="${SYNC_DAEMON_BIN:-$SIDE_DIR/nodespaced-$BIN_TRIPLE}"
NODESPACE_CLI_BIN="${SYNC_CLI_BIN:-$SIDE_DIR/nodespace-$BIN_TRIPLE}"

# Deployment-wide Supabase endpoint (same source as build-sync-dmg.sh). Only the
# project URL + publishable anon key are baked into the plist — the tenant (schema +
# collection) is bound per database at runtime, not at build time.
REF="vorydxpabgkmikbhwdse"
SYNC_SUPABASE_URL="https://$REF.supabase.co"
LABEL="${BUILD_LABEL:-sync}"

# Version from the daemon crate's manifest.
PKG_VERSION="${PKG_VERSION:-$(grep '^version' "$SYNC/nodespaced-sync/Cargo.toml" | head -1 | sed 's/.*"\(.*\)".*/\1/')}"

BUILD_DIR="$SYNC/target/pkg-build"
PAYLOAD_ROOT="$BUILD_DIR/payload"
OUTPUT_DIR="$SYNC/target/pkg-output"
PKG_NAME="NodeSpace-Sync_${PKG_VERSION}_${LABEL}_${APP_TRIPLE}.pkg"
COMPONENT_PKG="$BUILD_DIR/NodeSpace-Sync-component.pkg"
FINAL_PKG="$OUTPUT_DIR/$PKG_NAME"

echo "==> Building NodeSpace Sync .pkg installer"
echo "    Version : $PKG_VERSION"
echo "    Product : NodeSpace Sync (label '$LABEL')"
echo "    Triple  : $APP_TRIPLE"
echo "    Output  : $FINAL_PKG"

# ── Prereqs ────────────────────────────────────────────────────────────────────
for tool in pkgbuild productbuild codesign; do
    command -v "$tool" &>/dev/null || { echo "error: '$tool' not found — install Xcode Command Line Tools" >&2; exit 1; }
done
[ -d "$TAURI_APP_PATH" ] || { echo "error: NodeSpace.app not found at $TAURI_APP_PATH — run build-sync-dmg.sh first" >&2; exit 1; }
for bin in "$NODESPACED_SYNC_BIN" "$NODESPACE_CLI_BIN"; do
    [ -s "$bin" ] || { echo "error: binary not found: $bin — run build-sync-dmg.sh (UNIVERSAL=$UNIVERSAL) first" >&2; exit 1; }
done

# The sidecar path is shared with core's own daemon (same name), so make sure the
# staged binary really is the Sync build and not a leftover core one.
STAGED_PRODUCT="$("$NODESPACED_SYNC_BIN" --edition 2>/dev/null || true)"
[ "$STAGED_PRODUCT" = "sync" ] || { echo "error: $NODESPACED_SYNC_BIN reports product '${STAGED_PRODUCT:-none}', expected 'sync' (a stale core daemon?) — run build-sync-dmg.sh first" >&2; exit 1; }

# ── Anon key (publishable) for the plist — same fetch as build-sync-dmg.sh ───────
SYNC_ANON_KEY="${SYNC_ANON_KEY:-}"
if [ -z "$SYNC_ANON_KEY" ]; then
    [ -f "$ROOT/.env" ] || { echo "error: missing $ROOT/.env (needs SUPABASE_ACCESS_TOKEN) or pass SYNC_ANON_KEY" >&2; exit 1; }
    SUPABASE_ACCESS_TOKEN="$(grep -E '^SUPABASE_ACCESS_TOKEN=' "$ROOT/.env" | head -1 | cut -d= -f2-)"
    SYNC_ANON_KEY="$(curl -s "https://api.supabase.com/v1/projects/$REF/api-keys?reveal=true" \
        -H "Authorization: Bearer $SUPABASE_ACCESS_TOKEN" \
        | python3 -c "import sys,json;print(next((k['api_key'] for k in json.load(sys.stdin) if k['name']=='anon'),''))" 2>/dev/null)"
fi
[ -n "$SYNC_ANON_KEY" ] || { echo "error: failed to resolve the publishable anon key" >&2; exit 1; }

# ── Sign binaries + app (only if an identity is provided) ───────────────────────
if [ -n "${APPLE_SIGNING_IDENTITY:-}" ]; then
    echo "==> Signing binaries + app with '$APPLE_SIGNING_IDENTITY'"
    # Standalone CLI + daemon that land in /usr/local/bin.
    codesign --force --options runtime --timestamp --sign "$APPLE_SIGNING_IDENTITY" "$NODESPACED_SYNC_BIN"
    codesign --force --options runtime --timestamp --sign "$APPLE_SIGNING_IDENTITY" "$NODESPACE_CLI_BIN"
    # Sign the .app INSIDE-OUT. Notarization requires EVERY nested Mach-O to carry
    # the hardened runtime + a secure timestamp; the Tauri externalBin sidecars live
    # at Contents/Resources/binaries/<triple>. `codesign --deep` does NOT reliably
    # apply --options runtime / --timestamp to that nested code — it left the
    # per-arch sidecars unsigned / hardened-runtime-less, so notarization returned
    # "Invalid" (e.g. "The binary is not signed", "does not have the hardened
    # runtime enabled" on Resources/binaries/nodespaced-*). Sign each nested
    # Mach-O explicitly first, then seal the bundle last WITHOUT --deep.
    while IFS= read -r nested; do
        if file "$nested" | grep -q 'Mach-O'; then
            codesign --force --options runtime --timestamp --sign "$APPLE_SIGNING_IDENTITY" "$nested"
        fi
    done < <(find "$TAURI_APP_PATH/Contents" -type f \
        \( -path '*/Resources/binaries/*' -o -name '*.dylib' -o -name '*.so' \) 2>/dev/null)
    codesign --force --options runtime --timestamp --sign "$APPLE_SIGNING_IDENTITY" "$TAURI_APP_PATH"
    # Fail fast if anything nested is still unsigned / not hardened.
    codesign --verify --deep --strict --verbose=2 "$TAURI_APP_PATH"
else
    echo "==> No APPLE_SIGNING_IDENTITY — building an UNSIGNED .pkg (local validation)"
fi

# ── Assemble payload ────────────────────────────────────────────────────────────
echo "==> Assembling payload"
rm -rf "$BUILD_DIR"
mkdir -p "$PAYLOAD_ROOT/usr/local/bin" "$PAYLOAD_ROOT/Applications" "$PAYLOAD_ROOT/Library/LaunchAgents"
cp "$NODESPACE_CLI_BIN"  "$PAYLOAD_ROOT/usr/local/bin/nodespace"
cp "$NODESPACED_SYNC_BIN" "$PAYLOAD_ROOT/usr/local/bin/$DAEMON_BIN_NAME"
cp -R "$TAURI_APP_PATH"  "$PAYLOAD_ROOT/Applications/NodeSpace.app"
chmod 755 "$PAYLOAD_ROOT/usr/local/bin/nodespace" "$PAYLOAD_ROOT/usr/local/bin/$DAEMON_BIN_NAME"

# Substitute the tenant config into the LaunchAgent plist.
sed -e "s|__NODESPACED_SYNC_SUPABASE_URL__|$SYNC_SUPABASE_URL|g" \
    -e "s|__NODESPACED_SYNC_ANON_KEY__|$SYNC_ANON_KEY|g" \
    "$PKG_RESOURCES/com.nodespace.daemon.plist" \
    > "$PAYLOAD_ROOT/Library/LaunchAgents/com.nodespace.daemon.plist"

# ── Component package (postinstall lives in pkg-resources) ──────────────────────
echo "==> Building component .pkg"
pkgbuild \
    --root "$PAYLOAD_ROOT" \
    --identifier "com.nodespace.sync.pkg" \
    --version "$PKG_VERSION" \
    --scripts "$PKG_RESOURCES" \
    --install-location "/" \
    "$COMPONENT_PKG"

# ── Flat distribution package ───────────────────────────────────────────────────
echo "==> Building distribution .pkg"
mkdir -p "$OUTPUT_DIR"
DIST_XML="$BUILD_DIR/distribution.xml"
cat > "$DIST_XML" <<DIST_XML_EOF
<?xml version="1.0" encoding="utf-8"?>
<installer-gui-script minSpecVersion="1">
    <title>NodeSpace Sync ${PKG_VERSION}</title>
    <organization>com.nodespace</organization>
    <domains enable_localSystem="true"/>
    <options customize="never" require-scripts="true" rootVolumeOnly="true"/>
    <pkg-ref id="com.nodespace.sync.pkg"/>
    <choices-outline>
        <line choice="default">
            <line choice="com.nodespace.sync.pkg"/>
        </line>
    </choices-outline>
    <choice id="default"/>
    <choice id="com.nodespace.sync.pkg" visible="false">
        <pkg-ref id="com.nodespace.sync.pkg"/>
    </choice>
    <pkg-ref id="com.nodespace.sync.pkg" version="${PKG_VERSION}" onConclusion="none">NodeSpace-Sync-component.pkg</pkg-ref>
</installer-gui-script>
DIST_XML_EOF

if [ -n "${APPLE_INSTALLER_IDENTITY:-}" ]; then
    productbuild --distribution "$DIST_XML" --package-path "$BUILD_DIR" \
        --sign "$APPLE_INSTALLER_IDENTITY" --timestamp "$FINAL_PKG"
else
    echo "    (no APPLE_INSTALLER_IDENTITY — unsigned flat package)"
    productbuild --distribution "$DIST_XML" --package-path "$BUILD_DIR" "$FINAL_PKG"
fi

# ── Notarize + staple (skipped when unsigned or SKIP_NOTARIZATION=1) ────────────
if [ -z "${APPLE_INSTALLER_IDENTITY:-}" ] || [ "${SKIP_NOTARIZATION:-0}" = 1 ]; then
    echo "==> Skipping notarization (unsigned or SKIP_NOTARIZATION=1)"
else
    echo "==> Notarizing (1-5 minutes)…"
    : "${APPLE_ID:?APPLE_ID must be set}" "${APPLE_PASSWORD:?APPLE_PASSWORD must be set}" "${APPLE_TEAM_ID:?APPLE_TEAM_ID must be set}"
    # Capture the submission so that, on a non-Accepted result, we can pull the
    # notary log — `notarytool submit --wait` only prints "status: Invalid" without
    # saying WHY. `notarytool log <id>` returns the exact per-file rejection issues.
    NOTARY_LOG="$BUILD_DIR/notarytool-submit.txt"
    set +e
    xcrun notarytool submit "$FINAL_PKG" \
        --apple-id "$APPLE_ID" --password "$APPLE_PASSWORD" --team-id "$APPLE_TEAM_ID" \
        --wait 2>&1 | tee "$NOTARY_LOG"
    NOTARY_RC=${PIPESTATUS[0]}
    set -e
    SUBMISSION_ID="$(grep -Eio '[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}' "$NOTARY_LOG" | head -1)"
    NOTARY_STATUS="$(grep -E '^ *status:' "$NOTARY_LOG" | tail -1 | awk '{print $2}')"
    if [ "$NOTARY_STATUS" != "Accepted" ]; then
        echo "==> Notarization did not succeed (status='${NOTARY_STATUS:-unknown}', rc=$NOTARY_RC)."
        if [ -n "$SUBMISSION_ID" ]; then
            echo "==> notarytool log $SUBMISSION_ID — exact rejection reasons:"
            xcrun notarytool log "$SUBMISSION_ID" \
                --apple-id "$APPLE_ID" --password "$APPLE_PASSWORD" --team-id "$APPLE_TEAM_ID" || true
        fi
        echo "error: notarization failed — the Developer-ID-signed (un-notarized) .pkg is at $FINAL_PKG" >&2
        exit 1
    fi
    echo "==> Stapling"
    xcrun stapler staple "$FINAL_PKG"
    echo "==> Verifying Gatekeeper"
    spctl --assess --type install --verbose "$FINAL_PKG" && echo "    ✓ Gatekeeper: OK"
fi

echo ""
echo "✓ Package ready: $FINAL_PKG"
