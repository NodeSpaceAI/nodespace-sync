#!/bin/bash
# build-pro-pkg.sh — build a (signed + notarized) macOS .pkg installer for
# NodeSpace **Pro**, mirroring the community installer from nodespace-core's
# scripts/build-pkg.sh (#210). Produces a flat package that installs:
#
#   /usr/local/bin/nodespace                       (CLI)
#   /usr/local/bin/nodespaced-pro                  (Pro daemon)
#   /Applications/NodeSpace.app                    (Pro GUI)
#   /Library/LaunchAgents/com.nodespace.daemon.plist
#
# The .pkg is a single Pro edition: only the deployment-wide Supabase endpoint (URL +
# publishable anon key) is substituted into the LaunchAgent plist. The tenant a
# database syncs to is bound per database at runtime, not baked here; the per-user JWT
# comes from the keychain session, not the plist. Run this AFTER build-pro-dmg.sh has
# produced the Pro .app + the lipo'd sidecar binaries.
#
# Usage (from repo root, after build-pro-dmg.sh with UNIVERSAL=1):
#   bash scripts/build-pro-pkg.sh              # label defaults to 'pro'
#   BUILD_LABEL=demo bash scripts/build-pro-pkg.sh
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

TAURI_APP_PATH="${PRO_APP:-$BUNDLE_BASE/macos/NodeSpace.app}"
NODESPACED_PRO_BIN="${PRO_DAEMON_BIN:-$SIDE_DIR/nodespaced-pro-$BIN_TRIPLE}"
NODESPACE_CLI_BIN="${PRO_CLI_BIN:-$SIDE_DIR/nodespace-$BIN_TRIPLE}"

# Deployment-wide Supabase endpoint (same source as build-pro-dmg.sh). Only the
# project URL + publishable anon key are baked into the plist — the tenant (schema +
# collection) is bound per database at runtime, not at build time.
REF="vorydxpabgkmikbhwdse"
PRO_SUPABASE_URL="https://$REF.supabase.co"
LABEL="${BUILD_LABEL:-pro}"

# Version from nodespaced-pro's crate.
PKG_VERSION="${PKG_VERSION:-$(grep '^version' "$SYNC/nodespaced-pro/Cargo.toml" | head -1 | sed 's/.*"\(.*\)".*/\1/')}"

BUILD_DIR="$SYNC/target/pkg-build"
PAYLOAD_ROOT="$BUILD_DIR/payload"
OUTPUT_DIR="$SYNC/target/pkg-output"
PKG_NAME="NodeSpace-Pro_${PKG_VERSION}_${LABEL}_${APP_TRIPLE}.pkg"
COMPONENT_PKG="$BUILD_DIR/NodeSpace-Pro-component.pkg"
FINAL_PKG="$OUTPUT_DIR/$PKG_NAME"

echo "==> Building NodeSpace Pro .pkg installer"
echo "    Version : $PKG_VERSION"
echo "    Edition : Pro (label '$LABEL')"
echo "    Triple  : $APP_TRIPLE"
echo "    Output  : $FINAL_PKG"

# ── Prereqs ────────────────────────────────────────────────────────────────────
for tool in pkgbuild productbuild codesign; do
    command -v "$tool" &>/dev/null || { echo "error: '$tool' not found — install Xcode Command Line Tools" >&2; exit 1; }
done
[ -d "$TAURI_APP_PATH" ] || { echo "error: NodeSpace.app not found at $TAURI_APP_PATH — run build-pro-dmg.sh first" >&2; exit 1; }
for bin in "$NODESPACED_PRO_BIN" "$NODESPACE_CLI_BIN"; do
    [ -s "$bin" ] || { echo "error: binary not found: $bin — run build-pro-dmg.sh (UNIVERSAL=$UNIVERSAL) first" >&2; exit 1; }
done

# ── Anon key (publishable) for the plist — same fetch as build-pro-dmg.sh ───────
PRO_ANON_KEY="${PRO_ANON_KEY:-}"
if [ -z "$PRO_ANON_KEY" ]; then
    [ -f "$ROOT/.env" ] || { echo "error: missing $ROOT/.env (needs SUPABASE_ACCESS_TOKEN) or pass PRO_ANON_KEY" >&2; exit 1; }
    SUPABASE_ACCESS_TOKEN="$(grep -E '^SUPABASE_ACCESS_TOKEN=' "$ROOT/.env" | head -1 | cut -d= -f2-)"
    PRO_ANON_KEY="$(curl -s "https://api.supabase.com/v1/projects/$REF/api-keys?reveal=true" \
        -H "Authorization: Bearer $SUPABASE_ACCESS_TOKEN" \
        | python3 -c "import sys,json;print(next((k['api_key'] for k in json.load(sys.stdin) if k['name']=='anon'),''))" 2>/dev/null)"
fi
[ -n "$PRO_ANON_KEY" ] || { echo "error: failed to resolve the publishable anon key" >&2; exit 1; }

# ── Sign binaries + app (only if an identity is provided) ───────────────────────
if [ -n "${APPLE_SIGNING_IDENTITY:-}" ]; then
    echo "==> Signing binaries + app with '$APPLE_SIGNING_IDENTITY'"
    # Standalone CLI + daemon that land in /usr/local/bin.
    codesign --force --options runtime --timestamp --sign "$APPLE_SIGNING_IDENTITY" "$NODESPACED_PRO_BIN"
    codesign --force --options runtime --timestamp --sign "$APPLE_SIGNING_IDENTITY" "$NODESPACE_CLI_BIN"
    # Sign the .app INSIDE-OUT. Notarization requires EVERY nested Mach-O to carry
    # the hardened runtime + a secure timestamp; the Tauri externalBin sidecars live
    # at Contents/Resources/binaries/<triple>. `codesign --deep` does NOT reliably
    # apply --options runtime / --timestamp to that nested code — it left the
    # per-arch sidecars unsigned / hardened-runtime-less, so notarization returned
    # "Invalid" (e.g. "The binary is not signed", "does not have the hardened
    # runtime enabled" on Resources/binaries/nodespaced-pro-*). Sign each nested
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
cp "$NODESPACED_PRO_BIN" "$PAYLOAD_ROOT/usr/local/bin/nodespaced-pro"
cp -R "$TAURI_APP_PATH"  "$PAYLOAD_ROOT/Applications/NodeSpace.app"
chmod 755 "$PAYLOAD_ROOT/usr/local/bin/nodespace" "$PAYLOAD_ROOT/usr/local/bin/nodespaced-pro"

# Substitute the tenant config into the LaunchAgent plist.
sed -e "s|__NODESPACED_PRO_SUPABASE_URL__|$PRO_SUPABASE_URL|g" \
    -e "s|__NODESPACED_PRO_ANON_KEY__|$PRO_ANON_KEY|g" \
    "$PKG_RESOURCES/com.nodespace.daemon.plist" \
    > "$PAYLOAD_ROOT/Library/LaunchAgents/com.nodespace.daemon.plist"

# ── Component package (postinstall lives in pkg-resources) ──────────────────────
echo "==> Building component .pkg"
pkgbuild \
    --root "$PAYLOAD_ROOT" \
    --identifier "com.nodespace.pro.pkg" \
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
    <title>NodeSpace Pro ${PKG_VERSION}</title>
    <organization>com.nodespace</organization>
    <domains enable_localSystem="true"/>
    <options customize="never" require-scripts="true" rootVolumeOnly="true"/>
    <pkg-ref id="com.nodespace.pro.pkg"/>
    <choices-outline>
        <line choice="default">
            <line choice="com.nodespace.pro.pkg"/>
        </line>
    </choices-outline>
    <choice id="default"/>
    <choice id="com.nodespace.pro.pkg" visible="false">
        <pkg-ref id="com.nodespace.pro.pkg"/>
    </choice>
    <pkg-ref id="com.nodespace.pro.pkg" version="${PKG_VERSION}" onConclusion="none">NodeSpace-Pro-component.pkg</pkg-ref>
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
