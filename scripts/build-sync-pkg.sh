#!/bin/bash
# build-sync-pkg.sh — build the NodeSpace Sync macOS installer (ADR-084 section 3.2,
# architecture/installer-distribution.md). Input: the app bundle that build-sync-app.sh produced
# (PROFILE=release bun run build:app). Output: one flat, signed and notarized .pkg, Apple
# Silicon only, that installs over core's app:
#
#   /Applications/NodeSpace.app                          the Sync app (NodeSpaceProduct = sync)
#   /usr/local/bin/nodespaced                            the Sync daemon, replacing core's
#   /usr/local/bin/nodespace                             core's CLI, the one the app bundles
#   /usr/local/bin/nodespace-skill-installer, skill      symlinks into the bundle (the installer in
#                                                        Contents/MacOS, the resources in
#                                                        Contents/Resources/resources/skill), where
#                                                        `nodespace skill ...` looks beside the CLI
#   /Library/LaunchAgents/app.nodespace.daemon.plist     the shared label, nodespaced --tray,
#                                                        KeepAlive { SuccessfulExit = false }, and the
#                                                        three NODESPACED_SYNC_* variables
#
# The release workflow publishes the finished .pkg as NodeSpace-Sync.pkg (with its SHA-256) to the
# public releases repository and then sets SYNC_LATEST_VERSION and SYNC_LATEST_SHA256 on the Workers
# (scripts/set-worker-latest-version.ts); a manual build is published and offered the same way by hand.
#
# Usage (repo root):
#   SYNC_SUPABASE_URL=https://<ref>.supabase.co SYNC_ANON_KEY=<publishable key> \
#   APPLE_SIGNING_IDENTITY="Developer ID Application: ..." APPLE_INSTALLER_IDENTITY="Developer ID Installer: ..." \
#   APPLE_ID=... APPLE_PASSWORD=... APPLE_TEAM_ID=... \
#     bash scripts/build-sync-pkg.sh
#   bash scripts/build-sync-pkg.sh --dry-run    # no Apple credentials needed; see below
#
# Release configuration (read from the environment, fixed into the plist at BUILD time):
#   SYNC_SUPABASE_URL  required  the Supabase project URL, https only
#   SYNC_ANON_KEY      required  the project's publishable anon key (public by design)
#   SYNC_HOST          optional  the Worker host, a bare host; default sync.nodespace.ai; never http
# A missing or malformed value fails the build before anything is assembled.
#
# Other inputs (all optional):
#   SYNC_APP           the app bundle           default target/release/bundle/macos/NodeSpace.app
#   SYNC_DAEMON_BIN    the daemon for /usr/local/bin   default: the bundle's Contents/MacOS/nodespaced
#   SYNC_CLI_BIN       the CLI for /usr/local/bin      default: the bundle's Contents/MacOS/nodespace
#   PKG_VERSION        the Sync release version  default: version in app/Cargo.toml
#   PKG_BUILD_DIR / PKG_OUTPUT_DIR   default target/pkg-build, target/pkg-output
#
# Signing (required unless --dry-run; this script never produces an unsigned distributable):
#   APPLE_SIGNING_IDENTITY    "Developer ID Application: ... (TEAMID)": every executable and the app
#   APPLE_INSTALLER_IDENTITY  "Developer ID Installer: ... (TEAMID)": the .pkg (productbuild --sign)
#   APPLE_ID / APPLE_PASSWORD / APPLE_TEAM_ID   notarization (unless SKIP_NOTARIZATION=1, which
#                                               leaves a package that is not distributable)
# EVERY Mach-O in the payload is signed wherever it lands (Contents/MacOS sidecars, resources,
# libraries) and the build then asserts that none is unsigned or lacks the hardened runtime
# (scripts/pkg-lib.sh: ns_sign_bundle, ns_assert_all_signed).
#
# --dry-run (alias --no-sign, or DRY_RUN=1): assembles the payload and runs every check (release
# configuration, bundle identity, plist, placeholders, arm64-only, the list of executables that
# would be signed, pkgbuild, productbuild), but skips codesign, productbuild --sign, notarization
# and stapling, and names the result *.UNSIGNED.pkg. It needs no credentials and never installs.

set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SCRIPTS_DIR="$REPO/scripts"
PKG_RESOURCES="$SCRIPTS_DIR/pkg-resources"
# shellcheck source=pkg-lib.sh
source "$SCRIPTS_DIR/pkg-lib.sh"

DRY_RUN="${DRY_RUN:-0}"
for arg in "$@"; do
    case "$arg" in
        --dry-run|--no-sign) DRY_RUN=1 ;;
        *) echo "error: unknown argument '$arg' (usage: build-sync-pkg.sh [--dry-run])" >&2; exit 2 ;;
    esac
done

step() { printf '\n==> %s\n' "$1"; }
fail() { echo "error: $*" >&2; exit 1; }

TRIPLE="aarch64-apple-darwin"   # Apple Silicon only (ADR-084 section 8)
# The ONE daemon name (no suffix); must equal the [[bin]] name in nodespaced-sync/Cargo.toml and
# the plist/postinstall paths (scripts/names-agree.test.ts asserts this).
DAEMON_BIN_NAME="nodespaced"
TAURI_APP_PATH="${SYNC_APP:-$REPO/target/release/bundle/macos/NodeSpace.app}"
# The Sync release version: the one place it is set (also stamped into the bundle by Tauri).
PKG_VERSION="${PKG_VERSION:-$(sed -n 's/^version *= *"\(.*\)"/\1/p' "$REPO/app/Cargo.toml" | head -1)}"
BUILD_DIR="${PKG_BUILD_DIR:-$REPO/target/pkg-build}"
OUTPUT_DIR="${PKG_OUTPUT_DIR:-$REPO/target/pkg-output}"
PAYLOAD_ROOT="$BUILD_DIR/payload"
STAGED_SCRIPTS="$BUILD_DIR/scripts"
COMPONENT_PKG="$BUILD_DIR/NodeSpace-Sync-component.pkg"
PKG_NAME="NodeSpace-Sync_${PKG_VERSION}_${TRIPLE}.pkg"
[ "$DRY_RUN" = 1 ] && PKG_NAME="NodeSpace-Sync_${PKG_VERSION}_${TRIPLE}.UNSIGNED.pkg"
FINAL_PKG="$OUTPUT_DIR/$PKG_NAME"

[[ "$PKG_VERSION" =~ ^[0-9]+(\.[0-9]+){1,3}$ ]] || fail "could not determine the Sync release version (got '${PKG_VERSION}')"

echo "==> Building the NodeSpace Sync installer"
echo "    Version : $PKG_VERSION"
echo "    Target  : $TRIPLE"
echo "    App     : $TAURI_APP_PATH"
echo "    Output  : $FINAL_PKG"
[ "$DRY_RUN" = 1 ] && echo "    Mode    : DRY RUN (no codesign, no productbuild --sign, no notarization)"

# ── Prerequisites and configuration (fail before assembling anything) ───────────────────────
step "Checking prerequisites and the release configuration"
for tool in pkgbuild productbuild /usr/bin/plutil lipo awk; do
    command -v "$tool" >/dev/null 2>&1 || fail "'$tool' not found (install the Xcode Command Line Tools)"
done
if [ "$DRY_RUN" != 1 ]; then
    command -v codesign >/dev/null 2>&1 || fail "'codesign' not found"
    : "${APPLE_SIGNING_IDENTITY:?APPLE_SIGNING_IDENTITY must be set (or pass --dry-run)}"
    : "${APPLE_INSTALLER_IDENTITY:?APPLE_INSTALLER_IDENTITY must be set (or pass --dry-run)}"
    if [ "${SKIP_NOTARIZATION:-0}" != 1 ]; then
        : "${APPLE_ID:?APPLE_ID must be set (or SKIP_NOTARIZATION=1)}" "${APPLE_PASSWORD:?APPLE_PASSWORD must be set}" "${APPLE_TEAM_ID:?APPLE_TEAM_ID must be set}"
    fi
    ns_check_identities || exit 1
fi
ns_resolve_release_config || exit 1
echo "    host    : $NS_HOST"
echo "    supabase: $NS_SUPABASE_URL"

step "Checking the app bundle"
ns_check_app_bundle "$TAURI_APP_PATH" "$PKG_VERSION" || exit 1
ns_check_bundled_model "$TAURI_APP_PATH" || exit 1
CORE_VERSION="$(ns_plist_value "$TAURI_APP_PATH" NodeSpaceCoreVersion)"
BUNDLE_DAEMON="$TAURI_APP_PATH/Contents/MacOS/$DAEMON_BIN_NAME"
BUNDLE_CLI="$TAURI_APP_PATH/Contents/MacOS/nodespace"
DAEMON_BIN="${SYNC_DAEMON_BIN:-$BUNDLE_DAEMON}"
CLI_BIN="${SYNC_CLI_BIN:-$BUNDLE_CLI}"
for bin in "$BUNDLE_DAEMON" "$BUNDLE_CLI" "$DAEMON_BIN" "$CLI_BIN"; do
    [ -s "$bin" ] || fail "binary not found: $bin"
    ns_is_macho "$bin" || fail "not a Mach-O executable: $bin"
done
ns_assert_arm64_only "$TAURI_APP_PATH" || exit 1
# The sidecar name is shared with core's daemon, so make sure the staged binary really is the
# Sync build and not a leftover core one. It is the build's own binary and prints one word.
STAGED_PRODUCT="$("$DAEMON_BIN" --edition 2>/dev/null || true)"
[ "$STAGED_PRODUCT" = "sync" ] || fail "$DAEMON_BIN reports product '${STAGED_PRODUCT:-none}', expected 'sync' (a stale core daemon?)"

# ── Assemble the payload ────────────────────────────────────────────────────────────────────
step "Assembling the payload"
rm -rf "$BUILD_DIR"
mkdir -p "$PAYLOAD_ROOT/usr/local/bin" "$PAYLOAD_ROOT/Applications" "$PAYLOAD_ROOT/Library/LaunchAgents" "$STAGED_SCRIPTS" "$OUTPUT_DIR"
cp -X "$CLI_BIN" "$PAYLOAD_ROOT/usr/local/bin/nodespace"
cp -X "$DAEMON_BIN" "$PAYLOAD_ROOT/usr/local/bin/$DAEMON_BIN_NAME"
chmod 755 "$PAYLOAD_ROOT/usr/local/bin/nodespace" "$PAYLOAD_ROOT/usr/local/bin/$DAEMON_BIN_NAME"
# ditto keeps symlinks and modes; the app is copied so signing never touches the build output.
ditto --norsrc --noextattr --noqtn "$TAURI_APP_PATH" "$PAYLOAD_ROOT/Applications/NodeSpace.app"
# The app's executables must be executable on the target (a CI artifact round trip can drop the bit).
chmod 755 "$PAYLOAD_ROOT/Applications/NodeSpace.app/Contents/MacOS/"*
# `nodespace skill ...` looks for the skill installer and the skill beside the CLI: link them
# (see ns_link_skill_tools) rather than add files to the signed bundle.
ns_link_skill_tools "$PAYLOAD_ROOT/Applications/NodeSpace.app" "$PAYLOAD_ROOT/usr/local/bin" "../../../Applications/NodeSpace.app" || exit 1
# The uninstaller ships inside the bundle, before signing, so the seal covers it (ADR-084 section 6.1).
cp -X "$SCRIPTS_DIR/uninstall-sync.sh" "$PAYLOAD_ROOT/Applications/NodeSpace.app/Contents/Resources/uninstall-sync.sh"
chmod 755 "$PAYLOAD_ROOT/Applications/NodeSpace.app/Contents/Resources/uninstall-sync.sh"

step "Rendering the LaunchAgent plist from the release configuration"
ns_render_daemon_plist "$PKG_RESOURCES/app.nodespace.daemon.plist" \
    "$PAYLOAD_ROOT/Library/LaunchAgents/app.nodespace.daemon.plist" || exit 1
echo "    ok: label $NS_LAUNCHD_LABEL, three NODESPACED_SYNC_* variables set"

step "Staging the install scripts"
ns_render_template "$PKG_RESOURCES/preinstall" "$STAGED_SCRIPTS/preinstall" \
    "NODESPACE_CORE_VERSION=$CORE_VERSION" || exit 1
cp "$PKG_RESOURCES/postinstall" "$STAGED_SCRIPTS/postinstall"
chmod 755 "$STAGED_SCRIPTS/preinstall" "$STAGED_SCRIPTS/postinstall"
ns_assert_no_placeholders "$STAGED_SCRIPTS/postinstall" || exit 1
for s in preinstall postinstall; do
    bash -n "$STAGED_SCRIPTS/$s" || fail "the $s script does not parse"
done

# ── Sign EVERY executable, wherever it lands, and assert none is left unsigned ─────────────
if [ "$DRY_RUN" = 1 ]; then
    step "Dry run: these executables would be signed (deepest first), then the app bundle"
    ns_list_macho "$PAYLOAD_ROOT" | sed "s|^$PAYLOAD_ROOT|    |"
else
    step "Signing with '$APPLE_SIGNING_IDENTITY'"
    ns_sign_bundle "$PAYLOAD_ROOT/usr/local/bin" "$APPLE_SIGNING_IDENTITY" || exit 1
    ns_sign_bundle "$PAYLOAD_ROOT/Applications/NodeSpace.app" "$APPLE_SIGNING_IDENTITY" || exit 1
    step "Asserting nothing executable in the payload is unsigned"
    ns_assert_all_signed "$PAYLOAD_ROOT/usr/local/bin" || exit 1
    ns_assert_all_signed "$PAYLOAD_ROOT/Applications/NodeSpace.app" || exit 1
fi

# ── Component package ───────────────────────────────────────────────────────────────────────
step "Building the component package"
pkgbuild \
    --root "$PAYLOAD_ROOT" \
    --identifier "com.nodespace.sync.pkg" \
    --version "$PKG_VERSION" \
    --scripts "$STAGED_SCRIPTS" \
    --component-plist "$PKG_RESOURCES/component.plist" \
    --install-location "/" \
    "$COMPONENT_PKG"

# ── Distribution package ────────────────────────────────────────────────────────────────────
step "Building the distribution package"
DIST_XML="$BUILD_DIR/distribution.xml"
ns_render_template "$PKG_RESOURCES/distribution.xml.in" "$DIST_XML" \
    "PKG_VERSION=$PKG_VERSION" "NODESPACE_CORE_VERSION=$CORE_VERSION" || exit 1
/usr/bin/xmllint --noout "$DIST_XML" || fail "the distribution definition is not well-formed XML"

if [ "$DRY_RUN" = 1 ]; then
    productbuild --distribution "$DIST_XML" --package-path "$BUILD_DIR" "$FINAL_PKG"
else
    productbuild --distribution "$DIST_XML" --package-path "$BUILD_DIR" \
        --sign "$APPLE_INSTALLER_IDENTITY" --timestamp "$FINAL_PKG"
fi

# ── Notarize and staple ─────────────────────────────────────────────────────────────────────
if [ "$DRY_RUN" = 1 ]; then
    echo "==> Dry run: skipping notarization"
elif [ "${SKIP_NOTARIZATION:-0}" = 1 ]; then
    echo "==> SKIP_NOTARIZATION=1: the package is signed but NOT notarized and must not be distributed"
else
    step "Notarizing (1-5 minutes)"
    # Capture the submission so a non-Accepted result can pull the notary log: `submit --wait`
    # only prints "status: Invalid" without saying why.
    NOTARY_LOG="$BUILD_DIR/notarytool-submit.txt"
    set +e
    xcrun notarytool submit "$FINAL_PKG" \
        --apple-id "$APPLE_ID" --password "$APPLE_PASSWORD" --team-id "$APPLE_TEAM_ID" \
        --wait 2>&1 | tee "$NOTARY_LOG"
    NOTARY_RC=${PIPESTATUS[0]}
    set -e
    SUBMISSION_ID="$(grep -Eio '[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}' "$NOTARY_LOG" | head -1 || true)"
    NOTARY_STATUS="$(grep -E '^ *status:' "$NOTARY_LOG" | tail -1 | awk '{print $2}' || true)"
    if [ "$NOTARY_STATUS" != "Accepted" ]; then
        echo "==> Notarization did not succeed (status='${NOTARY_STATUS:-unknown}', rc=$NOTARY_RC)."
        if [ -n "$SUBMISSION_ID" ]; then
            xcrun notarytool log "$SUBMISSION_ID" \
                --apple-id "$APPLE_ID" --password "$APPLE_PASSWORD" --team-id "$APPLE_TEAM_ID" || true
        fi
        fail "notarization failed: the signed, un-notarized package is at $FINAL_PKG and must not be distributed"
    fi
    step "Stapling"
    xcrun stapler staple "$FINAL_PKG"
    step "Verifying Gatekeeper"
    spctl --assess --type install --verbose "$FINAL_PKG" || fail "Gatekeeper does not accept $FINAL_PKG"
    echo "    ok: Gatekeeper accepts the package"
fi

echo ""
echo "Package ready: $FINAL_PKG"
if [ "$DRY_RUN" != 1 ]; then
    echo "Publish it as NodeSpace-Sync.pkg (with NodeSpace-Sync.pkg.sha256) in a release v$PKG_VERSION of the public"
    echo "releases repository, then offer it on the Workers with scripts/set-worker-latest-version.ts set"
    echo "(the release workflow does both)."
fi
