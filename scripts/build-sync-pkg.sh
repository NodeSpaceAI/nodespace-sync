#!/bin/bash
# build-sync-pkg.sh — build the NodeSpace Sync macOS installer (ADR-084 section 3.2,
# architecture/installer-distribution.md). Input: the app bundle that build-sync-app.sh produced
# (PROFILE=release bun run build:app). Output: one flat, signed and notarized .pkg, Apple
# Silicon only, that installs over core's app:
#
#   /Applications/NodeSpace.app                          the Sync app (NodeSpaceProduct = sync);
#                                                        postinstall gives it to the installing user
#   /usr/local/bin/nodespaced                            the root-owned launcher
#                                                        (pkg-resources/nodespaced-launcher): runs
#                                                        the bundle's daemon only for the bundle's
#                                                        owner, or for anyone when it is root's
#   /usr/local/bin/nodespace,                            relative symlinks into the bundle
#     nodespace-skill-installer, skill                   (Contents/MacOS and
#                                                        Contents/Resources/resources/skill): the
#                                                        CLI, and what `nodespace skill ...` looks
#                                                        for beside it
#   /Library/Application Support/NodeSpace/              the uninstaller, root-owned, outside the
#     uninstall-sync.sh                                  bundle so the app can run it as
#                                                        administrator (it refuses a script the
#                                                        person can change)
#   /Library/LaunchAgents/app.nodespace.daemon.plist     the shared label, nodespaced --tray,
#                                                        KeepAlive { SuccessfulExit = false }, and the
#                                                        three NODESPACED_SYNC_* variables
#
# Everything that runs is inside the bundle, and the bundle belongs to the person who installed it,
# so the app can replace it with a newer verified bundle without administrator rights; only the
# LaunchAgent, the launcher, the symlinks and the uninstaller live outside it, and they do not
# change between releases.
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
#   PKG_VERSION        the Sync release version  default: version in app/Cargo.toml
#   PKG_BUILD_DIR / PKG_OUTPUT_DIR   default target/pkg-build, target/pkg-output
#
# Signing (required unless --dry-run; this script never produces an unsigned distributable):
#   APPLE_SIGNING_IDENTITY    "Developer ID Application: ... (TEAMID)": every executable and the app
#   APPLE_INSTALLER_IDENTITY  "Developer ID Installer: ... (TEAMID)": the .pkg (productbuild --sign)
#   APPLE_ID / APPLE_PASSWORD / APPLE_TEAM_ID   notarization (unless SKIP_NOTARIZATION=1, which
#                                               leaves a package that is not distributable)
#   The installer identity's team is built into the updater's root step, which installs only
#   packages signed by that team.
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
# The Developer ID team the updater's root step accepts packages from: the team of the identity
# that signs this package (a dry run: APPLE_TEAM_ID, or none, and its step refuses every package).
if [ "$DRY_RUN" != 1 ]; then
    [[ "$APPLE_INSTALLER_IDENTITY" =~ \(([A-Z0-9]{10})\)$ ]] || fail "APPLE_INSTALLER_IDENTITY does not end in a (TEAMID)"
    UPDATE_TEAM_ID="${BASH_REMATCH[1]}"
else
    UPDATE_TEAM_ID="${APPLE_TEAM_ID:-}"
    [ -z "$UPDATE_TEAM_ID" ] || [[ "$UPDATE_TEAM_ID" =~ ^[A-Z0-9]{10}$ ]] || fail "APPLE_TEAM_ID must be a 10-character Developer ID team (got '${UPDATE_TEAM_ID}')"
fi
ns_resolve_release_config || exit 1
echo "    team    : ${UPDATE_TEAM_ID:-none (the update step installs nothing)}"
echo "    host    : $NS_HOST"
echo "    supabase: $NS_SUPABASE_URL"

step "Checking the app bundle"
ns_check_app_bundle "$TAURI_APP_PATH" "$PKG_VERSION" || exit 1
ns_check_bundled_model "$TAURI_APP_PATH" || exit 1
# The team the app checks updates against must be the team that signs this package.
ns_check_release_team "$TAURI_APP_PATH" "$UPDATE_TEAM_ID" || exit 1
CORE_VERSION="$(ns_plist_value "$TAURI_APP_PATH" NodeSpaceCoreVersion)"
BUNDLE_DAEMON="$TAURI_APP_PATH/Contents/MacOS/$DAEMON_BIN_NAME"
BUNDLE_CLI="$TAURI_APP_PATH/Contents/MacOS/nodespace"
# The app installs its own updates through this helper; a bundle without it never updates.
BUNDLE_HELPER="$TAURI_APP_PATH/Contents/MacOS/nodespace-update-helper"
for bin in "$BUNDLE_DAEMON" "$BUNDLE_CLI" "$BUNDLE_HELPER"; do
    [ -s "$bin" ] || fail "binary not found: $bin"
    ns_is_macho "$bin" || fail "not a Mach-O executable: $bin"
done
ns_assert_arm64_only "$TAURI_APP_PATH" || exit 1
# The sidecar name is shared with core's daemon, so make sure the staged binary really is the
# Sync build and not a leftover core one. It is the build's own binary and prints one word.
STAGED_PRODUCT="$("$BUNDLE_DAEMON" --edition 2>/dev/null || true)"
[ "$STAGED_PRODUCT" = "sync" ] || fail "$BUNDLE_DAEMON reports product '${STAGED_PRODUCT:-none}', expected 'sync' (a stale core daemon?)"

# ── Assemble the payload ────────────────────────────────────────────────────────────────────
step "Assembling the payload"
rm -rf "$BUILD_DIR"
UNINSTALLER_DIR="$PAYLOAD_ROOT/Library/Application Support/NodeSpace"
mkdir -p "$PAYLOAD_ROOT/usr/local/bin" "$PAYLOAD_ROOT/Applications" "$PAYLOAD_ROOT/Library/LaunchAgents" "$UNINSTALLER_DIR" "$STAGED_SCRIPTS" "$OUTPUT_DIR"
# ditto keeps symlinks and modes; the app is copied so signing never touches the build output.
ditto --norsrc --noextattr --noqtn "$TAURI_APP_PATH" "$PAYLOAD_ROOT/Applications/NodeSpace.app"
# The app's executables must be executable on the target (a CI artifact round trip can drop the bit).
chmod 755 "$PAYLOAD_ROOT/Applications/NodeSpace.app/Contents/MacOS/"*
# /usr/local/bin: the daemon's launcher, which the LaunchAgent runs (the same file in every
# release), and symlinks into the bundle for the CLI and the skill installer and skill the CLI
# looks for beside itself (see ns_link_bundle_tools).
cp -X "$PKG_RESOURCES/nodespaced-launcher" "$PAYLOAD_ROOT/usr/local/bin/nodespaced"
chmod 755 "$PAYLOAD_ROOT/usr/local/bin/nodespaced"
ns_link_bundle_tools "$PAYLOAD_ROOT/Applications/NodeSpace.app" "$PAYLOAD_ROOT/usr/local/bin" "../../../Applications/NodeSpace.app" || exit 1
# The uninstaller ships outside the bundle, root-owned like the rest of the payload: the app runs
# it as administrator only when root owns it and every directory above it (ADR-084 section 6.1),
# and the bundle belongs to the person.
cp -X "$SCRIPTS_DIR/uninstall-sync.sh" "$UNINSTALLER_DIR/uninstall-sync.sh"
chmod 755 "$UNINSTALLER_DIR/uninstall-sync.sh"
# What the app's updater runs as root when an update needs the installer: root-owned, beside the
# uninstaller and under the same rule, never in the person's bundle.
# It installs only packages signed by this release's Developer ID team, built in here.
ns_render_template "$PKG_RESOURCES/install-update" "$UNINSTALLER_DIR/install-update.sh" \
    "NODESPACE_TEAM_ID=$UPDATE_TEAM_ID" || exit 1
chmod 755 "$UNINSTALLER_DIR/install-update.sh"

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

# The app's updater swaps the bundle (running no install script) only when this stamp equals the
# one the Mac's release installed: it records everything the package puts outside the bundle.
# Each line is tab-separated, sorted:
#   script <name> <sha256>                       each install script
#   entry <path> <mode> <uid> <gid> <content>    each payload entry outside the app, its mode and
#                                                owner as the bill of materials records them;
#                                                content: sha256:<hex>, link:<target> or dir
# The stamp itself is the one entry it leaves out. The modes and owners come from the bill of
# materials of a package built from the payload without the app (pkgbuild decides them).
step "Stamping what the package installs outside the bundle"
INSTALL_STAMP="$UNINSTALLER_DIR/install-stamp"
OUTSIDE_ROOT="$BUILD_DIR/outside-root"
OUTSIDE_PKG="$BUILD_DIR/outside.pkg"
OUTSIDE_EXPANDED="$BUILD_DIR/outside-expanded"
rm -rf "$OUTSIDE_ROOT" "$OUTSIDE_PKG" "$OUTSIDE_EXPANDED"
mkdir -p "$OUTSIDE_ROOT"
# cpio will not write through a symlink in the destination path (/var is one), so give it the real path.
OUTSIDE_ROOT="$(cd "$OUTSIDE_ROOT" && pwd -P)"
CPIO_ERR="$BUILD_DIR/outside-cpio.err"
(cd "$PAYLOAD_ROOT" && find . -path ./Applications/NodeSpace.app -prune -o -print | cpio -pdm --quiet "$OUTSIDE_ROOT") 2> "$CPIO_ERR" \
    && [ ! -s "$CPIO_ERR" ] || { cat "$CPIO_ERR" >&2; fail "could not copy the payload outside the bundle"; }
rm -f "$CPIO_ERR"
pkgbuild --quiet --root "$OUTSIDE_ROOT" --identifier "com.nodespace.sync.stamp" --version "$PKG_VERSION" \
    --install-location "/" "$OUTSIDE_PKG" >/dev/null || fail "could not build the stamp's bill of materials"
pkgutil --expand "$OUTSIDE_PKG" "$OUTSIDE_EXPANDED" || fail "could not read the stamp's bill of materials"
ns_install_stamp "$STAGED_SCRIPTS" "$PAYLOAD_ROOT" "$OUTSIDE_EXPANDED/Bom" > "$INSTALL_STAMP" \
    || fail "could not stamp what the package installs outside the bundle"
chmod 644 "$INSTALL_STAMP"
# Every path the payload puts outside the bundle is in the stamp (a short bill of materials would
# leave a change out of it).
STAMPED="$(awk -F'\t' '$1 == "entry" { print $2 }' "$INSTALL_STAMP" | LC_ALL=C sort)"
EXPECTED="$(cd "$PAYLOAD_ROOT" && find . \( -path ./Applications/NodeSpace.app -o -name '._*' \) -prune -o -print \
    | sed 's|^\./||' | grep -v -e '^\.$' -e '^Library/Application Support/NodeSpace/install-stamp$' | LC_ALL=C sort)"
[ "$STAMPED" = "$EXPECTED" ] || fail "the stamp does not list every payload entry outside the bundle"
rm -rf "$OUTSIDE_ROOT" "$OUTSIDE_PKG" "$OUTSIDE_EXPANDED"

# ── Sign EVERY executable, wherever it lands, and assert none is left unsigned ─────────────
if [ "$DRY_RUN" = 1 ]; then
    step "Dry run: these executables would be signed (deepest first), then the app bundle"
    ns_list_macho "$PAYLOAD_ROOT" | sed "s|^$PAYLOAD_ROOT|    |"
else
    step "Signing with '$APPLE_SIGNING_IDENTITY'"
    ns_sign_bundle "$PAYLOAD_ROOT/Applications/NodeSpace.app" "$APPLE_SIGNING_IDENTITY" || exit 1
    step "Asserting nothing executable in the payload is unsigned"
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
