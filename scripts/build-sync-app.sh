#!/bin/bash
# Builds the NodeSpace Sync app bundle for local use: UNSIGNED, UNNOTARIZED, a debug build by
# default. COMPILES AND BUNDLES ONLY: nothing here launches the app or the daemon, and nothing
# touches /Applications, ~/Library/LaunchAgents or ~/.nodespace. (Signing and notarization
# belong to the installer pipeline: build-sync-pkg.sh.)
#
#   bun run build:app                       # debug .app under target/debug/bundle/macos/
#   PROFILE=release bun run build:app       # a release-profile bundle (needs the staged model and
#                                           #   the release configuration below)
#   CORE_RELEASE=v0.3.4 bun run build:app   # take the CLI and skill installer from that core
#                                           #   release when the pin is not at a release tag
#
# The assembly (ADR-082 section 1): this repo's app crate depends on core's app library by
# git revision; core's frontend is built in the pinned core checkout <repo>/.core with the Sync
# frontend injected through NODESPACE_EXTENSIONS; the Sync daemon is staged as core's
# `binaries/nodespaced` sidecar and the update helper as `binaries/nodespace-update-helper`; core's CLI and skill installer are fetched from core's
# release. Needs: bun, rustc/cargo, and a clone of nodespace-core checked out at the revision
# in Cargo.toml at <repo>/.core:
#
#   git clone https://github.com/NodeSpaceAI/nodespace-core.git .core
#   git -C .core -c core.hooksPath=/dev/null checkout "$(grep -m1 -o 'rev = "[0-9a-f]*"' Cargo.toml | cut -d'"' -f2)"
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CORE="$REPO/.core"
PROFILE="${PROFILE:-debug}"
case "$PROFILE" in
  debug) CARGO_PROFILE_FLAG=""; TAURI_PROFILE_FLAG="--debug" ;;
  release) CARGO_PROFILE_FLAG="--release"; TAURI_PROFILE_FLAG="" ;;
  *) echo "PROFILE must be debug or release, got '$PROFILE'" >&2; exit 2 ;;
esac
# A release bundle bakes the same release configuration the installer's launchd plist carries
# (scripts/build-sync-pkg.sh), because the app registers the daemon itself on first launch and
# that registration needs the same values: SYNC_SUPABASE_URL, SYNC_ANON_KEY and optionally
# SYNC_HOST (default sync.nodespace.ai). A missing or malformed value fails the build here, not
# after a long compile.
if [ "$PROFILE" = release ]; then
  # shellcheck source=pkg-lib.sh
  source "$REPO/scripts/pkg-lib.sh"
  ns_resolve_release_config || exit 1
  export NODESPACED_SYNC_SUPABASE_URL="$NS_SUPABASE_URL" NODESPACED_SYNC_ANON_KEY="$NS_ANON_KEY" NODESPACED_SYNC_HOST="$NS_HOST"
  # A release bundle ships the embedding model: fail before the long compile if it is not staged
  # (ns_stage_model_dir checks it again when staging; this is the early fail-fast).
  ns_require_model_in "$REPO/app/resources/models" "the staged models directory" || exit 1
  # The app installs its own updates only from packages signed by this Developer ID team
  # (app/src/update_installer.rs); it is compiled in, so a release bundle without it would never update.
  [[ "${NODESPACE_RELEASE_TEAM_ID:-}" =~ ^[A-Z0-9]{10}$ ]] || { echo "error: NODESPACE_RELEASE_TEAM_ID must be the release's 10-character Developer ID team" >&2; exit 1; }
  export NODESPACE_RELEASE_TEAM_ID
fi
TRIPLE="$(rustc -vV | sed -n 's/^host: //p')"
START=$SECONDS
LAST=$SECONDS
# Prints the step and, once it has finished, how long the previous one took.
# Unsigned means unsigned: tauri build signs and notarizes when these are set in the caller's shell.
unset APPLE_SIGNING_IDENTITY APPLE_CERTIFICATE APPLE_CERTIFICATE_PASSWORD APPLE_ID APPLE_PASSWORD APPLE_TEAM_ID APPLE_API_KEY APPLE_API_ISSUER APPLE_API_KEY_PATH
step() { printf '\n==> %s  [%ss since start; previous step %ss]\n' "$1" "$((SECONDS - START))" "$((SECONDS - LAST))"; LAST=$SECONDS; }

[ -d "$CORE/.git" ] || { echo "error: $CORE is not a core checkout; see the header of this script" >&2; exit 1; }

step "checks: the pin, the generated config, the lockfile, the frontend imports"
# Refuses a core checkout that is not at the pin, and a committed config that is not what
# core's config at the pin generates (regenerate with: bun scripts/gen-sync-tauri-conf.ts).
bun "$REPO/scripts/gen-sync-tauri-conf.ts" --check
bun "$REPO/scripts/check-core-lock-alignment.ts"
bun "$REPO/scripts/check-sync-frontend-imports.ts"

step "core's frontend, with the Sync extension"
# --ignore-scripts: core's `prepare` installs its own Rust tooling into the checkout and wires its
# git hooks, neither of which this build uses.
(cd "$CORE" && bun install --frozen-lockfile --ignore-scripts)
(cd "$CORE/packages/desktop-app" && NODESPACE_EXTENSIONS="$REPO/app/frontend/index.ts" bun run build)

step "core's CLI and skill installer, from core's release"
FETCH_ARGS=()
[ -n "${CORE_RELEASE:-}" ] && FETCH_ARGS+=(--release "$CORE_RELEASE")
# A release-profile build must use the pin's own release; only a debug build may take another.
[ "$PROFILE" = debug ] && FETCH_ARGS+=(--allow-other-release)
bun "$REPO/scripts/fetch-core-artifacts.ts" ${FETCH_ARGS[@]+"${FETCH_ARGS[@]}"}

step "the Sync daemon, staged as core's nodespaced sidecar"
(cd "$REPO" && cargo build $CARGO_PROFILE_FLAG -p nodespaced-sync --bin nodespaced)
mkdir -p "$REPO/app/binaries"
cp "$REPO/target/$PROFILE/nodespaced" "$REPO/app/binaries/nodespaced-$TRIPLE"
chmod +x "$REPO/app/binaries/nodespaced-$TRIPLE"

step "the update helper, staged as the nodespace-update-helper sidecar"
(cd "$REPO" && cargo build $CARGO_PROFILE_FLAG -p nodespace-sync-update --bin nodespace-update-helper)
cp "$REPO/target/$PROFILE/nodespace-update-helper" "$REPO/app/binaries/nodespace-update-helper-$TRIPLE"
chmod +x "$REPO/app/binaries/nodespace-update-helper-$TRIPLE"

# The embedding model is not staged by this script (a release build stages it from the model
# store). The bundler fails on core's `resources/models/**/*` entry when nothing matches it, so a
# DEBUG build with no model stages one marker file; it is not a model: the app finds no model and
# the bundle is for inspection only. A release build must already have the real model staged.
source "$REPO/scripts/pkg-lib.sh"
ns_stage_model_dir "$REPO/app/resources/models" "$PROFILE" || exit 1

step "the .app bundle ($PROFILE)"
# The Tauri CLI comes from core's node_modules, so it is the version core's lock was built with.
(cd "$REPO/app" && "$CORE/node_modules/.bin/tauri" build $TAURI_PROFILE_FLAG --bundles app)

APP="$REPO/target/$PROFILE/bundle/macos/NodeSpace.app"
# A release bundle records the team its updater was built for, so the package build can refuse a
# bundle whose team is not the one that signs the package (ns_check_release_team).
if [ "$PROFILE" = release ]; then
  /usr/bin/plutil -replace NodeSpaceReleaseTeam -string "$NODESPACE_RELEASE_TEAM_ID" "$APP/Contents/Info.plist"
fi
echo
echo "built in $((SECONDS - START))s (last step $((SECONDS - LAST))s)"
echo "bundle: $APP"
[ -d "$APP" ] && du -sh "$APP" && ls "$APP/Contents/MacOS"
