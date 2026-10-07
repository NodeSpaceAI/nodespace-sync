#!/bin/bash
# Spike #531: assemble the minimal NodeSpace Sync app bundle from a pinned core
# checkout (ADR-082 section 1a, "overlay"). COMPILE AND BUNDLE ONLY: this script
# never launches the app.
#
#   CORE=<checkout of the pinned core rev> bash scripts/build-sync-app.sh
#
# Steps: (1) verify the checkout is the pinned rev and generate app/tauri.conf.json;
# (2) build core's frontend with the Sync extension injected through
# NODESPACE_EXTENSIONS; (3) build and stage the sidecars; (4) bundle the .app.
set -euo pipefail
REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CORE="${CORE:?set CORE to a checkout of the pinned core rev}"
TRIPLE="$(rustc -vV | sed -n 's/host: //p')"
PROFILE_FLAG="${PROFILE_FLAG:---debug}"   # --debug (default for the spike) or empty for release
PROFILE_DIR="debug"; [ -z "$PROFILE_FLAG" ] && PROFILE_DIR="release"

# (1) pin check + generated config (committed; CI regenerates and diffs it).
#     The pinned checkout is expected at <repo>/.core (clone or symlink).
[ "$(cd "$CORE" && pwd -P)" = "$(cd "$REPO/.core" && pwd -P)" ] || { echo "CORE must be <repo>/.core"; exit 1; }
bun "$REPO/scripts/gen-sync-tauri-conf.ts" "$CORE"
mkdir -p "$REPO/app/binaries" "$REPO/app/resources/models" "$REPO/app/resources/skill"

# (2) core's frontend, with the Sync extension as the build input.
( cd "$CORE/packages/desktop-app" \
  && NODESPACE_EXTENSIONS="$REPO/app/frontend/index.ts" bun run build )

# (3) sidecars. The Sync daemon is built here; core's CLI is built in the core checkout.
CARGO_PROFILE=""; [ -z "$PROFILE_FLAG" ] && CARGO_PROFILE="--release"
( cd "$REPO" && cargo build $CARGO_PROFILE -p nodespaced-sync --bin nodespaced-sync )
cp "$REPO/target/$PROFILE_DIR/nodespaced-sync" "$REPO/app/binaries/nodespaced-sync-$TRIPLE"
chmod +x "$REPO/app/binaries/nodespaced-sync-$TRIPLE"

# (4) bundle: the Tauri CLI comes from core's node_modules; run it in the app crate dir.
( cd "$REPO/app" && "$CORE/node_modules/.bin/tauri" build $PROFILE_FLAG --bundles app )
echo "bundle: $REPO/target/$PROFILE_DIR/bundle/macos/"
