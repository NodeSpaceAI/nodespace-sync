#!/usr/bin/env bash
# ──────────────────────────────────────────────────────────────────────────────
# NodeSpace Pro — bump the pinned nodespace-core git revision.
#
# The sync crate depends on nodespace-core (and its sibling crates
# nodespace-daemon / nodespace-agent / nodespace-nlp-engine) by an EXACT git
# revision, pinned in five places across two manifests: Cargo.toml and
# nodespaced-pro/Cargo.toml. Bumping them by hand is an error-prone find-and-
# replace ritual — miss one line and the workspace silently builds two copies of
# core at different revisions. This script advances all five pins atomically and
# refreshes the (tracked) lockfile so the transitive graph is captured.
#
# Usage:
#   scripts/bump-core-rev.sh                 # bump to the current tip of core's main
#   scripts/bump-core-rev.sh <rev|ref>       # bump to an explicit 40-hex rev, or a
#                                            #   branch/tag name (resolved via ls-remote)
#
# The pin is an exact revision on purpose — more reproducible than a moving tag.
# After the bump, review `git diff`, run `cargo test`, then commit both manifests
# and Cargo.lock together.
# ──────────────────────────────────────────────────────────────────────────────
set -euo pipefail

CORE_GIT="https://github.com/NodeSpaceAI/nodespace-core.git"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MANIFESTS=("$REPO_ROOT/Cargo.toml" "$REPO_ROOT/nodespaced-pro/Cargo.toml")

# Resolve the target revision to a full 40-hex commit sha.
target="${1:-main}"
if [[ "$target" =~ ^[0-9a-f]{40}$ ]]; then
  new_rev="$target"
else
  echo "Resolving '$target' on $CORE_GIT ..."
  new_rev="$(git ls-remote "$CORE_GIT" "$target" | awk 'NR==1{print $1}')"
  if [[ -z "$new_rev" ]]; then
    echo "error: could not resolve ref '$target' on core" >&2
    exit 1
  fi
fi

# Every core pin currently shares one revision; capture it for the summary.
old_rev="$(grep -hoE 'nodespace-core\.git", rev = "[0-9a-f]{40}"' "${MANIFESTS[@]}" \
  | head -1 | grep -oE '[0-9a-f]{40}')"

if [[ "$old_rev" == "$new_rev" ]]; then
  echo "core already pinned at $new_rev — nothing to bump."
  exit 0
fi

# Rewrite only lines that pin the core repo by rev, in place. Matching the full
# 'nodespace-core.git", rev = "<40hex>"' pattern avoids touching any unrelated
# git dependency.
for manifest in "${MANIFESTS[@]}"; do
  tmp="$(mktemp)"
  sed -E "s#(nodespace-core\.git\", rev = \")[0-9a-f]{40}(\")#\1${new_rev}\2#g" \
    "$manifest" >"$tmp"
  mv "$tmp" "$manifest"
done

# Refresh the tracked lockfile so the transitive graph matches the new pins.
echo "Updating lockfile ..."
(cd "$REPO_ROOT" && cargo update \
  -p nodespace-core \
  -p nodespace-daemon \
  -p nodespace-agent \
  -p nodespace-nlp-engine)

echo
echo "Bumped core pin:"
echo "  ${old_rev} -> ${new_rev}"
echo "Review 'git diff', run 'cargo test', then commit the manifests and Cargo.lock."
