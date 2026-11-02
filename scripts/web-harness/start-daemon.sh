#!/bin/bash
# Starts a DEBUG-build nodespaced for web mode, in the foreground, in an isolated scratch home. It never touches the real
# ~/.nodespace, launchd or /Applications, and it can never open a browser on this Mac's screen: `open` is a shim that only
# writes the sign-in URL to a file, which the web bridge shows in YOUR browser.
#
#   NODESPACED_SYNC_HOST=... NODESPACED_SYNC_SUPABASE_URL=... NODESPACED_SYNC_ANON_KEY=... \
#     scripts/web-harness/start-daemon.sh [path/to/nodespaced]
#
# Environment: NODESPACED_SYNC_HOST, NODESPACED_SYNC_SUPABASE_URL, NODESPACED_SYNC_ANON_KEY (required);
#   WEB_HARNESS_DIR (default /private/tmp/nswh-<uid>, short: Unix socket paths are limited to ~104 characters),
#   WEB_HARNESS_SIGNIN_PORT (default 47301; must match `bun run web-harness --signin-port`),
#   WEB_HARNESS_ENV_FILE: a file holding the three NODESPACED_SYNC_* lines (the output of the cloud repo's
#   `bun scripts/dev-environment.ts daemon-env`); only those three keys are read, nothing is sourced.
set -euo pipefail
BIN=${1:-$(cd "$(dirname "$0")/../.." && pwd)/target/debug/nodespaced}
DIR=${WEB_HARNESS_DIR:-/private/tmp/nswh-$(id -u)}
PORT=${WEB_HARNESS_SIGNIN_PORT:-47301}
if [ -n "${WEB_HARNESS_ENV_FILE:-}" ]; then
  [ -r "$WEB_HARNESS_ENV_FILE" ] || { echo "start-daemon: cannot read $WEB_HARNESS_ENV_FILE" >&2; exit 2; }
  while IFS= read -r line; do
    case "$line" in
      NODESPACED_SYNC_HOST=*) NODESPACED_SYNC_HOST=${line#*=};;
      NODESPACED_SYNC_SUPABASE_URL=*) NODESPACED_SYNC_SUPABASE_URL=${line#*=};;
      NODESPACED_SYNC_ANON_KEY=*) NODESPACED_SYNC_ANON_KEY=${line#*=};;
    esac
  done < "$WEB_HARNESS_ENV_FILE"
fi
for v in NODESPACED_SYNC_HOST NODESPACED_SYNC_SUPABASE_URL NODESPACED_SYNC_ANON_KEY; do
  [ -n "${!v:-}" ] || { echo "start-daemon: $v is not set" >&2; exit 2; }
done
[ -x "$BIN" ] || { echo "start-daemon: $BIN is not an executable (build: cargo build -p nodespaced-sync)" >&2; exit 2; }
REAL=$(realpath "$BIN")
case "$REAL" in */debug/*) ;; *) echo "start-daemon: $REAL is not under a debug/ build directory (cargo build -p nodespaced-sync)" >&2; exit 2;; esac
case "$REAL" in */release/*|*.app/*) echo "start-daemon: use a debug build from cargo build, not a release or bundled daemon" >&2; exit 2;; esac
# Examine the final component as written (a trailing slash would resolve a link), and refuse a parent that another user
# controls: root-owned parents (the system temp directory, /tmp and /var links) are fine, anything else must be ours.
case "$DIR" in /*) ;; *) DIR=$PWD/$DIR;; esac
while [ "$DIR" != / ] && [ "${DIR%/}" != "$DIR" ]; do DIR=${DIR%/}; done
# Empty when the entry cannot be examined (an ancestor without search permission): the check below then refuses with its message.
owner_of() { ls -ldn "$1" 2>/dev/null | awk '{print $3}' || true; }
ME=$(id -u)
p=$DIR
while [ "$p" != / ]; do
  p=$(dirname "$p")
  if [ -L "$p" ]; then
    o=$(owner_of "$p")
    { [ "$o" = 0 ] || [ "$o" = "$ME" ]; } || { echo "start-daemon: $p, a parent of $DIR, is a symbolic link owned by another user; pick another WEB_HARNESS_DIR" >&2; exit 2; }
  fi
  if [ -e "$p" ]; then
    o=$(owner_of "$p/.")
    { [ "$o" = 0 ] || [ "$o" = "$ME" ]; } || { echo "start-daemon: $p, a parent of $DIR, is owned by another user; pick another WEB_HARNESS_DIR" >&2; exit 2; }
  fi
done
umask 077
mkdir -p "$DIR"
[ ! -L "$DIR" ] && [ -d "$DIR" ] && [ -O "$DIR" ] || { echo "start-daemon: $DIR is not a plain directory owned by you (symbolic link or another user's); pick another WEB_HARNESS_DIR" >&2; exit 2; }
chmod 700 "$DIR"
mkdir -p "$DIR/home" "$DIR/shim"
chmod 700 "$DIR" "$DIR/home" "$DIR/shim"
cat > "$DIR/shim/open" <<SHIM
#!/bin/sh
# web mode: never open a browser here; hand the URL to the web bridge
printf '%s\n' "\$1" > "$DIR/open.url.tmp" && mv "$DIR/open.url.tmp" "$DIR/open.url"
SHIM
chmod 755 "$DIR/shim/open"
rm -f "$DIR/d.sock" "$DIR/open.url"
echo "daemon: socket $DIR/d.sock, sign-in port $PORT, home $DIR/home (scratch)" >&2
exec env -i PATH="$DIR/shim:/usr/bin:/bin" HOME="$DIR/home" NODESPACE_HOME="$DIR/home" \
  NODESPACED_SOCKET="$DIR/d.sock" NODESPACED_MODEL_PATH="$DIR/home/no-model.gguf" \
  NODESPACED_SYNC_LOOPBACK_PORT="$PORT" \
  NODESPACED_SYNC_HOST="$NODESPACED_SYNC_HOST" NODESPACED_SYNC_SUPABASE_URL="$NODESPACED_SYNC_SUPABASE_URL" \
  NODESPACED_SYNC_ANON_KEY="$NODESPACED_SYNC_ANON_KEY" RUST_LOG="${RUST_LOG:-info,nodespace_sync=debug,nodespaced=debug}" \
  "$BIN"
