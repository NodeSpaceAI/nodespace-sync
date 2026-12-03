#!/bin/bash
# Local end-to-end rig for the Sync sign-in and sync loop. OPT-IN: nothing here runs in the pre-push gate,
# nothing contacts Supabase, Cloudflare or Google, and no secret is used (all keys are throwaway test values).
#
#   scripts/e2e/run.sh up        scratch Postgres 16 + PostgREST + fake Supabase (auth/rest/realtime) + the real Worker (wrangler dev --local)
#   scripts/e2e/run.sh scenario <sync-repo> <nodespaced-binary>
#                                run the scenario (scenario.ts) against a daemon you built (debug build, via the machine slot wrapper)
#   scripts/e2e/run.sh restart <sync-repo> <nodespaced-binary>
#                                the idle-restart check (restart.ts): a restart of a synced, idle device pushes and journals nothing
#   scripts/e2e/run.sh edges <sync-repo> <nodespaced-binary>
#                                typed edges and restricted collections across two devices (edges.ts)
#   scripts/e2e/run.sh rules <sync-repo> <nodespaced-binary>
#                                the project-before-start play and the property-removal pull on two devices (rules.ts)
#   scripts/e2e/run.sh down      stop everything started here and delete the scratch databases ($E2E/pg, homes, sockets); keeps $E2E/log
#
# Needs: Postgres 16 (brew postgresql@16), PostgREST (brew install postgrest), bun, node + a cached wrangler (npx wrangler),
# cargo with worker-build and the wasm32-unknown-unknown target, a cloud-repo worktree at CLOUD_REPO (detached at origin/main).
# Everything lives under $E2E (default /private/tmp/e2e; keep it short: Unix socket paths are limited to ~104 characters).
# Ports: six from E2E_PORT_BASE (default 55300); a second rig needs its own E2E_PORT_BASE (its E2E then defaults to
# /private/tmp/e2e-<base>) and its own CLOUD_REPO worktree. Every command of that rig needs the same variables.
# The daemon runs with an isolated HOME/NODESPACE_HOME, no model file, a PATH whose `open` only records the sign-in URL
# (so no browser starts) and the sign-in "browser" is scripted (browser.ts). Known rig limits are listed in README.md.
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd); . "$HERE/env.sh" || exit 1
mkdir -p "$E2E/log" "$E2E/drv"
pidf() { echo "$E2E/pids/$1"; }
start_bg() { mkdir -p "$E2E/pids"; name=$1; shift; ( "$@" > "$E2E/log/$name.log" 2>&1 & echo $! > "$(pidf "$name")" ); }
case "${1:-}" in
  up)
    [ -d "$E2E/drv/node_modules/@grpc" ] || (cd "$E2E/drv" && bun add @grpc/grpc-js @grpc/proto-loader >/dev/null)
    "$HERE/db-up.sh" || exit 1
    # PostgREST's config with this rig's ports (postgrest.conf is the template).
    sed -e "s/127\.0\.0\.1:55300\//127.0.0.1:$PGPORT\//" -e "s/^server-port = 55301\$/server-port = $REST_PORT/" "$HERE/postgrest.conf" > "$E2E/postgrest.conf"
    start_bg postgrest postgrest "$E2E/postgrest.conf"
    start_bg supa env SUPA_PORT=$SUPA_PORT REST_PORT=$REST_PORT PGPORT=$PGPORT JWT_SECRET=$JWT_SECRET bun "$HERE/fake-supabase.ts"
    # refuse before backgrounding: a stale .dev.vars the rig did not write must stop `up` at once, not after a 600 s wait
    if [ -f "$CLOUD_REPO/cloud-worker/.dev.vars" ] && ! grep -q '^# e2e-rig generated' "$CLOUD_REPO/cloud-worker/.dev.vars"; then
      echo "refusing: $CLOUD_REPO/cloud-worker/.dev.vars was not written by the rig. Delete the stale file (or use a fresh detached worktree as CLOUD_REPO) and run again." >&2; exit 1
    fi
    start_bg worker "$HERE/worker-up.sh"
    for i in $(seq 1 600); do curl -sf "$WORKER_ORIGIN/healthz" >/dev/null && break; sleep 1; done
    curl -sf "$WORKER_ORIGIN/healthz" >/dev/null && echo "rig is up: Worker $WORKER_ORIGIN, Supabase $SUPA_URL, Postgres 127.0.0.1:$PGPORT" || { echo "Worker did not come up; see $E2E/log/worker.log"; exit 1; }
    ;;
  scenario)
    shift; export SUPA_URL ANON_KEY WORKER_ORIGIN PGPORT JWT_SECRET
    cd "$HERE" && exec bun scenario.ts "$@"
    ;;
  restart)
    # an idle restart pushes nothing and journals nothing (#734, #735); needs a freshly provisioned rig like `scenario`
    shift; export SUPA_URL ANON_KEY WORKER_ORIGIN PGPORT JWT_SECRET
    cd "$HERE" && exec bun restart.ts "$@"
    ;;
  edges)
    # typed edges and restricted collections across two devices (edges.ts); provisions its own workspace, so run `down` and `up` first only if scenario.ts ran
    shift; export SUPA_URL ANON_KEY WORKER_ORIGIN PGPORT JWT_SECRET
    cd "$HERE" && exec bun edges.ts "$@"
    ;;
  rules)
    # the software-project start rule and the removal of a dropped property across two devices (rules.ts); provisions its own workspace
    shift; export SUPA_URL ANON_KEY WORKER_ORIGIN PGPORT JWT_SECRET
    cd "$HERE" && exec bun rules.ts "$@"
    ;;
  down)
    # daemons started by scenario.ts (identified by their scratch socket under $E2E)
    for s in "$E2E"/s-*.sock; do p=$(lsof -t "$s" 2>/dev/null); [ -n "$p" ] && kill $p 2>/dev/null; done
    [ -n "$E2E" ] && [ "$E2E" != / ] || exit 1
    for f in "$E2E"/pids/*; do [ -f "$f" ] && kill "$(cat "$f")" 2>/dev/null; done
    pkill -f "wrangler.*--port $WORKER_PORT" 2>/dev/null; pkill -f "workerd.*$WORKER_PORT" 2>/dev/null
    pg_ctl -D "$E2E/pg/data" -m fast stop 2>/dev/null
    rm -rf "$E2E/pg" "$E2E/pids" "$E2E"/h-* "$E2E"/s-*.sock "$E2E/wrangler-state" "$E2E"/open-*.url "$E2E/postgrest.conf"
    echo "rig stopped; scratch databases removed (logs kept in $E2E/log)"
    ;;
  *) sed -n 2,12p "$0"; exit 2 ;;
esac
