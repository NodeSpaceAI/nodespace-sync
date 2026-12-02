# Shared settings for the local end-to-end rig (sourced by the other scripts).
# Everything lives under $E2E (short path: Unix socket limit ~104 chars). No cloud
# credentials are used anywhere; every secret below is a throwaway test value.
# A rig on another port base gets its own directory by default, so it never shares (or `down`s) the default rig's.
export E2E=${E2E:-/private/tmp/e2e$([ "${E2E_PORT_BASE:-55300}" = 55300 ] || echo "-${E2E_PORT_BASE}")}
export PGBIN=/opt/homebrew/opt/postgresql@16/bin
export PATH="$PGBIN:/opt/homebrew/bin:$PATH"
# CLOUD_REPO must be a DETACHED WORKTREE of the cloud repo at origin/main, set explicitly. The rig writes
# cloud-worker/.dev.vars and wrangler.e2e.toml into it, so it must never be your own checkout.
: "${CLOUD_REPO:?set CLOUD_REPO to a detached worktree of the cloud repo at origin/main (the rig writes .dev.vars and wrangler.e2e.toml into it; never point it at your own checkout)}"
[ "$(cd "$CLOUD_REPO" && pwd -P)" != "$(cd "$HOME/nodespace/cloud" 2>/dev/null && pwd -P)" ] || { echo "CLOUD_REPO is your own cloud checkout; use a detached worktree (git worktree add --detach <dir> origin/main)" >&2; return 1 2>/dev/null || exit 1; }
export CLOUD_REPO
# Six consecutive ports from E2E_PORT_BASE (default 55300). A second rig on the same machine takes its own
# base and CLOUD_REPO worktree, e.g. E2E_PORT_BASE=55400 (its directory then defaults to /private/tmp/e2e-55400).
export PGPORT=${E2E_PORT_BASE:-55300} PGSOCK=$E2E/pg/sock
export REST_PORT=$((PGPORT + 1)) AUTH_PORT=$((PGPORT + 2)) WORKER_PORT=$((PGPORT + 3)) RT_PORT=$((PGPORT + 4))
# One local "Supabase": /auth/v1 (fake GoTrue), /rest/v1 (PostgREST), /realtime/v1 (shim) behind one port.
export SUPA_PORT=$((PGPORT + 5))
export SUPA_URL=http://127.0.0.1:$SUPA_PORT
export JWT_SECRET=local-e2e-jwt-secret-not-a-real-secret-0123456789
export ANON_KEY=$(JWT_SECRET=$JWT_SECRET bun "$(dirname "${BASH_SOURCE[0]}")/gen-anon.ts")
export WORKER_ORIGIN=http://127.0.0.1:$WORKER_PORT
psqlc() { psql -h "$PGSOCK" -p $PGPORT -U postgres -X -q -v ON_ERROR_STOP=1 "$@"; }
