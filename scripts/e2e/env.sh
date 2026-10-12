# Shared settings for the local end-to-end rig (sourced by the other scripts).
# Everything lives under $E2E (short path: Unix socket limit ~104 chars). No cloud
# credentials are used anywhere; every secret below is a throwaway test value.
export E2E=${E2E:-/private/tmp/e2e}
export PGBIN=/opt/homebrew/opt/postgresql@16/bin
export PATH="$PGBIN:/opt/homebrew/bin:$PATH"
export CLOUD_REPO=${CLOUD_REPO:-$HOME/nodespace/cloud}   # a checkout/worktree of the cloud repo at origin/main
# Six consecutive ports from E2E_PORT_BASE (default 55300). A second rig on the same machine takes its own
# E2E directory and base, e.g. E2E=/private/tmp/e2u E2E_PORT_BASE=55400.
B=${E2E_PORT_BASE:-55300}
export PGPORT=$B PGSOCK=$E2E/pg/sock
export REST_PORT=$((B + 1)) AUTH_PORT=$((B + 2)) WORKER_PORT=$((B + 3)) RT_PORT=$((B + 4))
# One local "Supabase": /auth/v1 (fake GoTrue), /rest/v1 (PostgREST), /realtime/v1 (shim) behind one port.
export SUPA_PORT=$((B + 5))
export SUPA_URL=http://127.0.0.1:$SUPA_PORT
export JWT_SECRET=local-e2e-jwt-secret-not-a-real-secret-0123456789
export ANON_KEY=$(JWT_SECRET=$JWT_SECRET bun "$(dirname "${BASH_SOURCE[0]}")/gen-anon.ts")
export WORKER_ORIGIN=http://127.0.0.1:$WORKER_PORT
psqlc() { psql -h "$PGSOCK" -p $PGPORT -U postgres -X -q -v ON_ERROR_STOP=1 "$@"; }
