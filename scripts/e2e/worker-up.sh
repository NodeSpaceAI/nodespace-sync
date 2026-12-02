#!/bin/bash
# worker-up.sh: run the REAL cloud Worker (cloud-worker/, Rust/WASM) locally with
# `wrangler dev --local` (miniflare: local KV + rate-limit bindings, no Cloudflare account).
# Needs: wrangler (cached npx copy or on PATH), worker-build + the wasm32 target (cargo).
# The Worker's Supabase URL points at the local fake Supabase (fake-supabase.ts); all secrets are
# throwaway test values written to the git-ignored cloud-worker/.dev.vars. wrangler.toml itself is not
# edited: a local config copy drops the custom-domain route, account id and the build hook.
set -euo pipefail
. "$(dirname "$0")/env.sh"
W=$CLOUD_REPO/cloud-worker
WRANGLER=${WRANGLER:-$(ls "$HOME"/.npm/_npx/*/node_modules/.bin/wrangler 2>/dev/null | head -1 || true)}
[ -x "${WRANGLER:-}" ] || WRANGLER=$(command -v wrangler)
export WRANGLER_SEND_METRICS=false
if [ ! -f "$W/build/worker/shim.mjs" ]; then
  (cd "$W" && CARGO_TARGET_DIR=$E2E/wtarget worker-build --release)
fi
if [ -f "$W/.dev.vars" ] && ! grep -q '^# e2e-rig generated' "$W/.dev.vars"; then
  echo "refusing to overwrite $W/.dev.vars: it was not written by the rig. Delete the stale file and run again (CLOUD_REPO must be a detached worktree, not your own checkout)" >&2; exit 1
fi
cat > "$W/.dev.vars" <<VARS
# e2e-rig generated
SUPABASE_URL = "$SUPA_URL"
SUPABASE_ANON_KEY = "$ANON_KEY"
SUPABASE_PROJECT_REF = "e2eprojectref"
SUPABASE_MANAGEMENT_TOKEN = "unused-in-the-rig"
PROVISION_SECRET = "e2e-provision-secret-not-real"
ATTEMPT_COOKIE_SECRET = "e2e-attempt-cookie-secret-0123456789abcdef"
SESSION_ENCRYPTION_KEY = "e2e-session-encryption-key-0123456789abcdef"
PROVIDER_SIGNIN = "on"
ENABLED_PROVIDERS = "google"
PUBLIC_ORIGIN = "$WORKER_ORIGIN"
VARS
python3 - "$W" <<'PY'
import re,sys
w=sys.argv[1]; s=open(w+"/wrangler.toml").read()
s=re.sub(r'(?m)^account_id.*\n','',s)
s=re.sub(r'\[build\]\ncommand = "[^"]*"\n','',s)
s=re.sub(r'\[\[routes\]\][^\[]*','',s)
open(w+"/wrangler.e2e.toml","w").write(s)
PY
cd "$W"
exec "$WRANGLER" dev --local --config wrangler.e2e.toml --ip 127.0.0.1 --port "$WORKER_PORT" --persist-to "$E2E/wrangler-state"
