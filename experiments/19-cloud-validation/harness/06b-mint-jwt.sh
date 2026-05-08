#!/usr/bin/env bash
# Mint an HS256 JWT for #19 item 6b.
# Adds an `id` claim pointing at principals:alice so SurrealDB v3's AUTHENTICATE
# clause can resolve it to the auth record. Carries `held_tags` so we can probe
# whether they appear under $token or $auth in RLS.
#
# Output: JWT to stdout.

set -euo pipefail

SECRET='experiment-secret-do-not-ship-do-not-deploy'

NOW=$(date +%s)
EXP=$((NOW + 3600))

HEADER='{"alg":"HS256","typ":"JWT"}'
PAYLOAD=$(cat <<EOF
{"iss":"sync-experiment","iat":${NOW},"exp":${EXP},"ns":"exp_19","db":"main","ac":"probe_access","id":"principals:alice","held_tags":["jwt-claim:exp:probe"]}
EOF
)

b64url() { python3 -c 'import base64,sys; print(base64.urlsafe_b64encode(sys.stdin.buffer.read()).decode().rstrip("="), end="")'; }

H=$(printf '%s' "$HEADER"  | b64url)
P=$(printf '%s' "$PAYLOAD" | b64url)
SIG=$(printf '%s.%s' "$H" "$P" | openssl dgst -sha256 -mac HMAC -macopt "key:$SECRET" -binary | b64url)

printf '%s.%s.%s\n' "$H" "$P" "$SIG"
