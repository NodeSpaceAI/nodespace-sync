#!/usr/bin/env bash
# Mint an HS256 JWT for #19 item 6 (probes $auth vs $token).
# Outputs the JWT to stdout so it can be passed to `surreal sql --token <JWT>`.
#
# Requires: openssl (for HMAC signing), python3 or jq (for base64url).

set -euo pipefail

SECRET='experiment-secret-do-not-ship-do-not-deploy'

# Header
HEADER='{"alg":"HS256","typ":"JWT"}'
# Payload — ns/db scope a TYPE JWT access; ac is the access name; held_tags is
# the claim our RLS reads.
NOW=$(date +%s)
EXP=$((NOW + 3600))
PAYLOAD=$(cat <<EOF
{"iss":"sync-experiment","iat":${NOW},"exp":${EXP},"ns":"exp_19","db":"main","ac":"probe_access","sub":"experiment-user","held_tags":["exp:probe"]}
EOF
)

b64url() {
  # base64url, no padding
  python3 -c 'import base64,sys; print(base64.urlsafe_b64encode(sys.stdin.buffer.read()).decode().rstrip("="), end="")'
}

H_B64=$(printf '%s' "$HEADER"  | b64url)
P_B64=$(printf '%s' "$PAYLOAD" | b64url)
SIG=$(printf '%s.%s' "$H_B64" "$P_B64" | openssl dgst -sha256 -mac HMAC -macopt "key:$SECRET" -binary | b64url)

printf '%s.%s.%s\n' "$H_B64" "$P_B64" "$SIG"
