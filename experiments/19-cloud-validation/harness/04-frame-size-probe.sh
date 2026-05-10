#!/usr/bin/env bash
# #19 ITEM 4 — WebSocket message/frame size limit on SurrealDB Cloud.
#
# Insert content of escalating sizes via the WS surreal CLI session. Record
# whether each insert succeeds, the response time, and the failure mode (if any).
# Cleanup at the end.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../../.." && pwd)"
ENV_FILE="${ENV_FILE:-$REPO_ROOT/.env}"
PASS=$(grep '^SURREAL_ROOT_PASSWORD=' "$ENV_FILE" | cut -d= -f2- | sed "s/^'//; s/'$//")
USER=$(grep '^SURREAL_ROOT_USER='     "$ENV_FILE" | cut -d= -f2-)
URL=$(grep '^SURREAL_ENDPOINT_URL='   "$ENV_FILE" | cut -d= -f2- | sed 's|^https://|wss://|; s|/$||')

TS=$(date +%Y%m%d-%H%M%S)
OUT="$SCRIPT_DIR/../transcripts/04-frame-size-${TS}.txt"

# Generate strings of various sizes (in bytes, approximately).
gen() { python3 -c "import sys; sys.stdout.write('x' * $1)"; }

run_one() {
  local label=$1
  local size=$2
  local body
  body=$(gen "$size")
  local start=$(date +%s%N)
  {
    echo "USE NS exp_19 DB main;"
    echo "DEFINE TABLE IF NOT EXISTS frame_probe SCHEMAFULL;"
    echo "DEFINE FIELD IF NOT EXISTS body ON frame_probe TYPE string;"
    echo "CREATE frame_probe CONTENT { body: '${body}' };"
    echo "SELECT count() FROM frame_probe GROUP ALL;"
  } | surreal sql --endpoint "$URL" --user "$USER" --pass "$PASS" --auth-level root --json \
        > "/tmp/frame-${label}.json" 2>&1
  local rc=$?
  local end=$(date +%s%N)
  local ms=$(( (end - start) / 1000000 ))
  local result="OK"
  if [ $rc -ne 0 ] || grep -qiE 'error|errored|too large' "/tmp/frame-${label}.json"; then
    result="FAIL"
  fi
  printf "%-10s  size=%-10s  ms=%-6s  result=%s\n" "$label" "$size" "$ms" "$result" | tee -a "$OUT"
  if [ "$result" = "FAIL" ]; then
    echo "  -- error tail --" | tee -a "$OUT"
    tail -10 "/tmp/frame-${label}.json" | sed 's/^/    /' | tee -a "$OUT"
  fi
  rm -f "/tmp/frame-${label}.json"
}

# Reset
{
  echo "USE NS exp_19 DB main;"
  echo "REMOVE TABLE IF EXISTS frame_probe;"
} | surreal sql --endpoint "$URL" --user "$USER" --pass "$PASS" --auth-level root \
    > /dev/null 2>&1

echo "=== Frame size probe (HTTP transport via wss CLI) ===" | tee "$OUT"
run_one "10kb"  10240
run_one "100kb" 102400
run_one "500kb" 524288
run_one "1mb"   1048576
run_one "2mb"   2097152
run_one "5mb"   5242880
run_one "10mb"  10485760

# Cleanup
{
  echo "USE NS exp_19 DB main;"
  echo "REMOVE TABLE IF EXISTS frame_probe;"
} | surreal sql --endpoint "$URL" --user "$USER" --pass "$PASS" --auth-level root \
    > /dev/null 2>&1

echo "=== Done. Transcript: $OUT ==="
