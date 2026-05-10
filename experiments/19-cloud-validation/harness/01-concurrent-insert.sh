#!/usr/bin/env bash
# #19 ITEM 1 — concurrent-write monotonicity test for sync_seq.
#
# Fires N=3 concurrent inserter processes, each inserting K=20 rows into
# node_a (Option A: sequence::nextval) and node_c (Option C: time::micros).
# After they all finish, queries the rows ordered by sync_seq and checks
# strict monotonicity (no duplicates, no out-of-order values).
#
# Outputs: writes a transcript and prints PASS/FAIL per option.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../../.." && pwd)"
ENV_FILE="${ENV_FILE:-$REPO_ROOT/.env}"
PASS=$(grep '^SURREAL_ROOT_PASSWORD=' "$ENV_FILE" | cut -d= -f2- | sed "s/^'//; s/'$//")
USER=$(grep '^SURREAL_ROOT_USER='     "$ENV_FILE" | cut -d= -f2-)
URL=$(grep '^SURREAL_ENDPOINT_URL='   "$ENV_FILE" | cut -d= -f2- | sed 's|^https://|wss://|; s|/$||')

WRITERS=3
PER_WRITER=20
TS=$(date +%Y%m%d-%H%M%S)
OUTDIR="$SCRIPT_DIR/../transcripts"
TRANSCRIPT="$OUTDIR/01-concurrent-${TS}.txt"
mkdir -p "$OUTDIR"

# 1. Reset.
{
  echo "USE NS exp_19 DB main;"
  echo "DELETE FROM node_a;"
  echo "DELETE FROM node_c;"
} | surreal sql --endpoint "$URL" --user "$USER" --pass "$PASS" --auth-level root \
  > "$TRANSCRIPT" 2>&1

# 2. Fire writers in parallel.
fire_writer() {
  local id=$1
  {
    echo "USE NS exp_19 DB main;"
    for i in $(seq 1 "$PER_WRITER"); do
      echo "CREATE node_a CONTENT { body: 'w${id}-i${i}' };"
      echo "CREATE node_c CONTENT { body: 'w${id}-i${i}' };"
    done
  } | surreal sql --endpoint "$URL" --user "$USER" --pass "$PASS" --auth-level root \
      >> "$TRANSCRIPT" 2>&1
}

for i in $(seq 1 "$WRITERS"); do
  fire_writer "$i" &
done
wait

# 3. Read back.
{
  echo "USE NS exp_19 DB main;"
  echo "SELECT sync_seq FROM node_a ORDER BY sync_seq ASC;"
  echo "SELECT sync_seq FROM node_c ORDER BY sync_seq ASC;"
} | surreal sql --endpoint "$URL" --user "$USER" --pass "$PASS" --auth-level root --json \
  > "$TRANSCRIPT.readback.json" 2>&1

# 4. Analyze monotonicity. The JSON is a list of result-arrays per query.
python3 - "$TRANSCRIPT.readback.json" "$WRITERS" "$PER_WRITER" <<'PY'
import json, sys
path, w, k = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
expected = w * k

with open(path) as f:
    raw = f.read()

# surreal sql --json prints multiple JSON objects separated by --- markers or
# concatenated. Try to parse as a JSON array of query results first.
try:
    data = json.loads(raw)
except json.JSONDecodeError:
    data = [json.loads(b) for b in raw.split('\n\n') if b.strip().startswith(('[', '{'))]

def analyze(label, rows):
    seqs = [r["sync_seq"] for r in rows]
    n = len(seqs)
    dupes = len(seqs) - len(set(seqs))
    monotonic = all(seqs[i] < seqs[i+1] for i in range(len(seqs)-1))
    print(f"  {label}: rows={n}/{expected}  duplicates={dupes}  strictly_monotonic={monotonic}")
    if n != expected:
        print(f"    !! {label} row count mismatch")
    return dupes == 0 and monotonic and n == expected

print(f"Concurrent test: {w} writers x {k} writes = {expected} rows expected per option")
ok_a, ok_c = False, False
# data is expected to be [USE-result, NodeA-rows, NodeC-rows] or similar
# find the two arrays of objects
arrays = []
def walk(x):
    if isinstance(x, list) and x and isinstance(x[0], dict) and "sync_seq" in x[0]:
        arrays.append(x)
    elif isinstance(x, list):
        for y in x: walk(y)
    elif isinstance(x, dict):
        for v in x.values(): walk(v)
walk(data)
if len(arrays) >= 2:
    ok_a = analyze("Option A (sequence::nextval)", arrays[0])
    ok_c = analyze("Option C (time::micros)",      arrays[1])
else:
    print("Could not locate sync_seq arrays in response. Raw:")
    print(raw[:1000])
    sys.exit(2)

print()
print(f"Option A pass: {ok_a}")
print(f"Option C pass: {ok_c}")
PY
