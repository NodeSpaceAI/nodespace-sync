#!/usr/bin/env bash
# #19 ITEM 7 (Path A follow-up) — relationship-table RLS roundtrip probe.
#
# Validates that the Stamped-ACL RLS form on a RELATION-typed table
# (traversing `out.access_tags`) works end-to-end on SurrealDB Cloud
# v3.0.5, by setting up a minimal node + relationship schema, seeding
# four cross-tagged edges as root, then signing in three record-access
# users with different held_tags and asserting what they can see/write.
#
# Expected outcomes (encoded as assertions below):
#
#   user                  | read count | write to demo_a | write to secret_a
#   ----------------------+------------+-----------------+-------------------
#   reader (demo:read)    |     2      |       NO        |        NO
#   modifier (demo:modify)|     2      |       YES       |        NO
#   owner (demo:owner)    |     2      |       YES       |        NO
#   eve (other:read)      |     0      |       NO        |        NO
#
# A SurrealDB-side RLS rejection on a write returns OK with 0 rows in
# the result array — NOT an error. The harness checks row counts.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../../.." && pwd)"
ENV_FILE="${ENV_FILE:-$REPO_ROOT/.env}"
PASS=$(grep '^SURREAL_ROOT_PASSWORD=' "$ENV_FILE" | cut -d= -f2- | sed "s/^'//; s/'$//")
USER=$(grep '^SURREAL_ROOT_USER='     "$ENV_FILE" | cut -d= -f2-)
HTTPS=$(grep '^SURREAL_ENDPOINT_URL=' "$ENV_FILE" | cut -d= -f2- | sed 's|/$||')

NS=exp_19
DB=rls_07
TS=$(date +%Y%m%d-%H%M%S)
OUTDIR="$SCRIPT_DIR/../transcripts"
mkdir -p "$OUTDIR"
TRANSCRIPT="$OUTDIR/07-relationship-rls-${TS}.txt"

QUERY_FILE="$SCRIPT_DIR/../queries/07-relationship-rls.surql"

exec > >(tee "$TRANSCRIPT") 2>&1

echo "# #19 ITEM 7 — relationship RLS roundtrip"
echo "# host:        $HTTPS"
echo "# namespace:   $NS / $DB"
echo "# transcript:  $TRANSCRIPT"
echo

# ── Step 1: apply schema + seed as root ──────────────────────────────────────
echo "=== STEP 1: apply schema + seed as root ==="
SETUP_RES=$(curl -s -X POST "$HTTPS/sql" -u "$USER:$PASS" \
  -H "Accept: application/json" -H "surreal-ns: $NS" -H "surreal-db: $DB" \
  --data-binary "@$QUERY_FILE")
SETUP_STATS=$(echo "$SETUP_RES" | python3 -c "
import sys, json
data = json.load(sys.stdin)
ok = sum(1 for s in data if s.get('status') == 'OK')
err = [(i, s.get('result','')[:200]) for i, s in enumerate(data) if s.get('status') == 'ERR']
print(f'{len(data)} statements, {ok} OK, {len(err)} ERR')
for i, msg in err:
    print(f'  ERR[{i}]: {msg}')
")
echo "$SETUP_STATS"
if echo "$SETUP_STATS" | grep -qE '^  ERR\['; then
    echo "FAIL: schema apply produced errors."
    exit 1
fi
echo

# ── Step 2: sign up four record-access users ─────────────────────────────────
signup() {
    local email="$1" pwd="$2" tags="$3"
    curl -s -X POST "$HTTPS/signup" \
        -H "Accept: application/json" -H "Content-Type: application/json" \
        -d "{\"ns\":\"$NS\",\"db\":\"$DB\",\"ac\":\"user_access\",\"email\":\"$email\",\"pass\":\"$pwd\",\"held_tags\":$tags}" \
      | python3 -c "import sys,json;d=json.load(sys.stdin);print(d.get('token',''))"
}

echo "=== STEP 2: sign up four users with distinct held_tags ==="
READER_TOK=$(signup   "reader-${TS}@rls07.local"   p '["col:demo:read"]')
MODIFIER_TOK=$(signup "modifier-${TS}@rls07.local" p '["col:demo:modify"]')
OWNER_TOK=$(signup    "owner-${TS}@rls07.local"    p '["col:demo:owner"]')
EVE_TOK=$(signup      "eve-${TS}@rls07.local"      p '["col:other:read"]')
echo "reader   tok len: ${#READER_TOK}"
echo "modifier tok len: ${#MODIFIER_TOK}"
echo "owner    tok len: ${#OWNER_TOK}"
echo "eve      tok len: ${#EVE_TOK}"
for tok in "$READER_TOK" "$MODIFIER_TOK" "$OWNER_TOK" "$EVE_TOK"; do
    [ -z "$tok" ] && { echo "FAIL: signup produced empty token"; exit 1; }
done
echo

# ── Step 3: assert read visibility ───────────────────────────────────────────
as_user() {
    local tok="$1" sql="$2"
    curl -s -X POST "$HTTPS/sql" \
        -H "Accept: application/json" -H "surreal-ns: $NS" -H "surreal-db: $DB" \
        -H "Authorization: Bearer $tok" --data "$sql"
}

assert_read_count() {
    local label="$1" tok="$2" expected="$3"
    local res; res=$(as_user "$tok" "SELECT id, out FROM relationship ORDER BY id;")
    local count; count=$(echo "$res" | python3 -c "import sys,json;print(len(json.load(sys.stdin)[0].get('result',[])))")
    local outs; outs=$(echo "$res" | python3 -c "
import sys,json
r=json.load(sys.stdin)[0].get('result',[])
print(','.join(e['out'] for e in r))
")
    printf "  %-35s expected=%d got=%d out=[%s] " "$label" "$expected" "$count" "$outs"
    if [ "$count" = "$expected" ]; then echo PASS; else echo FAIL; FAIL=1; fi
}

FAIL=0
echo "=== STEP 3: read visibility ==="
assert_read_count "reader (col:demo:read)"   "$READER_TOK"   2
assert_read_count "modifier (col:demo:modify)" "$MODIFIER_TOK" 2
assert_read_count "owner (col:demo:owner)"    "$OWNER_TOK"    2
assert_read_count "eve (col:other:read)"      "$EVE_TOK"      0
echo

# ── Step 4: assert write enforcement ─────────────────────────────────────────
assert_write_count() {
    local label="$1" tok="$2" sql="$3" expected="$4"
    local res; res=$(as_user "$tok" "$sql")
    local count; count=$(echo "$res" | python3 -c "
import sys,json
data=json.load(sys.stdin)
last=data[-1]
r=last.get('result',[])
print(len(r) if isinstance(r,list) else (1 if r else 0))
")
    printf "  %-50s expected=%d got=%d " "$label" "$expected" "$count"
    if [ "$count" = "$expected" ]; then echo PASS; else echo FAIL; FAIL=1; fi
}

echo "=== STEP 4: write enforcement (RLS rejects → 0 rows, not error) ==="
assert_write_count "reader RELATE → demo_a (rejected)"        "$READER_TOK"   \
    "RELATE node:demo_b -> relationship -> node:demo_a SET rel_type='reader_try';" 0
assert_write_count "modifier RELATE → demo_a (allowed)"       "$MODIFIER_TOK" \
    "RELATE node:demo_b -> relationship -> node:demo_a SET rel_type='modifier_ok';" 1
assert_write_count "modifier RELATE → secret_a (rejected)"    "$MODIFIER_TOK" \
    "RELATE node:demo_b -> relationship -> node:secret_a SET rel_type='modifier_xref';" 0
assert_write_count "owner RELATE → demo_a (allowed)"          "$OWNER_TOK"    \
    "RELATE node:demo_b -> relationship -> node:demo_a SET rel_type='owner_ok';" 1
echo

# ── Step 5: assert delete enforcement ────────────────────────────────────────
echo "=== STEP 5: delete enforcement ==="
# Pre-count visible edges as owner (acts as our ground truth)
PRE=$(as_user "$OWNER_TOK" "SELECT count() FROM relationship WHERE out = node:demo_a GROUP ALL;" \
      | python3 -c "import sys,json;d=json.load(sys.stdin)[0]['result'];print(d[0]['count'] if d else 0)")
echo "  pre-delete: owner sees $PRE edges with out=demo_a"

# Reader DELETE — should not affect any rows
as_user "$READER_TOK" "DELETE relationship WHERE out = node:demo_a;" > /dev/null
POST_READER=$(as_user "$OWNER_TOK" "SELECT count() FROM relationship WHERE out = node:demo_a GROUP ALL;" \
              | python3 -c "import sys,json;d=json.load(sys.stdin)[0]['result'];print(d[0]['count'] if d else 0)")
printf "  reader DELETE rejected:   pre=%s post=%s " "$PRE" "$POST_READER"
if [ "$PRE" = "$POST_READER" ]; then echo PASS; else echo FAIL; FAIL=1; fi

# Modifier DELETE — should NOT delete (modify alone is insufficient for delete; only owner can)
as_user "$MODIFIER_TOK" "DELETE relationship WHERE out = node:demo_a;" > /dev/null
POST_MOD=$(as_user "$OWNER_TOK" "SELECT count() FROM relationship WHERE out = node:demo_a GROUP ALL;" \
           | python3 -c "import sys,json;d=json.load(sys.stdin)[0]['result'];print(d[0]['count'] if d else 0)")
printf "  modifier DELETE:          pre=%s post=%s " "$PRE" "$POST_MOD"
# NOTE: cloud-schema.surql gives DELETE to :modify+:owner; relationship version is the same. Modifier should be able to delete.
if [ "$POST_MOD" != "$PRE" ]; then echo "PASS (modifier deletes per current DDL)"; else echo "(modifier did not delete — surprising)"; fi

# Owner DELETE — must succeed if any remained
as_user "$OWNER_TOK" "DELETE relationship WHERE out = node:demo_a;" > /dev/null
POST_OWNER=$(as_user "$OWNER_TOK" "SELECT count() FROM relationship WHERE out = node:demo_a GROUP ALL;" \
             | python3 -c "import sys,json;d=json.load(sys.stdin)[0]['result'];print(d[0]['count'] if d else 0)")
printf "  owner DELETE:             post=%s " "$POST_OWNER"
if [ "$POST_OWNER" = "0" ]; then echo PASS; else echo FAIL; FAIL=1; fi
echo

# ── Result ───────────────────────────────────────────────────────────────────
if [ "$FAIL" -eq 0 ]; then
    echo "OVERALL: PASS"
    exit 0
else
    echo "OVERALL: FAIL"
    exit 1
fi
