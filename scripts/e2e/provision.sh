#!/bin/bash
# provision.sh <tenant_id> <owner_uuid>: do what POST /provision does, on the scratch DB:
# canonical per-tenant DDL (db/tenant-schema.sql, placeholder substituted) + the PostgREST
# expose step + the provisioning_owner seed. (The real Worker route calls the Supabase
# Management API at a hard-coded https://api.supabase.com, so it cannot be pointed at a
# local database; this script applies the same SQL the route builds.)
set -euo pipefail
. "$(dirname "$0")/env.sh"
T=$1; OWNER=$2; S="tenant_$T"
[ "${RESET:-0}" = 1 ] && psqlc -d postgres -c "DROP SCHEMA IF EXISTS $S CASCADE" >/dev/null 2>&1
sed "s/__TENANT_SCHEMA__/$S/g" "$CLOUD_REPO/db/tenant-schema.sql" | psqlc -d postgres -f - 2>&1 | grep -v NOTICE || true
# EXPOSE_SCHEMA_SQL, extracted verbatim from cloud-worker/src/management.rs
awk '/^const EXPOSE_SCHEMA_SQL/{f=1;next} /^"#;/{f=0} f' "$CLOUD_REPO/cloud-worker/src/management.rs" | sed "s/__TENANT_SCHEMA__/$S/g" | psqlc -d postgres -f - 2>&1 | grep -v NOTICE || true
psqlc -d postgres -c "NOTIFY pgrst, 'reload config'; NOTIFY pgrst, 'reload schema';"
psqlc -d postgres -c "INSERT INTO $S.provisioning_owner (supabase_uid) VALUES ('$OWNER'::uuid) ON CONFLICT DO NOTHING;"
echo "provisioned $S owner=$OWNER"
# Rig-only (NOT part of the canonical schema): emit a NOTIFY per row change on nodes and
# relationships so the Realtime shim (fake-supabase.ts) can push postgres_changes events.
psqlc -d postgres <<SQL
create or replace function public.e2e_rt_notify() returns trigger language plpgsql security definer as \$f\$
declare r jsonb := to_jsonb(case when tg_op='DELETE' then old else new end);
begin
  perform pg_notify('e2e_rt', jsonb_build_object('s', tg_table_schema, 't', tg_table_name, 'type', tg_op,
      'id', r->>'id', 'old', case when tg_op='DELETE' then r else null end)::text);
  return null;
end \$f\$;
drop trigger if exists e2e_rt on $S.nodes;
create trigger e2e_rt after insert or update or delete on $S.nodes for each row execute function public.e2e_rt_notify();
drop trigger if exists e2e_rt on $S.relationships;
create trigger e2e_rt after insert or update or delete on $S.relationships for each row execute function public.e2e_rt_notify();
SQL
