#!/bin/bash
# db-up.sh: start a scratch Postgres 16 under $E2E/pg and load the Supabase stubs
# (auth.users, auth.identities, auth.uid(), roles) plus the cloud repo's canonical
# global SQL. Workspace schemas are created by provision.sh. Opt-in; local only.
set -euo pipefail
. "$(dirname "$0")/env.sh"
mkdir -p "$E2E/pg"
if [ ! -d "$E2E/pg/data" ]; then
  initdb -D "$E2E/pg/data" -U postgres --auth=trust -E UTF8 >/dev/null
fi
mkdir -p "$PGSOCK"
pg_ctl -D "$E2E/pg/data" -o "-p $PGPORT -k $PGSOCK -c listen_addresses=127.0.0.1 -c wal_level=logical" -l "$E2E/pg/server.log" -w start
psqlc -d postgres <<'SQL'
create role anon nologin; create role authenticated nologin; create role service_role nologin bypassrls;
create role authenticator noinherit login; grant anon, authenticated, service_role to authenticator;
create schema extensions; create schema auth;
create table auth.users(id uuid primary key, email text, email_confirmed_at timestamptz);
create function auth.uid() returns uuid language sql stable as $$ select coalesce(nullif(current_setting('request.jwt.claim.sub',true),''),(nullif(current_setting('request.jwt.claims',true),'')::jsonb->>'sub'))::uuid $$;
create function auth.role() returns text language sql stable as $$ select coalesce(nullif(current_setting('request.jwt.claim.role',true),''),(nullif(current_setting('request.jwt.claims',true),'')::jsonb->>'role'))::text $$;
create function auth.email() returns text language sql stable as $$ select coalesce(nullif(current_setting('request.jwt.claim.email',true),''),(nullif(current_setting('request.jwt.claims',true),'')::jsonb->>'email'))::text $$;
create table auth.identities(id uuid primary key default gen_random_uuid(), user_id uuid not null references auth.users(id) on delete cascade, provider text not null, identity_data jsonb, created_at timestamptz default now());
create unique index on auth.identities(user_id, provider);
grant usage on schema auth, extensions to authenticated, anon, service_role;
grant select on auth.users to authenticated;
create publication supabase_realtime;
create extension pgcrypto schema extensions; create extension "uuid-ossp" schema extensions;
alter database postgres set search_path = "$user", public, extensions;
alter default privileges for role postgres in schema public grant all on tables to anon, authenticated, service_role;
alter default privileges for role postgres in schema public grant all on functions to anon, authenticated, service_role;
alter default privileges for role postgres in schema public grant all on sequences to anon, authenticated, service_role;
alter role authenticator set pgrst.db_schemas = 'public';
alter role authenticator set pgrst.db_anon_role = 'anon';
grant usage on schema public to anon, authenticated;
-- stand-in for pg_cron (a scratch server lacks it): provisioning schedules the deleted-text sweep and verify-tenant checks the job
create schema cron;
create table cron.job(jobid serial, jobname text);
create function cron.schedule(text, text, text) returns bigint language sql as 'insert into cron.job(jobname) values ($1) returning jobid::bigint';
create function cron.unschedule(text) returns boolean language sql as 'delete from cron.job where jobname = $1 returning true';
SQL
for f in $(ls "$CLOUD_REPO"/db/global/*.sql | grep -v -E -- '-(test|rollback)\.sql$' | sort); do
  echo "loading $(basename "$f")"; psqlc -d postgres -f "$f" > "$E2E/log/dbload.log" 2>&1 || { cat "$E2E/log/dbload.log"; exit 1; }
done
echo "db up on 127.0.0.1:$PGPORT"
