#!/bin/sh
# Runs once, on the first start of an empty data volume.
# Recreates the roles a Supabase project provides out of the box:
#   anon           - public website reads (RLS-limited to enabled cities and reports)
#   authenticated  - kept for parity with the Supabase grants in db/schema_v3.sql
#   service_role   - the pipeline; bypasses RLS like Supabase's service role
#   authenticator  - the only login role; PostgREST switches to the role named in the JWT
set -eu

[ -n "$AUTHENTICATOR_PASSWORD" ] || { echo "AUTHENTICATOR_PASSWORD is empty" >&2; exit 1; }

psql -v ON_ERROR_STOP=1 -v pw="$AUTHENTICATOR_PASSWORD" \
  --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<'SQL'
CREATE ROLE anon NOLOGIN;
CREATE ROLE authenticated NOLOGIN;
CREATE ROLE service_role NOLOGIN BYPASSRLS;
CREATE ROLE authenticator LOGIN NOINHERIT PASSWORD :'pw';
GRANT anon, authenticated, service_role TO authenticator;

-- Cap runaway public queries the way Supabase does; the pipeline is unlimited.
ALTER ROLE anon SET statement_timeout = '3s';
ALTER ROLE authenticated SET statement_timeout = '8s';
SQL
