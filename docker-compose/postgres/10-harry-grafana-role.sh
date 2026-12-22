#!/usr/bin/env bash
# Provision the least-privilege PostgreSQL role used by the Grafana datasource.
#
# Grafana must not reuse the Harry owner account. That account owns the schema
# and, in the Compose stack, is a superuser: reusing it would let any dashboard
# author update incident state directly and would make the SECURITY DEFINER
# design of the HARM action functions meaningless, because the definer and the
# caller would be the same role.
#
# The script is idempotent and covers both situations:
#
#   New database   The PostgreSQL image entrypoint runs it automatically, before
#                  Harry has migrated anything. No table or function exists yet,
#                  so ALTER DEFAULT PRIVILEGES is what carries the grants onto
#                  everything Harry creates afterwards, partitions included.
#
#   Existing database  Entrypoint scripts only run on an empty data directory,
#                  so an already-running deployment must be migrated by hand:
#
#                      docker compose exec -T postgres \
#                        bash /docker-entrypoint-initdb.d/10-harry-grafana-role.sh
#
#                  or, against any reachable PostgreSQL:
#
#                      PGHOST=... PGPORT=5432 PGPASSWORD=... \
#                      POSTGRES_USER=harry_monitoring POSTGRES_DB=harry_monitoring \
#                      ./10-harry-grafana-role.sh
#
#                  Tables and functions already exist in that case, so they are
#                  granted directly and the HARM functions are granted by name.
#
# Environment:
#   POSTGRES_USER        Harry schema owner. Required.
#   POSTGRES_DB          Harry repository database. Required.
#   GRAFANA_DB_USER      Role to provision.      Default harry_grafana
#   GRAFANA_DB_PASSWORD  Password, only applied when creating the role.
#   HARRY_SCHEMA         Schema holding Harry tables. Default public
set -euo pipefail

grafana_role="${GRAFANA_DB_USER:-harry_grafana}"
harry_schema="${HARRY_SCHEMA:-public}"

# Fail loudly rather than silently recreating the problem this script exists to
# prevent: if the two roles are the same, Grafana is the schema owner again.
if [ "${grafana_role}" = "${POSTGRES_USER}" ]; then
	echo "GRAFANA_DB_USER must differ from POSTGRES_USER; Grafana must not be the Harry schema owner" >&2
	exit 1
fi

psql -v ON_ERROR_STOP=1 \
  --username "${POSTGRES_USER}" \
  --dbname "${POSTGRES_DB}" \
  -v grafana_role="${grafana_role}" \
  -v grafana_password="${GRAFANA_DB_PASSWORD:-harry_grafana}" \
  -v owner_role="${POSTGRES_USER}" \
  -v database_name="${POSTGRES_DB}" \
  -v harry_schema="${harry_schema}" <<-'EOSQL'
-- Create the role only when absent, so re-running against a live deployment is
-- safe. An existing role keeps whatever password it already has.
select format('create role %I login password %L', :'grafana_role', :'grafana_password')
where not exists (select 1 from pg_roles where rolname = :'grafana_role')
\gexec

grant connect on database :"database_name" to :"grafana_role";
grant usage on schema :"harry_schema" to :"grafana_role";

-- Everything that already exists. On a new database this is a no-op; on a live
-- one it is the part that actually fixes the dashboards.
grant select on all tables in schema :"harry_schema" to :"grafana_role";

-- Everything Harry creates later, including daily partitions and tables added
-- by future releases.
alter default privileges for role :"owner_role" in schema :"harry_schema"
	grant select on tables to :"grafana_role";

-- HARM action functions. On a live database they exist, so grant them by name:
-- that is the narrow form, and it is what the documentation prescribes.
select format('grant execute on function %s to %I', p.oid::regprocedure, :'grafana_role')
from pg_proc p
join pg_namespace n on n.oid = p.pronamespace
where n.nspname = :'harry_schema'
	and p.proname in ('harm_acknowledge_incident', 'harm_resolve_incident')
\gexec

-- On a new database those functions do not exist yet, so this default privilege
-- is what lets the datasource call them once Harry migrates. It also applies to
-- any other function created later in this schema; deployments that want only
-- the two HARM functions can revoke it after the first migration.
alter default privileges for role :"owner_role" in schema :"harry_schema"
	grant execute on functions to :"grafana_role";

-- Writes stay with the owner. Anything the dashboards change must go through a
-- function that validates the transition. On PostgreSQL below 15 the public
-- schema still grants CREATE to PUBLIC, which this does not revoke; the
-- Compose stack runs PostgreSQL 18, where that default is already gone.
revoke create on schema :"harry_schema" from :"grafana_role";
EOSQL

echo "Provisioned least-privilege Grafana role ${grafana_role} on schema ${harry_schema}"
