#!/usr/bin/env bash
# Provision the least-privilege PostgreSQL role used by the Grafana datasource.
#
# Grafana must not reuse the Harry owner account. That account owns the schema
# and, in this image, is a superuser: reusing it would let any dashboard author
# update incident state directly and would make the SECURITY DEFINER design of
# the HARM action functions meaningless, because the definer and the caller
# would be the same role.
#
# This runs once, from the PostgreSQL image entrypoint, before Harry has
# migrated any table. Present grants are therefore empty and the useful part is
# ALTER DEFAULT PRIVILEGES, which covers every table and function the Harry
# owner creates afterwards, including daily partitions.
set -euo pipefail

grafana_role="${GRAFANA_DB_USER:-harry_grafana}"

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
  -v database_name="${POSTGRES_DB}" <<-'EOSQL'
	create role :"grafana_role" login password :'grafana_password';

	grant connect on database :"database_name" to :"grafana_role";
	grant usage on schema public to :"grafana_role";

	-- Read every repository table, present and future. Harry reads are the
	-- only thing the dashboards need beyond the two HARM action functions.
	grant select on all tables in schema public to :"grafana_role";
	alter default privileges for role :"owner_role" in schema public
		grant select on tables to :"grafana_role";

	-- The HARM acknowledge and resolve functions do not exist yet. Harry's
	-- migration revokes them from PUBLIC, so this default privilege is what
	-- lets the datasource call them. Production deployments that prefer the
	-- narrower form should grant EXECUTE on the two functions by name instead;
	-- see the HARM documentation.
	alter default privileges for role :"owner_role" in schema public
		grant execute on functions to :"grafana_role";

	-- Writes stay with the owner. Anything the dashboards change must go
	-- through a function that validates the transition.
	revoke create on schema public from :"grafana_role";
EOSQL

echo "Provisioned least-privilege Grafana role: ${grafana_role}"
