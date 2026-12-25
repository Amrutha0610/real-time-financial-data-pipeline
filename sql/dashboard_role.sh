#!/bin/bash
# Creates the read-only role used by Grafana. Runs once, after the schema.
set -euo pipefail

psql --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
    --set ON_ERROR_STOP=1 --set password="$DASHBOARD_DB_PASSWORD" <<'SQL'
CREATE ROLE dashboard LOGIN PASSWORD :'password';
ALTER ROLE dashboard SET default_transaction_read_only = on;
GRANT USAGE ON SCHEMA public TO dashboard;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO dashboard;
SQL
