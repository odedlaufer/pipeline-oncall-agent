#!/usr/bin/env bash
# Creates the oncall database, an owner role and a read-only role (SAFE-1).
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<EOSQL
CREATE ROLE oncall_app LOGIN PASSWORD '${ONCALL_APP_PASSWORD}';
CREATE ROLE oncall_ro LOGIN PASSWORD '${ONCALL_RO_PASSWORD}';
CREATE DATABASE oncall OWNER oncall_app;
EOSQL

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname oncall <<EOSQL
REVOKE ALL ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA oncall AUTHORIZATION oncall_app;
GRANT CONNECT ON DATABASE oncall TO oncall_ro;
GRANT USAGE ON SCHEMA oncall TO oncall_ro;
ALTER DEFAULT PRIVILEGES FOR ROLE oncall_app IN SCHEMA oncall GRANT SELECT ON TABLES TO oncall_ro;
ALTER ROLE oncall_ro SET default_transaction_read_only = on;
ALTER ROLE oncall_app SET search_path = oncall;
ALTER ROLE oncall_ro SET search_path = oncall;
EOSQL
