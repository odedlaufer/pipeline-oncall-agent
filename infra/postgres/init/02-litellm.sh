#!/usr/bin/env bash
# Creates the litellm role and database (spend tracking, budgets). Safe to re-run.
set -euo pipefail
q() { psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres -tAc "$1"; }

q "select 1 from pg_roles where rolname='litellm'" | grep -q 1 \
  || q "CREATE ROLE litellm LOGIN PASSWORD '${LITELLM_DB_PASSWORD}'"
q "select 1 from pg_database where datname='litellm'" | grep -q 1 \
  || q "CREATE DATABASE litellm OWNER litellm"
