#!/usr/bin/env bash
# Creates the airflow role and metadata database. Safe to re-run.
set -euo pipefail
q() { psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres -tAc "$1"; }

q "select 1 from pg_roles where rolname='airflow'" | grep -q 1 \
  || q "CREATE ROLE airflow LOGIN PASSWORD '${AIRFLOW_DB_PASSWORD}'"
q "select 1 from pg_database where datname='airflow'" | grep -q 1 \
  || q "CREATE DATABASE airflow OWNER airflow"
