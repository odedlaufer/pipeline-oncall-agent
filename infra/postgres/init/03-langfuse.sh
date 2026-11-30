#!/usr/bin/env bash
# Creates the langfuse role and database. Safe to re-run.
set -euo pipefail
q() { psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres -tAc "$1"; }

q "select 1 from pg_roles where rolname='langfuse'" | grep -q 1 \
  || q "CREATE ROLE langfuse LOGIN PASSWORD '${LANGFUSE_DB_PASSWORD}'"
q "select 1 from pg_database where datname='langfuse'" | grep -q 1 \
  || q "CREATE DATABASE langfuse OWNER langfuse"
