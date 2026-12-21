#!/bin/sh
# Applies Temporal's schemas to the temporal and temporal_visibility databases. Safe to re-run:
# setup-schema keeps an existing version and update-schema only applies newer versions.
set -eu
: "${SQL_PASSWORD:?set TEMPORAL_DB_PASSWORD in .env}"
schema=/etc/temporal/schema/postgresql/v12

for db in temporal:temporal temporal_visibility:visibility; do
    name=${db%%:*}
    dir=${db#*:}
    temporal-sql-tool --plugin postgres12 --ep postgres -p 5432 -u temporal --db "$name" \
        setup-schema -v 0.0
    temporal-sql-tool --plugin postgres12 --ep postgres -p 5432 -u temporal --db "$name" \
        update-schema -d "$schema/$dir/versioned"
done
echo "temporal schemas up to date"
