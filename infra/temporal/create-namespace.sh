#!/bin/sh
# Creates the oncall namespace once the server answers. Safe to re-run.
set -eu
address=temporal:7233
namespace=oncall

attempt=1
until temporal operator cluster health --address "$address" >/dev/null 2>&1; do
    [ "$attempt" -lt 30 ] || { echo "temporal not healthy after $attempt attempts"; exit 1; }
    attempt=$((attempt + 1))
    sleep 2
done

if temporal operator namespace describe -n "$namespace" --address "$address" >/dev/null 2>&1; then
    echo "namespace $namespace already exists"
else
    temporal operator namespace create -n "$namespace" --retention 7d --address "$address"
    echo "namespace $namespace created"
fi
