#!/usr/bin/env bash
# Starts Airflow with two logins (SAFE-1): admin, and oncall_viewer, the read-only user the
# agent's orchestrator tools use. Their passwords come from .env; they are written to the simple
# auth manager's passwords file and removed from the environment, so DAG tasks cannot read them.
set -euo pipefail
: "${AIRFLOW_ADMIN_PASSWORD:?set in .env}" "${AIRFLOW_VIEWER_PASSWORD:?set in .env}"
python - <<'PY'
import json
import os

path = os.environ["AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE"]
passwords = {
    "admin": os.environ["AIRFLOW_ADMIN_PASSWORD"],
    "oncall_viewer": os.environ["AIRFLOW_VIEWER_PASSWORD"],
}
fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
with os.fdopen(fd, "w") as f:
    json.dump(passwords, f)
PY
unset AIRFLOW_ADMIN_PASSWORD AIRFLOW_VIEWER_PASSWORD
exec airflow standalone
