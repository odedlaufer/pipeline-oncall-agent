"""Checks Airflow's logins (SAFE-1): oncall_viewer can read and cannot write, and nothing is open
without a token. The write probe un-pauses the lab DAG, which is already unpaused, so even a
misconfigured Airflow changes nothing."""

from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.request
from typing import Any

AIRFLOW_URL = os.environ.get("AIRFLOW_URL", "http://localhost:58080").rstrip("/")
DAG_ID = "lab_c_daily"


def request(method: str, path: str, token: str | None = None, body: Any = None) -> tuple[int, Any]:
    if not AIRFLOW_URL.startswith(("http://", "https://")):
        raise ValueError(f"refusing non-http URL: {AIRFLOW_URL}")
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(  # noqa: S310 - scheme validated above
        AIRFLOW_URL + path, data=data, headers=headers, method=method
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:  # noqa: S310
            return resp.status, json.load(resp)
    except urllib.error.HTTPError as e:
        return e.code, None


def token(username: str, password: str) -> str | None:
    status, body = request("POST", "/auth/token", body={"username": username, "password": password})
    return str(body["access_token"]) if status == 201 and body else None


def main() -> int:
    viewer = token("oncall_viewer", os.environ["AIRFLOW_VIEWER_PASSWORD"])
    checks = {
        "viewer login": viewer is not None,
        "wrong password refused": token("oncall_viewer", "wrong-password") is None,
        "no token refused": request("GET", f"/api/v2/dags/{DAG_ID}")[0] in (401, 403),
    }
    if viewer:
        checks["viewer reads the DAG"] = request("GET", f"/api/v2/dags/{DAG_ID}", viewer)[0] == 200
        checks["viewer reads runs"] = (
            request("GET", f"/api/v2/dags/{DAG_ID}/dagRuns?limit=1", viewer)[0] == 200
        )
        status = request("PATCH", f"/api/v2/dags/{DAG_ID}", viewer, {"is_paused": False})[0]
        checks["viewer cannot write"] = status == 403
    failed = [name for name, ok in checks.items() if not ok]
    if failed:
        print("FAILED: " + ", ".join(failed))
        return 1
    print("OK: " + ", ".join(checks))
    return 0


if __name__ == "__main__":
    sys.exit(main())
