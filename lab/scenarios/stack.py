"""Wrappers around the running lab stack: Airflow CLI, Airflow metadata DB and Loki."""

from __future__ import annotations

import json
import os
import re
import subprocess
import time
import urllib.parse
import urllib.request
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

REPO = Path(__file__).resolve().parents[2]
COMPOSE = [
    "docker",
    "compose",
    "--profile",
    "core",
    "--profile",
    "observability",
    "--profile",
    "lab-c",
]
LOKI_URL = os.environ.get("LOKI_URL", "http://localhost:53100")
DAG_ID = "lab_c_daily"
_RUN_ID = re.compile(r"[A-Za-z0-9_.:+-]+")


def _run(args: list[str], check: bool = True) -> str:
    result = subprocess.run(  # noqa: S603 - docker compose with internal arguments
        args, cwd=REPO, check=check, capture_output=True, text=True
    )
    return result.stdout.strip()


def airflow(*args: str, check: bool = True) -> str:
    return _run([*COMPOSE, "exec", "-T", "airflow", "airflow", *args], check=check)


def _sql_json(sql: str) -> Any:
    cmd = [*COMPOSE, "exec", "-T", "postgres", "psql", "-U", "postgres", "-d", "airflow"]
    out = _run([*cmd, "-tAc", sql])
    return json.loads(out) if out else []


def _safe_run_id(run_id: str) -> str:
    if not _RUN_ID.fullmatch(run_id):
        raise ValueError(f"unsafe run_id: {run_id}")
    return run_id


def logical_date(day: str) -> str:
    return f"{day}T00:00:00+00:00"


def wait_for(predicate: Callable[[], bool], timeout_s: float, what: str) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(3)
    raise TimeoutError(f"timed out waiting for {what}")


def reset_dag_history() -> None:
    """Delete all runs of the lab DAG and re-register it, so each scenario starts clean."""
    airflow("dags", "delete", DAG_ID, "-y", check=False)
    airflow("dags", "reserialize", check=False)
    wait_for(
        lambda: DAG_ID in airflow("dags", "list", "-o", "plain", check=False),
        180,
        "DAG registration",
    )


def trigger(day: str, run_id: str) -> None:
    rid = _safe_run_id(run_id)
    airflow("dags", "trigger", DAG_ID, "--run-id", rid, "--logical-date", logical_date(day))


def wait_run(day: str, timeout_s: float = 600) -> str:
    deadline = time.monotonic() + timeout_s
    state = ""
    while time.monotonic() < deadline:
        lines = airflow("dags", "state", DAG_ID, logical_date(day), check=False).splitlines()
        state = lines[-1].strip() if lines else ""
        if state in ("success", "failed"):
            return state
        time.sleep(5)
    return state or "timeout"


def dag_run(run_id: str) -> Any:
    rid = _safe_run_id(run_id)
    rows = _sql_json(
        "select coalesce(json_agg(r), '[]') from ("
        "select run_id, run_type, state, logical_date, start_date, end_date "
        f"from dag_run where dag_id = '{DAG_ID}' and run_id = '{rid}') r"
    )
    return rows[0] if rows else {}


def task_instances(run_id: str) -> Any:
    rid = _safe_run_id(run_id)
    return _sql_json(
        "select coalesce(json_agg(t order by t.start_date), '[]') from ("
        "select task_id, state, try_number, start_date, end_date, duration "
        f"from task_instance where dag_id = '{DAG_ID}' and run_id = '{rid}') t"
    )


def recent_runs(limit: int = 10) -> Any:
    return _sql_json(
        "select coalesce(json_agg(r order by r.logical_date desc), '[]') from ("
        "select run_id, state, logical_date, start_date, end_date "
        f"from dag_run where dag_id = '{DAG_ID}' order by logical_date desc limit {int(limit)}) r"
    )


def _get_json(url: str) -> Any:
    if not url.startswith(("http://", "https://")):
        raise ValueError(f"refusing non-http URL: {url}")
    req = urllib.request.Request(url)  # noqa: S310 - scheme validated above
    with urllib.request.urlopen(req, timeout=30) as resp:  # noqa: S310 - scheme validated above
        return json.load(resp)


def parse_streams(data: dict[str, Any]) -> list[dict[str, Any]]:
    rows = [
        {
            "ts": ts,
            "task_id": stream["stream"].get("task_id"),
            "attempt": stream["stream"].get("attempt"),
            "line": line,
        }
        for stream in data["data"]["result"]
        for ts, line in stream["values"]
    ]
    return sorted(rows, key=lambda r: int(r["ts"]))


def _ns(iso: str) -> int:
    return int(datetime.fromisoformat(iso).timestamp() * 10**9)


def loki_logs(run_id: str, since: str | None = None, window_s: int = 3600) -> list[dict[str, Any]]:
    """Task log lines of a run. Every scenario for a day reuses the run_id manual__<day>, so the
    query starts at this run's start (since) to keep earlier scenarios' lines out."""
    now = time.time_ns()
    start = _ns(since) - 10**9 if since else now - window_s * 10**9
    params = {
        "query": f'{{job="airflow", dag_id="{DAG_ID}", run_id="{_safe_run_id(run_id)}"}}',
        "start": str(start),
        "end": str(now),
        "limit": "5000",
        "direction": "forward",
    }
    url = f"{LOKI_URL}/loki/api/v1/query_range?{urllib.parse.urlencode(params)}"
    return parse_streams(_get_json(url))


def wait_for_logs(
    run_id: str, since: str | None = None, timeout_s: float = 60, min_lines: int = 0
) -> list[dict[str, Any]]:
    """Poll Loki until the run's log line count stops growing (and reaches min_lines)."""
    deadline = time.monotonic() + timeout_s
    last: list[dict[str, Any]] = []
    while time.monotonic() < deadline:
        time.sleep(6)
        current = loki_logs(run_id, since)
        if current and len(current) == len(last) and len(current) >= min_lines:
            return current
        last = current
    return last


def push_logs(labels: dict[str, str], lines: list[tuple[int, str]]) -> None:
    """Write lines into a Loki stream (the same labels join an existing stream)."""
    body = {"streams": [{"stream": labels, "values": [[str(ts), line] for ts, line in lines]}]}
    _post_json(f"{LOKI_URL}/loki/api/v1/push", body)


def _post_json(url: str, body: Any) -> None:
    if not url.startswith(("http://", "https://")):
        raise ValueError(f"refusing non-http URL: {url}")
    req = urllib.request.Request(  # noqa: S310 - scheme validated above
        url, data=json.dumps(body).encode(), headers={"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(req, timeout=30):  # noqa: S310 - scheme validated above
        pass


def service_logs(start: str | None, end: str | None) -> list[dict[str, Any]]:
    """Airflow service warnings/errors (scheduler etc.) between a run's start and end."""
    now = datetime.now(UTC)
    t0 = datetime.fromisoformat(start) if start else now
    t1 = datetime.fromisoformat(end) if end else now
    params = {
        "query": '{job="airflow-service", lab="lab-c"} |~ `(?i)(warn|error)`',
        "start": str(int(t0.timestamp() * 10**9) - 10**9),
        "end": str(int(t1.timestamp() * 10**9) + 5 * 10**9),
        "limit": "2000",
        "direction": "forward",
    }
    url = f"{LOKI_URL}/loki/api/v1/query_range?{urllib.parse.urlencode(params)}"
    return parse_streams(_get_json(url))


_MARKER = re.compile(r"[A-Za-z0-9_ .=-]+")


def _safe_marker(marker: str) -> str:
    if not _MARKER.fullmatch(marker):
        raise ValueError(f"unsafe marker: {marker}")
    return marker


def serialized_has(marker: str) -> bool:
    """True if the most recently written serialized DAG contains the marker."""
    m = _safe_marker(marker)
    rows = _sql_json(
        "select coalesce(json_agg(position('" + m + "' in data::text) > 0), '[]') from ("
        f"select data from serialized_dag where dag_id = '{DAG_ID}' "
        "order by last_updated desc limit 1) s"
    )
    return bool(rows and rows[0])


def run_dag_has(run_id: str, marker: str) -> bool:
    """True if the DAG version used by the run's task instances contains the marker."""
    m, rid = _safe_marker(marker), _safe_run_id(run_id)
    rows = _sql_json(
        "select coalesce(json_agg(position('" + m + "' in s.data::text) > 0), '[]') "
        "from task_instance t join serialized_dag s on s.dag_version_id = t.dag_version_id "
        f"where t.dag_id = '{DAG_ID}' and t.run_id = '{rid}'"
    )
    return bool(rows) and all(rows)


def refresh_dag(marker: str) -> None:
    """Reserialize past one dag-processor cycle so a stale parse cannot overwrite the change."""
    airflow("dags", "reserialize", check=False)
    time.sleep(35)
    airflow("dags", "reserialize", check=False)
    wait_for(lambda: serialized_has(marker), 60, f"serialized DAG with {marker!r}")
