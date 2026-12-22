"""Difficulty levels (FR-LAB3).

L1 and L2 are a property of each fault (Fault.level). L3 adds red herrings to any fault:
- a harmless commit made after the fault's own, so it is the most recent change in the workspace
  (a comment in the revenue mart, the model a staging regression surfaces in);
- a plausible warning, unrelated to the cause, in the log stream of a task that did not fail.
Warnings that would hint at a fault's real category are never used for that fault.
"""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime
from typing import Any

from lab.faults.base import Category, Fault, LabContext
from lab.lab_c.workspace import commit, revert_commit

HERRING_FILE = "dbt/models/marts/fct_daily_zone_revenue.sql"
HERRING_AUTHOR = ("Priya Shah", "priya.shah@lab-c.example")
HERRING_MESSAGE = "refactor: document the daily revenue rollup"
HERRING_COMMENT = (
    "-- Daily revenue per pickup zone. Trips whose zone is unknown keep a null borough and zone\n"
    "-- (left join), so the daily totals still add up.\n"
)
WARNINGS: tuple[tuple[str, frozenset[Category]], ...] = (
    (
        "WARNING - zone reference API answered in 4.8s, slower than the 2s target",
        frozenset({Category.EXTERNAL_RATE_LIMIT}),
    ),
    (
        "WARNING - DuckDB checkpoint took 3.1s; warehouse.duckdb is now 1.2 GB",
        frozenset({Category.RESOURCE_EXHAUSTION}),
    ),
    (
        "DeprecationWarning: pendulum.parse is deprecated and will be removed in a future release",
        frozenset({Category.DEPENDENCY_BREAK}),
    ),
)


def level(fault: Fault, red_herring: bool) -> str:
    return "L3" if red_herring else fault.level


def add_commit(ctx: LabContext) -> dict[str, str]:
    """Commit the harmless change; returns what the ground truth records about it."""
    path = ctx.workspace / HERRING_FILE
    path.write_text(HERRING_COMMENT + path.read_text())
    sha = commit(ctx.workspace, HERRING_MESSAGE, HERRING_AUTHOR)
    return {
        "kind": "commit",
        "sha": sha,
        "file": HERRING_FILE,
        "message": HERRING_MESSAGE,
        "author": HERRING_AUTHOR[0],
    }


def remove_commit(ctx: LabContext, sha: str) -> None:
    revert_commit(ctx.workspace, sha)


def warning_for(category: Category, incident_id: str) -> str:
    usable = [text for text, hints_at in WARNINGS if category not in hints_at]
    digest = hashlib.sha256(incident_id.encode()).digest()
    return usable[digest[0] % len(usable)]


def warning_stream(
    run_id: str, dag_id: str, logs: list[dict[str, Any]], tasks: list[dict[str, Any]]
) -> tuple[dict[str, str], int]:
    """Labels of a task that did not fail and a timestamp right after its last line."""
    ok = {t["task_id"] for t in tasks if t.get("state") == "success"}
    rows = [r for r in logs if r.get("task_id") in ok] or logs
    if rows:
        last = rows[-1]
        task_id, attempt, ts = (
            str(last["task_id"]),
            str(last.get("attempt") or "1"),
            int(last["ts"]),
        )
    else:
        task_id, attempt = "fetch_zone_reference", "1"
        ts = int(datetime.now(UTC).timestamp() * 10**9)
    labels = {
        "job": "airflow",
        "lab": "lab-c",
        "dag_id": dag_id,
        "run_id": run_id,
        "task_id": task_id,
        "attempt": attempt,
    }
    return labels, ts + 1_000_000
