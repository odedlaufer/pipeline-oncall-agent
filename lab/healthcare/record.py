"""Records the healthcare incidents: good runs, one broken run, and a snapshot of what is left.

    uv run python -m lab.healthcare.record --project ~/healthcare-data-platform

The project's own DAG runs on a real Airflow (AIRFLOW_URL, AIRFLOW_HOME) against a scratch Postgres
(HDP_SCRATCH_DSN, whose database is dropped and created again). lab/healthcare/worker.py says which
of its steps really run. Airflow must have been started with the variables that worker_env() gives.
The snapshot has only the de-identified schemas, and not the table that links pseudonyms to people.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import duckdb
import psycopg

from lab.faults.base import GroundTruth
from lab.healthcare.faults import FAULTS, Scene
from lab.lab_c.workspace import commit, git
from lab.scenarios import snapshot
from lab.scenarios.runner import write_incident
from mcp_servers.common.platform import HEALTHCARE
from mcp_servers.orchestrator.adapters import AirflowAdapter

OUT = Path("evals/datasets/healthcare")
WORK = Path("/opt/healthcare")  # a fixed place, so that no path of this machine is recorded
DAYS = ("2026-12-28", "2026-12-29", "2026-12-30")  # the last one fails
# Folders of the project whose history is kept in the snapshot.
TRACKED = ("dbt", "airflow/dags", "hdp_env/__init__.py", "hdp_env/dbt_runner.py")
IDENTIFYING = {"deid.person_map"}
HARMLESS = ("dbt/models/marts/length_of_stay.sql", "docs(marts): name the unit of a stay's length")
AUTHOR = ("Dana Levi", "dev@example.com")
RUN = ("run_id", "run_type", "state", "logical_date", "start_date", "end_date")
TASK = ("task_id", "state", "try_number", "start_date", "end_date", "duration")
TYPES = {
    "bigint": "BIGINT",
    "boolean": "BOOLEAN",
    "date": "DATE",
    "double precision": "DOUBLE",
    "integer": "INTEGER",
    "numeric": "DOUBLE",
    "timestamp with time zone": "TIMESTAMP",
    "timestamp without time zone": "TIMESTAMP",
}


def worker_env(project: Path, dsn: str) -> dict[str, str]:
    """What the DAG's commands read, to start Airflow with."""
    return {
        "HDP_CODE": str(WORK / "code"),
        "HDP_PYTHON": str(WORK / "python"),
        "HDP_DATABASE_URL": dsn,
        "PYTHONPATH": str(project),
        "RECORD_PATIENTS": str(WORK / "patients"),
        "RECORD_RUN_RESULTS": str(WORK / "run_results"),
    }


def _shell(*command: str, cwd: Path | None = None, stdin: bytes | None = None) -> bytes:
    done = subprocess.run(command, cwd=cwd, input=stdin, capture_output=True, check=False)  # noqa: S603
    if done.returncode:
        raise RuntimeError(f"{command[0]} failed: {done.stderr.decode()[-500:]}")
    return done.stdout


def prepare(project: Path) -> None:
    """The project's tracked folders with their real history, and the patients to deliver."""
    shutil.rmtree(WORK, ignore_errors=True)
    for name in ("code", "patients", "run_results"):
        (WORK / name).mkdir(parents=True)
    history = _shell("git", "fast-export", "main", "--", *TRACKED, cwd=project)
    # Only the names of the authors are kept.
    history = re.sub(rb"(?m)^((?:author|committer) .*) <[^>]*>", rb"\1 <dev@example.com>", history)
    git(WORK / "code", "init", "-q", "-b", "main")
    _shell("git", "fast-import", "--quiet", cwd=WORK / "code", stdin=history)
    git(WORK / "code", "checkout", "-q", "main")
    (WORK / "code/.git/info/exclude").write_text("target/\nlogs/\n__pycache__/\n.user.yml\n")
    for name in ("fhir.json", "vocabulary.json"):
        shutil.copyfile(project / "tests/golden" / name, WORK / "patients" / name)
    python, worker = project / ".venv/bin/python", Path(__file__).with_name("worker.py").resolve()
    script = f'#!/bin/sh\nexec {shlex.quote(str(python))} {shlex.quote(str(worker))} "$@"\n'
    (WORK / "python").write_text(script)
    (WORK / "python").chmod(0o755)


def fresh_database(project: Path, dsn: str) -> None:
    """The project's schema without pgaudit, which a plain Postgres does not have."""
    server, _, name = dsn.rpartition("/")
    with psycopg.connect(f"{server}/postgres", autocommit=True) as admin:
        admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)'.encode())
        admin.execute(f'CREATE DATABASE "{name}"'.encode())
    for path in sorted((project / "governance/migrations").glob("*.sql")):
        up = path.read_text().split("-- migrate:down")[0]
        statements = "\n".join(
            line for line in up.splitlines() if not re.search(r"EXTENSION.*pgaudit", line)
        )
        with psycopg.connect(dsn, autocommit=True) as con:
            con.execute(statements.encode())


class Airflow(AirflowAdapter):
    def run(self, day: str, timeout_s: float = 600) -> str:
        """Starts the run of a day and waits for it; returns its state."""
        dag, run_id = self._dag(HEALTHCARE.pipeline), f"manual__{day}"
        self._get(f"/api/v2/dags/{dag}")  # logs in
        body = {"dag_run_id": run_id, "logical_date": f"{day}T00:00:00Z"}
        self._send("POST", f"/api/v2/dags/{dag}/dagRuns", body, token=self._token)
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            state = str(self._get(f"/api/v2/dags/{dag}/dagRuns/{run_id}")["state"])
            if state in ("success", "failed"):
                return state
            time.sleep(2)
        raise TimeoutError(f"{run_id} did not finish")

    def forget_runs(self) -> None:
        path = f"/api/v2/dags/{self._dag(HEALTHCARE.pipeline)}/dagRuns"
        for run in self._get(path)["dag_runs"]:
            _delete(self, f"{path}/{run['dag_run_id']}")

    def record(self, run_id: str) -> dict[str, Any]:
        path = f"/api/v2/dags/{self._dag(HEALTHCARE.pipeline)}/dagRuns"
        runs = self._get(f"{path}?order_by=-logical_date")["dag_runs"]
        tasks = self._get(f"{path}/{run_id}/taskInstances")["task_instances"]
        rows = [{"run_id": r["dag_run_id"], **{k: r[k] for k in RUN if k in r}} for r in runs]
        return {
            "airflow_dag_run.json": next(r for r in rows if r["run_id"] == run_id),
            "airflow_recent_runs.json": rows,
            "airflow_task_instances.json": [{k: t[k] for k in TASK} for t in tasks],
        }


def _delete(airflow: AirflowAdapter, path: str) -> None:
    import urllib.request

    request = urllib.request.Request(  # noqa: S310 - the adapter refuses other schemes
        airflow.url + path, headers={"Authorization": f"Bearer {airflow._token}"}, method="DELETE"
    )
    urllib.request.urlopen(request, timeout=30).close()  # noqa: S310


def task_logs(home: Path, run_id: str) -> list[dict[str, str]]:
    """The lines Airflow wrote for each task, as the log store would hold them."""
    rows = []
    for path in (home / "logs" / f"dag_id={HEALTHCARE.pipeline}" / f"run_id={run_id}").glob("*/*"):
        task, attempt = path.parent.name.removeprefix("task_id="), path.stem.split("=")[1]
        for line in path.read_text().splitlines():
            try:
                moment = datetime.fromisoformat(json.loads(line)["timestamp"])
            except (ValueError, KeyError):
                continue
            ts = str(int(moment.timestamp() * 10**9))
            rows.append({"ts": ts, "task_id": task, "attempt": attempt, "line": line})
    return sorted(rows, key=lambda r: int(r["ts"]))


def copy_warehouse(dsn: str, target: Path) -> None:
    """The schemas the agent may read, as a DuckDB file. Times become UTC."""
    with psycopg.connect(dsn) as pg, duckdb.connect(str(target)) as con:
        pg.execute("SET TimeZone = 'UTC'")
        found = pg.execute(
            "SELECT table_schema, table_name, column_name, data_type "
            "FROM information_schema.columns WHERE table_schema = ANY(%s) "
            "ORDER BY table_schema, table_name, ordinal_position",
            [list(HEALTHCARE.schemas)],
        ).fetchall()
        tables: dict[str, list[tuple[str, str]]] = {}
        for schema, table, column, kind in found:
            if f"{schema}.{table}" not in IDENTIFYING:
                tables.setdefault(f'"{schema}"."{table}"', []).append((column, kind))
        for schema in HEALTHCARE.schemas:
            con.execute(f"CREATE SCHEMA {schema}")
        for name, columns in tables.items():
            types = ", ".join(f'"{c}" {TYPES.get(kind, "VARCHAR")}' for c, kind in columns)
            con.execute(f"CREATE TABLE {name} ({types})")
            shown = ", ".join(
                f"\"{c}\" AT TIME ZONE 'UTC'"
                if kind == "timestamp with time zone"
                else f'"{c}"'
                if kind in TYPES
                else f'"{c}"::text'
                for c, kind in columns
            )
            rows = pg.execute(f"SELECT {shown} FROM {name}".encode()).fetchall()
            if rows:
                marks = ", ".join("?" * len(columns))
                con.executemany(f"INSERT INTO {name} VALUES ({marks})", rows)


def record(project: Path, dsn: str, airflow: Airflow, home: Path, number: int) -> Path:
    fault, started = FAULTS[number], datetime.now(UTC)
    prepare(project)
    airflow.forget_runs()
    # Airflow adds to the log of a run with the same id: without this, the last incident shows.
    shutil.rmtree(home / "logs" / f"dag_id={HEALTHCARE.pipeline}", ignore_errors=True)
    code = WORK / "code"

    def sql(statement: str) -> None:
        with psycopg.connect(dsn, autocommit=True) as con:
            con.execute(statement.encode())

    truth: GroundTruth | None = None
    fresh_database(project, dsn)
    for day in DAYS:
        if day == DAYS[-1]:
            scene = Scene(code, WORK / "patients", lambda text: commit(code, text, AUTHOR), sql)
            truth = fault(scene)
            # Every failed run follows a harmless commit: a recent commit alone says nothing.
            path, message = HARMLESS
            text = (code / path).read_text()
            (code / path).write_text(text.replace("-- FR-AN2: length", "-- FR-AN2, days: length"))
            commit(code, message, AUTHOR)
        state, wanted = airflow.run(day), "failed" if day == DAYS[-1] else "success"
        if state != wanted:
            raise RuntimeError(f"the run of {day} ended as {state}, not {wanted}")
    assert truth is not None  # noqa: S101 - set on the last day
    run_id = f"manual__{DAYS[-1]}"
    evidence = airflow.record(run_id)
    evidence["logs.jsonl"] = task_logs(home, run_id)
    failed = [t for t in evidence["airflow_task_instances.json"] if t["state"] == "failed"]
    incident = f"{HEALTHCARE.name}__{truth.fault_id}"
    scenario = {
        "incident_id": incident,
        "lab": HEALTHCARE.name,
        "fault_id": truth.fault_id,
        "project_commit": git(project, "rev-parse", "HEAD"),
        "run_state": "failed",
        "started_at": started.isoformat(),
        "finished_at": datetime.now(UTC).isoformat(),
    }
    alert = {
        "source": "airflow",
        "dag_id": HEALTHCARE.pipeline,
        "run_id": run_id,
        "logical_date": evidence["airflow_dag_run.json"]["logical_date"],
        "state": "failed",
        "failed_tasks": [t["task_id"] for t in failed],
        "skipped_tasks": [],
    }
    files = {"alert.json": alert, "ground_truth.json": truth.to_dict(), "scenario.json": scenario}
    write_incident(OUT / incident, files | {f"evidence/{k}": v for k, v in evidence.items()})
    with tempfile.TemporaryDirectory() as tmp:
        warehouse = Path(tmp) / "warehouse.duckdb"
        copy_warehouse(dsn, warehouse)
        snapshot.capture(warehouse, Path(tmp) / "staged", code, WORK / "run_results")
        snapshot.install(Path(tmp) / "staged", OUT / incident)
    return OUT / incident


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--project", type=Path, required=True, help="healthcare-data-platform")
    parser.add_argument("--env", action="store_true", help="print the variables for Airflow")
    parser.add_argument("--only", type=int, choices=range(len(FAULTS)))
    args = parser.parse_args()
    project, dsn = args.project.resolve(), os.environ["HDP_SCRATCH_DSN"]
    if urlsplit(dsn).hostname not in ("127.0.0.1", "localhost"):
        raise SystemExit("HDP_SCRATCH_DSN is dropped and created again: use a local one")
    if args.env:
        prepare(project)
        for key, value in worker_env(project, dsn).items():
            print(f"export {key}={shlex.quote(value)}")
        return 0
    airflow = Airflow(
        os.environ.get("AIRFLOW_URL", "http://127.0.0.1:8080"),
        "admin",
        os.environ["AIRFLOW_ADMIN_PASSWORD"],
        frozenset({HEALTHCARE.pipeline}),
    )
    home = Path(os.environ["AIRFLOW_HOME"])
    for number in range(len(FAULTS)) if args.only is None else [args.only]:
        print(f"recorded {record(project, dsn, airflow, home, number)}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
