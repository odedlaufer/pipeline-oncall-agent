"""The on-call service and its reports.

uv run python -m intake serve          receives alerts and investigates them
uv run python -m intake list           the latest incidents
uv run python -m intake show ID        one report (without an id, the latest)
uv run python -m intake approve ID     asks whether to apply a proven fix
uv run python -m intake demo           breaks the lab and goes through all of it
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import os
from pathlib import Path

import psycopg

from actions.airflow import AirflowOperator
from actions.approval import NotApproved
from gateway.client import Gateway
from intake import show
from intake.approve import approve
from intake.demo import demo
from intake.service import serve
from intake.store import Store
from lab.lab_c.data import LANDING_DIR, WAREHOUSE
from lab.lab_c.workspace import WORKSPACE
from mcp_servers.orchestrator.adapters import AirflowAdapter
from sandbox.runner import Pipeline
from workflows.activities import Activities

HOST, PORT = "127.0.0.1", 58100
DATA = Path("data/oncall")


def _store() -> Store:
    host = os.environ.get("ONCALL_DB", "localhost:55432")
    # The password goes in its own variable (libpq reads it), so no URL or log ever holds it.
    os.environ["PGPASSWORD"] = os.environ["ONCALL_APP_PASSWORD"]
    return Store(f"postgresql://oncall_app@{host}/oncall")


def _serve(store: Store) -> int:
    airflow = AirflowAdapter(
        url=os.environ.get("AIRFLOW_URL", "http://localhost:58080"),
        username="oncall_viewer",
        password=os.environ["AIRFLOW_VIEWER_PASSWORD"],
    )
    gateway = Gateway.from_env()
    gateway.cache_dir = DATA / "llm_cache"  # apart from the saved answers of the evals
    store.migrate()
    admin = AirflowOperator(airflow.url, "admin", os.environ["AIRFLOW_ADMIN_PASSWORD"])

    def rerun(name: str, run_id: str, dag_changed: bool) -> str:
        if dag_changed:
            admin.wait_for_code(name, WORKSPACE / pipeline.dag_file)
        return admin.rerun(name, run_id)

    pipeline = Pipeline(WORKSPACE, WAREHOUSE, LANDING_DIR)
    activities = Activities(
        store, gateway, airflow.get_run, DATA / "running", pipeline, airflow.pools, rerun
    )
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(serve(store, activities, os.environ.get("ONCALL_ALERT_TOKEN", ""), HOST, PORT))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("command", choices=("serve", "list", "show", "approve", "demo"))
    parser.add_argument("incident", nargs="?")
    args = parser.parse_args(argv)
    try:
        store = _store()
        if args.command == "serve":
            return _serve(store)
        if args.command == "demo":
            return demo(store)
        store.migrate()
        if args.command == "approve":
            return approve(store, args.incident)
        rows = store.latest()
        if args.command == "list":
            print(show.table(rows))
            return 0
        wanted = args.incident or (rows[0]["incident_id"] if rows else "")
        found = store.report(wanted)
        print(
            show.report(wanted, found, store.fix(wanted), store.outcome(wanted))
            if found
            else f"no report for {wanted or 'any incident'}"
        )
        return 0 if found else 1
    except NotApproved as e:
        print(f"FAILED: {e}")
    except KeyError as e:
        print(f"FAILED: {e.args[0]} is not set; run through make, which reads .env")
    except ValueError as e:
        print(f"FAILED: {e}")
    except RuntimeError as e:  # how the Temporal client says that it cannot connect
        print(f"FAILED: Temporal is not available (is its profile up?): {e}"[:300])
    except psycopg.OperationalError as e:
        print(f"FAILED: the database is not available (make up PROFILES=lab-c): {e}"[:300])
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
