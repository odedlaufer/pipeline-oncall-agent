"""The on-call service and its reports.

uv run python -m intake serve          receives alerts and investigates them
uv run python -m intake list           the latest incidents
uv run python -m intake show ID        one report (without an id, the latest)
"""

from __future__ import annotations

import argparse
import os
import threading
from pathlib import Path

import psycopg
import uvicorn

from gateway.client import Gateway
from intake import show
from intake.investigate import investigate_incident
from intake.service import Worker, app
from intake.store import Store
from mcp_servers.orchestrator.adapters import AirflowAdapter

HOST, PORT = "127.0.0.1", 58100
CACHE = Path("data/oncall/llm_cache")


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
    gateway.cache_dir = CACHE  # apart from the saved answers of the evals
    worker = Worker(store, lambda i: investigate_incident(store, i, gateway, airflow.get_run))
    web = app(store, os.environ.get("ONCALL_ALERT_TOKEN", ""), worker.wake)
    store.migrate()
    threading.Thread(target=worker.run, daemon=True).start()
    print(f"waiting for alerts on http://{HOST}:{PORT} (Ctrl+C stops)", flush=True)
    uvicorn.run(web, host=HOST, port=PORT, log_level="warning")
    worker.stop()
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("command", choices=("serve", "list", "show"))
    parser.add_argument("incident", nargs="?")
    args = parser.parse_args(argv)
    try:
        store = _store()
        if args.command == "serve":
            return _serve(store)
        store.migrate()
        rows = store.latest()
        if args.command == "list":
            print(show.table(rows))
            return 0
        wanted = args.incident or (rows[0]["incident_id"] if rows else "")
        found = store.report(wanted)
        print(show.report(wanted, found) if found else f"no report for {wanted or 'any incident'}")
        return 0 if found else 1
    except KeyError as e:
        print(f"FAILED: {e.args[0]} is not set; run through make, which reads .env")
    except ValueError as e:
        print(f"FAILED: {e}")
    except psycopg.OperationalError as e:
        print(f"FAILED: the database is not available (make up PROFILES=lab-c): {e}"[:300])
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
