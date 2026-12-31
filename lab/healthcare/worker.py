"""Stands in for the healthcare worker's Python (HDP_PYTHON): `worker.py -m <module> [args]`.

deid.build and dbt really run, on the project's own hand-written patients (its golden test). The
other steps need Splink, Presidio, R or the full data, so they only say that they did not run.
Runs in the healthcare project's environment, so it imports nothing from this repository.
"""

import json
import os
import shutil
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path


def load_patients() -> None:
    import psycopg
    from deid.build import rebuild
    from deid.keys import Keys
    from tests.golden import test_golden as golden

    golden.HERE = Path(os.environ["RECORD_PATIENTS"])
    with psycopg.connect(os.environ["HDP_DATABASE_URL"]) as conn:
        conn.execute("SET TimeZone = 'UTC'")
        # A new delivery replaces the last one. What dbt built stays, as on the real platform.
        tables = conn.execute(
            "SELECT format('%I.%I', schemaname, tablename) FROM pg_tables "
            "WHERE schemaname IN ('raw_phi', 'mpi')"
        ).fetchall()
        conn.execute("TRUNCATE " + ", ".join(name for (name,) in tables))
        if conn.execute("SELECT FROM vocab.concept LIMIT 1").fetchone() is None:
            golden.load_vocabulary(conn)
        golden.link_persons(conn, golden.load_fhir(conn))
        print(json.dumps(rebuild(conn, Keys(golden.KEY), golden.TODAY), default=str))


def main() -> int:
    _, module, *args = sys.argv[1:]
    if module == "deid.build":
        load_patients()
        return 0
    if module != "hdp_env.dbt_runner":
        print(f"{module}: not run in this recording")
        return 0
    done = subprocess.run([sys.executable, "-m", module, *args], check=False)  # noqa: S603
    results = Path("dbt/target/run_results.json")
    if args[0] == "build" and results.exists():
        stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
        name = f"{stamp}__{os.environ['AIRFLOW_CTX_DAG_RUN_ID']}.json"
        shutil.copyfile(results, Path(os.environ["RECORD_RUN_RESULTS"]) / name)
    return done.returncode


if __name__ == "__main__":
    sys.exit(main())
