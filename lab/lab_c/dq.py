"""Keeps Lab C's data-quality results for quality-mcp.

dbt overwrites run_results.json on every build, so the DAG archives each build's file here, named
by time and run id. Contract results are kept in raw.contract_results by the ingest itself.
"""

from __future__ import annotations

import argparse
import re
import shutil
from datetime import UTC, datetime
from pathlib import Path

from lab.lab_c.data import ROOT

DQ_DIR = ROOT / "dq"
RUN_RESULTS_DIR = DQ_DIR / "dbt_run_results"
KEEP = 200  # newest files kept; older ones are removed


def archive(
    run_results: Path, run_id: str, dest: Path = RUN_RESULTS_DIR, now: datetime | None = None
) -> Path | None:
    """Copies a dbt run_results.json into the archive; None if dbt wrote none."""
    if not run_results.is_file():
        return None
    dest.mkdir(parents=True, exist_ok=True)
    stamp = (now or datetime.now(UTC)).strftime("%Y%m%dT%H%M%S%fZ")
    safe = re.sub(r"[^A-Za-z0-9_.+-]", "_", run_id)[:120]
    target = dest / f"{stamp}__{safe}.json"
    shutil.copyfile(run_results, target)
    for old in sorted(dest.glob("*.json"))[:-KEEP]:
        old.unlink(missing_ok=True)
    return target


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    cmd = sub.add_parser("archive", help="archive a dbt run_results.json")
    cmd.add_argument("run_results", type=Path)
    cmd.add_argument("--run-id", required=True)
    args = parser.parse_args(argv)
    target = archive(args.run_results, args.run_id)
    print(f"archived {target}" if target else f"no run_results at {args.run_results}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
