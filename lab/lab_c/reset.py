"""Reset Lab C to a known-good baseline.

Recreates the workspace repository, the daily landing files and the DuckDB warehouse, ingests
the baseline days and runs dbt build, so every scenario starts from the same green state.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path

from lab.lab_c import data, dq
from lab.lab_c.workspace import WORKSPACE, reset_workspace

BASELINE_DAYS = ("2024-01-01", "2024-01-02", "2024-01-03")


def dbt_build(workspace: Path = WORKSPACE, warehouse: Path = data.WAREHOUSE) -> None:
    dbt = Path(sys.executable).parent / "dbt"
    env = {**os.environ, "LAB_C_WAREHOUSE": str(warehouse)}
    subprocess.run(  # noqa: S603 - dbt binary from this virtualenv
        [str(dbt), "build", "--profiles-dir", ".", "--quiet"],
        cwd=workspace / "dbt",
        env=env,
        check=True,
    )


def reset(baseline_days: tuple[str, ...] = BASELINE_DAYS) -> dict[str, object]:
    sha = reset_workspace()
    for path in data.LANDING_DIR.glob("delivery_date=*/*.parquet"):
        path.chmod(0o644)
    shutil.rmtree(data.LANDING_DIR, ignore_errors=True)
    shutil.rmtree(dq.DQ_DIR, ignore_errors=True)  # quality results belong to the lab state
    partitions = data.split_daily()
    for path in (data.WAREHOUSE, Path(f"{data.WAREHOUSE}.wal")):
        path.unlink(missing_ok=True)
    zones = data.load_zones()
    rows = {day: data.ingest(day) for day in baseline_days}
    dbt_build()
    return {
        "workspace_commit": sha[:8],
        "landing_partitions": partitions,
        "zones": zones,
        "rows": rows,
    }


if __name__ == "__main__":
    summary = reset()
    print("lab-c reset: " + " ".join(f"{k}={v}" for k, v in summary.items()))
