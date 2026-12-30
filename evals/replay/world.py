"""Rebuilds an incident's world from its snapshot, in a temporary folder.

- the warehouse: a DuckDB file with every recorded table and view, built from the Parquet (a view
  the fault broke is rebuilt as one that raises the recorded error);
- the workspace: the repository cloned from the git bundle, fault commits included;
- the landing: the schema of each recorded day's file (or the error reading it), as recorded;
- the clock: the time the run finished, so "the last N days" means what it meant then.
Insufficient-evidence incidents have no warehouse or workspace; those stay None.
"""

from __future__ import annotations

import json
import shutil
import subprocess
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import duckdb

from lab.scenarios import snapshot
from mcp_servers.common.platform import PLATFORMS, Platform


@dataclass(frozen=True)
class World:
    incident: Path
    evidence: Path
    scenario: dict[str, Any]
    alert: dict[str, Any]
    now: datetime
    warehouse: Path | None
    workspace: Path | None
    landing: dict[str, list[dict[str, str]]]
    run_results: Path
    platform: Platform


def _q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _warehouse(evidence: Path, target: Path) -> Path | None:
    folder = evidence / snapshot.WAREHOUSE_DIR
    if not (folder / "_index.json").exists():
        return None
    index = json.loads((folder / "_index.json").read_text())
    with duckdb.connect(str(target)) as con:
        for qualified, entry in index.items():
            schema, name = qualified.split(".", 1)
            con.execute(f"CREATE SCHEMA IF NOT EXISTS {_q(schema)}")
            if "error" in entry:
                # Views cannot take parameters: the recorded message is quoted as a literal.
                message = ("recorded error: " + entry["error"]).replace("'", "''")
                con.execute(
                    f"CREATE VIEW {_q(schema)}.{_q(name)} AS SELECT error('{message}') AS broken"
                )
            else:
                con.execute(
                    f"CREATE TABLE {_q(schema)}.{_q(name)} AS SELECT * FROM read_parquet(?)",  # noqa: S608
                    [str(folder / f"{qualified}.parquet")],
                )
    return target


def _workspace(evidence: Path, target: Path) -> Path | None:
    bundle = evidence / snapshot.BUNDLE
    if not bundle.exists():
        return None
    cmd = ["git", "-c", "core.hooksPath=/dev/null", "clone", "-q", str(bundle), str(target)]
    subprocess.run(cmd, check=True, capture_output=True)  # noqa: S603
    return target


def _landing(evidence: Path) -> dict[str, list[dict[str, str]]]:
    recorded = evidence / "landing_schemas.json"
    return dict(json.loads(recorded.read_text())) if recorded.exists() else {}


@contextmanager
def open_world(incident: Path) -> Iterator[World]:
    evidence = incident / "evidence"
    scenario = json.loads((incident / "scenario.json").read_text())
    root = Path(tempfile.mkdtemp(prefix="replay-"))
    try:
        yield World(
            incident=incident,
            evidence=evidence,
            scenario=scenario,
            alert=json.loads((incident / "alert.json").read_text()),
            now=datetime.fromisoformat(scenario["finished_at"]),
            warehouse=_warehouse(evidence, root / "warehouse.duckdb"),
            workspace=_workspace(evidence, root / "workspace"),
            landing=_landing(evidence),
            run_results=evidence / snapshot.RUN_RESULTS_DIR,
            platform=PLATFORMS[scenario["lab"]],
        )
    finally:
        shutil.rmtree(root, ignore_errors=True)
