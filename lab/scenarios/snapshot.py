"""Snapshot v2: what offline replay (EV-5) needs beyond the text evidence.

Captured at the moment of the incident, before the fault is reverted:
- warehouse/: every table and view of the warehouse as zstd Parquet, with _index.json listing
  each one's kind, columns and rows (a view that no longer builds is recorded with its error);
- dbt_run_results/: the archived dbt results of the runs so far (quality-mcp's history);
- workspace.bundle: the workspace repository, fault and red-herring commits included.
Together they are a few hundred kilobytes per incident.
"""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path
from typing import Any

import duckdb

from lab.lab_c import dq
from lab.lab_c.workspace import WORKSPACE

VERSION = 2
WAREHOUSE_DIR, RUN_RESULTS_DIR, BUNDLE = "warehouse", "dbt_run_results", "workspace.bundle"
ARTIFACTS = (WAREHOUSE_DIR, RUN_RESULTS_DIR, BUNDLE)
BINARY_SUFFIXES = (".parquet", ".bundle")


def text_files(root: Path) -> list[Path]:
    """Every text file under root, in order: the snapshot's Parquet and git bundle are skipped."""
    return [p for p in sorted(root.rglob("*")) if p.is_file() and p.suffix not in BINARY_SUFFIXES]


def _warehouse(warehouse: Path, dest: Path) -> dict[str, Any]:
    dest.mkdir(parents=True)
    index: dict[str, Any] = {}
    with duckdb.connect(str(warehouse), read_only=True) as con:
        objects = con.execute(
            "SELECT table_schema, table_name, table_type FROM information_schema.tables "
            "WHERE table_catalog = current_database() ORDER BY 1, 2"
        ).fetchall()
        for schema, name, kind in objects:
            qualified = f'"{schema}"."{name}"'
            entry: dict[str, Any] = {"kind": "view" if kind == "VIEW" else "table"}
            try:
                columns = con.execute(f"DESCRIBE SELECT * FROM {qualified}").fetchall()
                rows = con.execute(f"SELECT count(*) FROM {qualified}").fetchall()[0][0]
                target = dest / f"{schema}.{name}.parquet"
                con.execute(
                    f"COPY (SELECT * FROM {qualified}) TO '{target}' "
                    "(FORMAT parquet, COMPRESSION zstd)"
                )
                entry |= {
                    "columns": [{"name": c[0], "type": c[1]} for c in columns],
                    "rows": int(rows),
                }
            except duckdb.Error as e:  # a view broken by the fault is evidence too
                entry["error"] = str(e).splitlines()[0][:500]
            index[f"{schema}.{name}"] = entry
    (dest / "_index.json").write_text(json.dumps(index, indent=2) + "\n")
    return index


def _bundle(workspace: Path, target: Path) -> None:
    cmd = ["git", "-c", "core.hooksPath=/dev/null", "bundle", "create", "-q", str(target), "--all"]
    subprocess.run(cmd, cwd=workspace, check=True, capture_output=True)  # noqa: S603


def capture(
    warehouse: Path,
    dest: Path,
    workspace: Path = WORKSPACE,
    run_results: Path = dq.RUN_RESULTS_DIR,
) -> list[str]:
    """Writes the snapshot artifacts into dest (an empty or missing folder); returns their names."""
    dest.mkdir(parents=True, exist_ok=True)
    _warehouse(warehouse, dest / WAREHOUSE_DIR)
    results = dest / RUN_RESULTS_DIR
    results.mkdir()
    for path in sorted(run_results.glob("*.json")) if run_results.is_dir() else []:
        shutil.copyfile(path, results / path.name)
    _bundle(workspace, dest / BUNDLE)
    return list(ARTIFACTS)


def install(staged: Path, incident: Path) -> None:
    """Moves captured artifacts into the incident's evidence folder."""
    evidence = incident / "evidence"
    evidence.mkdir(parents=True, exist_ok=True)
    for name in ARTIFACTS:
        if (staged / name).exists():
            shutil.move(str(staged / name), str(evidence / name))
