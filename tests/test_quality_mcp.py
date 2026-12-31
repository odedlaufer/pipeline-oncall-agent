import ast
import json
import os
import shutil
import subprocess
import sys
from collections.abc import Callable, Coroutine
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import anyio
import duckdb
import pytest
from mcp import Client, StdioServerParameters
from mcp.types import CallToolResult, TextContent

from lab.lab_c import dq
from lab.lab_c.contract import ContractViolationError
from lab.lab_c.data import ingest
from mcp_servers.common.calls import ToolCall
from mcp_servers.common.redaction import Redactor
from mcp_servers.lineage.backend import DbtLineage
from mcp_servers.quality.backend import DbtQuality
from mcp_servers.quality.server import build_server

ROOT = Path(__file__).resolve().parents[1]
GOOD = "2 AS VendorID, 1.0 AS RatecodeID, 'N' AS store_and_fwd_flag, 1 AS trip_type"
NOW = datetime.now(UTC)


def _deliver(landing: Path, day: str, bad: int, total: int) -> None:
    part = landing / f"delivery_date={day}"
    part.mkdir(parents=True)
    duckdb.execute(
        f"COPY (SELECT i AS trip_no, {GOOD}, "
        f"CASE WHEN i < {bad} THEN 7.0 ELSE 1.0 END AS payment_type FROM range({total}) t(i)) "
        f"TO '{part / 'data_0.parquet'}' (FORMAT parquet)"
    )


@pytest.fixture(scope="module")
def lineage(tmp_path_factory: pytest.TempPathFactory) -> DbtLineage:
    project = tmp_path_factory.mktemp("quality") / "dbt"
    shutil.copytree(
        ROOT / "lab/lab_c/dbt", project, ignore=shutil.ignore_patterns("target", "logs")
    )
    return DbtLineage(project)


def _uid(lineage: DbtLineage, label: str, asset: str = "model.lab_c.stg_green_trips") -> str:
    graph = lineage.graph()
    return next(uid for uid, (keys, lab) in graph.tests.items() if asset in keys and lab == label)


@pytest.fixture
def lab(tmp_path: Path, lineage: DbtLineage) -> DbtQuality:
    landing, warehouse = tmp_path / "landing", tmp_path / "warehouse.duckdb"
    _deliver(landing, "2024-01-05", bad=1, total=200)
    _deliver(landing, "2024-01-06", bad=50, total=200)
    ingest("2024-01-05", landing, warehouse)
    with pytest.raises(ContractViolationError):
        ingest("2024-01-06", landing, warehouse)
    results = tmp_path / "run_results"
    not_null, unique = _uid(lineage, "not_null(pickup_zone_id)"), _uid(lineage, "unique(trip_id)")

    def build(at: datetime, run_id: str, not_null_status: str, failures: int) -> None:
        src = tmp_path / "run_results.json"
        src.write_text(
            json.dumps(
                {
                    "results": [
                        {
                            "unique_id": "model.lab_c.stg_green_trips",
                            "status": "success",
                            "failures": None,
                            "message": "OK",
                        },
                        {"unique_id": unique, "status": "pass", "failures": 0, "message": None},
                        {
                            "unique_id": not_null,
                            "status": not_null_status,
                            "failures": failures,
                            "message": f"Got {failures} results, configured to fail if != 0"
                            if failures
                            else None,
                        },
                        {
                            "unique_id": "model.lab_c.fct_daily_zone_revenue",
                            "status": "skipped",
                            "failures": None,
                        },
                    ]
                }
            )
        )
        dq.archive(src, run_id, results, now=at)

    build(NOW - timedelta(days=10), "manual__2023-12-20", "pass", 0)  # outside the 7-day window
    build(NOW - timedelta(days=2), "manual__2024-01-04", "pass", 0)
    build(NOW - timedelta(hours=1), "manual__2024-01-05", "fail", 12)
    return DbtQuality(warehouse, results, lineage)


def _run(
    quality: DbtQuality, fn: Callable[[Client], Coroutine[Any, Any, Any]]
) -> tuple[Any, list[ToolCall]]:
    calls: list[ToolCall] = []
    server = build_server(quality, Redactor(), calls.append)

    async def main() -> Any:
        async with Client(server) as client:
            return await fn(client)

    return anyio.run(main), calls


def _text(result: CallToolResult) -> str:
    assert isinstance(result.content[0], TextContent)
    return result.content[0].text


def _body(result: CallToolResult) -> Any:
    return json.loads(_text(result).split("\n---\n", 1)[1].rsplit("\n", 1)[0])


def test_check_results_show_what_fails_now(lab: DbtQuality) -> None:
    async def fn(c: Client) -> Any:
        return await c.call_tool("get_check_results", {"asset": "stg_green_trips"})

    result, calls = _run(lab, fn)
    body = _body(result)
    assert body["asset"] == "main.stg_green_trips"
    assert [(f["check"], f["status"], f["failures"]) for f in body["failing_now"]] == [
        ("not_null(pickup_zone_id)", "fail", 12)
    ]
    assert body["failing_now"][0]["run_id"] == "manual__2024-01-05"
    latest = {r["check"]: r["status"] for r in body["latest"]}
    assert latest == {
        "build": "success",
        "unique(trip_id)": "pass",
        "not_null(pickup_zone_id)": "fail",
    }
    # Two builds in the window. What did not fail is only in "latest".
    assert [r["check"] for r in body["history"]] == ["not_null(pickup_zone_id)"] * 2
    assert "relationships(pickup_zone_id)" in body["checks_known"]
    assert calls[0].allowed and calls[0].error is None


def test_window_limits_the_history(lab: DbtQuality) -> None:
    async def fn(c: Client) -> Any:
        recent = await c.call_tool(
            "get_check_results", {"asset": "stg_green_trips", "window": "3h"}
        )
        old = await c.call_tool("get_check_results", {"asset": "stg_green_trips", "window": "30d"})
        return recent, old

    (recent, old), _ = _run(lab, fn)
    assert {r["run_id"] for r in _body(recent)["history"]} == {"manual__2024-01-05"}
    assert len(_body(old)["history"]) == 3


def test_contract_results_for_the_raw_table(lab: DbtQuality) -> None:
    async def fn(c: Client) -> Any:
        return await c.call_tool("get_check_results", {"asset": "raw.green_trips"})

    result, _ = _run(lab, fn)
    body = _body(result)
    contracts = {r["delivery_date"]: r for r in body["latest"] if r["kind"] == "data_contract"}
    assert contracts["2024-01-06"]["status"] == "rejected"
    assert contracts["2024-01-06"]["message"] == "50 of 200 rows rejected (25.0%; max 1%)"
    assert contracts["2024-01-05"]["status"] == "passed_with_quarantine"
    assert [f["delivery_date"] for f in body["failing_now"]] == ["2024-01-06", "2024-01-05"]


def test_quarantine_stats(lab: DbtQuality) -> None:
    async def fn(c: Client) -> Any:
        everything = await c.call_tool("get_quarantine_stats", {})
        one_day = await c.call_tool("get_quarantine_stats", {"day": "2024-01-05"})
        return everything, one_day

    (everything, one_day), _ = _run(lab, fn)
    days = _body(everything)["days"]
    assert [d["delivery_date"] for d in days] == ["2024-01-06", "2024-01-05"]
    assert days[0] == {
        "delivery_date": "2024-01-06",
        "quarantined_rows": 50,
        "total_rows": 200,
        "contract_status": "rejected",
        "by_rule": {"payment_type": 50},
        "top_values": {"payment_type=7.0": 50},
    }
    assert [d["quarantined_rows"] for d in _body(one_day)["days"]] == [1]


def test_empty_lab_and_bad_input(tmp_path: Path, lineage: DbtLineage) -> None:
    warehouse = tmp_path / "warehouse.duckdb"
    duckdb.connect(str(warehouse)).close()
    quality = DbtQuality(warehouse, tmp_path / "none", lineage)

    async def fn(c: Client) -> Any:
        return (
            await c.call_tool("get_quarantine_stats", {}),
            await c.call_tool("get_check_results", {"asset": "raw.green_trips"}),
            await c.call_tool("get_quarantine_stats", {"day": "yesterday"}),
            await c.call_tool("get_check_results", {"asset": "raw.yellow_trips"}),
        )

    (quarantine, checks, bad_day, unknown), calls = _run(quality, fn)
    assert _body(quarantine)["note"] == "nothing has been quarantined yet"
    assert _body(checks)["note"] == "no results in this window"
    assert bad_day.is_error and "day must be YYYY-MM-DD" in _text(bad_day) and not calls[2].allowed
    assert (
        unknown.is_error and "unknown asset" in _text(unknown) and calls[3].error == "LineageError"
    )


def test_unreadable_results_file_is_reported(lab: DbtQuality) -> None:
    (lab.run_results_dir / f"{NOW:%Y%m%dT%H%M%S%f}Z__broken.json").write_text("{not json")

    async def fn(c: Client) -> Any:
        return await c.call_tool("get_check_results", {"asset": "stg_green_trips"})

    result, calls = _run(lab, fn)
    assert result.is_error and "unreadable dbt results file" in _text(result)
    assert calls[0].error == "QualityError"


def test_archive_names_and_prunes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    src, dest = tmp_path / "run_results.json", tmp_path / "archive"
    assert dq.archive(src, "manual__x", dest) is None  # dbt wrote nothing
    src.write_text("{}")
    monkeypatch.setattr(dq, "KEEP", 3)
    for i in range(5):
        dq.archive(
            src, "scheduled__2024-01-05T00:00:00+00:00", dest, now=NOW + timedelta(seconds=i)
        )
    names = sorted(p.name for p in dest.iterdir())
    assert len(names) == 3 and names[-1].endswith("__scheduled__2024-01-05T00_00_00+00_00.json")


def _dbt_build_command() -> str:
    """The dbt_build task's bash_command, read from the DAG file without importing Airflow."""
    tree = ast.parse((ROOT / "lab/lab_c/dags/lab_c_daily.py").read_text())
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and any(
            k.arg == "task_id" and getattr(k.value, "value", None) == "dbt_build"
            for k in node.keywords
        ):
            expr = next(k.value for k in node.keywords if k.arg == "bash_command")
            return ast.unparse(expr)
    raise AssertionError("no dbt_build task")


@pytest.mark.parametrize("dbt_exit", [0, 1])
def test_dag_archives_results_and_keeps_dbt_exit_code(tmp_path: Path, dbt_exit: int) -> None:
    bin_dir, dbt_dir, target = tmp_path / "bin", tmp_path / "dbt", tmp_path / "dbt-tmp"
    bin_dir.mkdir()
    dbt_dir.mkdir()
    wrapper = bin_dir / "python"  # a symlinked venv interpreter would lose the venv's packages
    wrapper.write_text(f'#!/bin/sh\nexec "{sys.executable}" "$@"\n')
    wrapper.chmod(0o755)
    fake = bin_dir / "dbt"
    fake.write_text(
        f"#!/bin/sh\nmkdir -p {target}/target\n"
        f"echo '{{\"results\": []}}' > {target}/target/run_results.json\nexit {dbt_exit}\n"
    )
    fake.chmod(0o755)
    command = eval(  # noqa: S307 - the DAG's own f-string, evaluated with test paths
        _dbt_build_command(), {"VENV_BIN": str(bin_dir), "DBT_DIR": str(dbt_dir)}
    )
    command = command.replace("/tmp/dbt", str(target))  # noqa: S108 - the DAG's path, replaced
    command = command.replace("{{ run_id }}", "manual__2024-01-05")
    env = {**os.environ, "PYTHONPATH": str(ROOT), "LAB_C_DATA_DIR": str(tmp_path / "lab_c")}
    result = subprocess.run(["bash", "-c", command], env=env, capture_output=True, text=True)  # noqa: S603, S607
    assert result.returncode == dbt_exit, result.stderr
    archived = list((tmp_path / "lab_c/dq/dbt_run_results").glob("*__manual__2024-01-05.json"))
    assert len(archived) == 1, (result.stdout, result.stderr)


def test_fault_anchors_still_match_the_dag() -> None:
    text = (ROOT / "lab/lab_c/dags/lab_c_daily.py").read_text()
    assert 'f"cd {DBT_DIR} && ' in text  # resource_memory_cap
    assert '        task_id="dbt_build",\n' in text  # orchestration_missing_pool


def test_runs_as_a_stdio_server(lab: DbtQuality) -> None:
    params = StdioServerParameters(
        command=sys.executable,
        args=["-m", "mcp_servers.quality"],
        env={
            **os.environ,
            "WAREHOUSE_PATH": str(lab.warehouse),
            "DQ_RUN_RESULTS_DIR": str(lab.run_results_dir),
            "DBT_PROJECT_DIR": str(lab.lineage.project),
        },
        cwd=str(ROOT),
    )

    async def main() -> CallToolResult:
        async with Client(params) as client:
            return await client.call_tool("get_quarantine_stats", {"day": "2024-01-06"})

    result = anyio.run(main)
    assert not result.is_error and '"quarantined_rows": 50' in _text(result)
