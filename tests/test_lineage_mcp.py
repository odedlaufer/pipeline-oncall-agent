import json
import os
import shutil
import sys
from collections.abc import Callable, Coroutine
from pathlib import Path
from typing import Any

import anyio
import pytest
from mcp import Client, StdioServerParameters
from mcp.types import CallToolResult, TextContent

from mcp_servers.common.calls import ToolCall
from mcp_servers.common.redaction import Redactor
from mcp_servers.lineage.backend import DbtLineage
from mcp_servers.lineage.server import build_server

TEMPLATE = Path("lab/lab_c/dbt")


@pytest.fixture(scope="module")
def project(tmp_path_factory: pytest.TempPathFactory) -> Path:
    path = tmp_path_factory.mktemp("lineage") / "dbt"
    shutil.copytree(TEMPLATE, path, ignore=shutil.ignore_patterns("target", "logs"))
    return path


@pytest.fixture(scope="module")
def lineage(project: Path) -> DbtLineage:
    return DbtLineage(project)  # one real dbt parse for the whole module


def _run(
    lineage: DbtLineage, fn: Callable[[Client], Coroutine[Any, Any, Any]]
) -> tuple[Any, list[ToolCall]]:
    calls: list[ToolCall] = []
    server = build_server(lineage, Redactor(), calls.append)

    async def main() -> Any:
        async with Client(server) as client:
            return await fn(client)

    return anyio.run(main), calls


def _text(result: CallToolResult) -> str:
    assert isinstance(result.content[0], TextContent)
    return result.content[0].text


def _body(result: CallToolResult) -> Any:
    return json.loads(_text(result).split("\n---\n", 1)[1].rsplit("\n", 1)[0])


def test_upstream_reaches_past_dbt_to_the_loading_task(lineage: DbtLineage) -> None:
    async def fn(c: Client) -> Any:
        full = await c.call_tool("upstream", {"asset": "fct_daily_zone_revenue", "depth": 5})
        one = await c.call_tool("upstream", {"asset": "main.fct_daily_zone_revenue", "depth": 1})
        return full, one

    (full, one), calls = _run(lineage, fn)
    nodes = {n["name"]: n for n in _body(full)["nodes"]}
    assert nodes["main.stg_green_trips"]["depth"] == 1
    assert nodes["raw.green_trips"] == {
        "depth": 2,
        "name": "raw.green_trips",
        "type": "source",
        "owner": "data-platform@example.invalid",
    }
    assert nodes["airflow:lab_c_daily.ingest_landing"]["depth"] == 3
    assert nodes["origin:TLC green taxi daily delivery (landing parquet)"]["depth"] == 4
    assert ["raw.green_trips", "main.stg_green_trips"] in _body(full)["edges"]
    assert [n["name"] for n in _body(one)["nodes"]] == [
        "main.stg_green_trips",
        "main.stg_taxi_zones",
    ]
    assert all(c.allowed and c.error is None for c in calls)


def test_downstream_shows_what_a_failure_affects_with_its_tests(lineage: DbtLineage) -> None:
    async def fn(c: Client) -> Any:
        return await c.call_tool("downstream", {"asset": "raw.green_trips"})

    result, _ = _run(lineage, fn)
    nodes = _body(result)["nodes"]
    assert [(n["name"], n["depth"]) for n in nodes] == [
        ("main.stg_green_trips", 1),
        ("main.fct_daily_zone_revenue", 2),
    ]
    assert "unique(trip_id)" in nodes[0]["checks"] and nodes[0]["materialized"] == "view"


def test_asset_owner(lineage: DbtLineage) -> None:
    async def fn(c: Client) -> Any:
        mart = await c.call_tool("asset_owner", {"asset": "fct_daily_zone_revenue"})
        task = await c.call_tool("asset_owner", {"asset": "airflow:lab_c_daily.ingest_landing"})
        return mart, task

    (mart, task), _ = _run(lineage, fn)
    assert _body(mart)["owner"] == "analytics@example.invalid"
    assert _body(mart)["file"] == "models/marts/fct_daily_zone_revenue.sql"
    assert _body(task)["owner"] is None and "no owner recorded" in _body(task)["note"]


def test_unknown_asset_lists_the_known_ones(lineage: DbtLineage) -> None:
    async def fn(c: Client) -> Any:
        return await c.call_tool("upstream", {"asset": "raw.yellow_trips"})

    result, calls = _run(lineage, fn)
    assert result.is_error and "unknown asset raw.yellow_trips; known:" in _text(result)
    assert "raw.green_trips" in _text(result) and calls[0].error == "LineageError"


def test_parses_once_and_again_after_a_change(project: Path) -> None:
    lineage = DbtLineage(project)
    lineage.upstream("stg_green_trips", 1)
    lineage.owner("stg_green_trips")
    assert lineage.parses == 1
    model = project / "models/marts/fct_daily_zone_revenue.sql"
    original = model.read_text()
    try:
        model.write_text(original + "\n-- changed\n")
        os.utime(model, ns=(model.stat().st_atime_ns, model.stat().st_mtime_ns + 10**9))
        lineage.downstream("stg_green_trips", 1)
        assert lineage.parses == 2
    finally:
        model.write_text(original)
    assert not (project / "target").exists() and not (project / "logs").exists()


def test_broken_project_is_reported(tmp_path: Path) -> None:
    broken = tmp_path / "dbt"
    shutil.copytree(TEMPLATE, broken, ignore=shutil.ignore_patterns("target", "logs"))
    (broken / "models/marts/fct_daily_zone_revenue.sql").write_text(
        "select * from {{ ref('nope') }}"
    )

    async def fn(c: Client) -> Any:
        return await c.call_tool("upstream", {"asset": "stg_green_trips"})

    result, calls = _run(DbtLineage(broken), fn)
    assert (
        result.is_error and "dbt parse failed" in _text(result) and calls[0].error == "LineageError"
    )
    result, _ = _run(DbtLineage(tmp_path / "missing"), fn)
    assert result.is_error and "no dbt project" in _text(result)


def test_runs_as_a_stdio_server(project: Path) -> None:
    params = StdioServerParameters(
        command=sys.executable,
        args=["-m", "mcp_servers.lineage"],
        env={**os.environ, "DBT_PROJECT_DIR": str(project)},
        cwd=str(Path.cwd()),
    )

    async def main() -> CallToolResult:
        async with Client(params) as client:
            return await client.call_tool("asset_owner", {"asset": "raw.green_trips"})

    result = anyio.run(main)
    assert not result.is_error and "data-platform@example.invalid" in _text(result)
