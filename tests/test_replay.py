import json
from collections.abc import Callable, Coroutine
from pathlib import Path
from typing import Any

import anyio
import duckdb
import pytest
from mcp import Client
from mcp.types import CallToolResult, TextContent

from evals.replay.backends import ReplayLoki
from evals.replay.harness import ReplayRedactor, Session, replay
from evals.replay.world import _warehouse, open_world

DATASET = Path("evals/datasets/lab_c")
MANIFEST = json.loads((DATASET / "manifest.json").read_text())
INCIDENTS = [row["incident_id"] for row in MANIFEST["incidents"]]


def _text(result: CallToolResult) -> str:
    assert isinstance(result.content[0], TextContent)
    return result.content[0].text


def _body(result: CallToolResult) -> Any:
    return json.loads(_text(result).split("\n---\n", 1)[1].rsplit("\n", 1)[0])


def _calls(session: Session, fn: Callable[[Callable[..., Any]], Coroutine[Any, Any, Any]]) -> Any:
    async def call(server: str, tool: str, args: dict[str, Any]) -> CallToolResult:
        async with Client(session.servers[server]) as client:
            return await client.call_tool(tool, args)

    return anyio.run(fn, call)


def test_code_regression_is_visible_through_every_server() -> None:
    with replay(DATASET / "lab_c__code_regression_staging_rename__2024-01-08") as s:
        run_id = s.world.alert["run_id"]

        async def fn(call: Callable[..., Any]) -> Any:
            return [
                await call(
                    "git-mcp", "recent_commits", {}
                ),  # default window, at the incident's time
                await call("logs-mcp", "get_error_context", {"run_id": run_id}),
                await call("orchestrator-mcp", "get_run", {"run_id": run_id}),
                await call("orchestrator-mcp", "get_dag_or_flow_definition", {}),
                await call("quality-mcp", "get_check_results", {"asset": "stg_green_trips"}),
                await call(
                    "warehouse-mcp",
                    "run_readonly_sql",
                    {"sql": "select count(*) from raw.green_trips"},
                ),
            ]

        commits, errors, run, definition, quality, sql = (_body(r) for r in _calls(s, fn))
    assert commits["commits"][0]["author"] == "Dana Levi"
    assert errors["tasks"][0]["task_id"] == "dbt_build" and errors["tasks"][0]["error_lines"] >= 1
    assert any(
        "not_null_stg_green_trips_pickup_zone_id" in line for line in errors["tasks"][0]["lines"]
    )
    assert {t["task_id"]: t["state"] for t in run["tasks"]}["dbt_build"] == "failed"
    assert definition["tasks"][1] == {
        "task_id": "ingest_landing",
        "downstream_task_ids": ["dbt_build"],
    }
    assert "not_null(pickup_zone_id)" in [f["check"] for f in quality["failing_now"]]
    assert sql["rows"][0][0] > 0
    assert len(s.calls) == 6 and all(c.allowed and c.error is None for c in s.calls)


def test_upstream_rename_shows_in_compare_schema() -> None:
    with replay(DATASET / "lab_c__upstream_column_rename__2024-01-04") as s:

        async def fn(call: Callable[..., Any]) -> Any:
            args = {"table": "raw.green_trips", "t1": "2024-01-03", "t2": "2024-01-04"}
            return await call("warehouse-mcp", "compare_schema", args)

        body = _body(_calls(s, fn))
    assert [c["name"] for c in body["removed"]] == ["PULocationID"]
    # The fault's rewritten file also carries delivery_date, as recorded; live shows the same.
    assert [c["name"] for c in body["added"]] == ["pickup_location_id", "delivery_date"]


def test_unreadable_landing_file_raises_the_recorded_error() -> None:
    with replay(DATASET / "lab_c__landing_permission_revoked__2024-01-10") as s:

        async def fn(call: Callable[..., Any]) -> Any:
            args = {"table": "raw.green_trips", "t1": "2024-01-09", "t2": "2024-01-10"}
            return await call("warehouse-mcp", "compare_schema", args)

        result = _calls(s, fn)
    assert (
        result.is_error and "Permission denied" in _text(result) and "query failed" in _text(result)
    )


def test_null_spike_fails_its_dbt_test() -> None:
    with replay(DATASET / "lab_c__dq_null_spike__2024-01-05") as s:

        async def fn(call: Callable[..., Any]) -> Any:
            return await call("quality-mcp", "get_check_results", {"asset": "stg_green_trips"})

        failing = _body(_calls(s, fn))["failing_now"]
    assert [(f["check"], f["status"]) for f in failing] == [("not_null(pickup_zone_id)", "fail")]


def test_insufficient_evidence_incident_has_no_world_to_query() -> None:
    with replay(DATASET / "lab_c__orchestration_missing_pool__2024-01-29__insufficient") as s:
        assert s.world.warehouse is None and s.world.workspace is None

        async def fn(call: Callable[..., Any]) -> Any:
            return [
                await call("warehouse-mcp", "describe_table", {"table": "raw.green_trips"}),
                await call("git-mcp", "recent_commits", {}),
                await call("orchestrator-mcp", "get_run", {"run_id": s.world.alert["run_id"]}),
            ]

        table, git, run = _calls(s, fn)
    assert table.is_error and "the warehouse was not recorded for this incident" in _text(table)
    assert git.is_error and "the code repository was not recorded" in _text(git)
    assert not run.is_error  # run metadata is kept even when evidence is insufficient


@pytest.mark.parametrize("incident", INCIDENTS)
def test_every_incident_replays_its_alert(incident: str) -> None:
    root = None
    with replay(DATASET / incident) as s:
        root = s.world.warehouse.parent if s.world.warehouse else None
        alert = s.world.alert

        async def fn(call: Callable[..., Any]) -> Any:
            return [
                await call("orchestrator-mcp", "get_run", {"run_id": alert["run_id"]}),
                await call("logs-mcp", "get_error_context", {"run_id": alert["run_id"]}),
            ]

        run, errors = _calls(s, fn)
    assert not run.is_error and not errors.is_error
    failed = sorted(t["task_id"] for t in _body(run)["tasks"] if t["state"] == "failed")
    assert failed == sorted(alert["failed_tasks"])
    assert root is None or not root.exists()  # the rebuilt world is removed afterwards


def test_replay_loki_filters_and_refuses_other_stages() -> None:
    incident = DATASET / "lab_c__contract_payment_type_code__2024-01-14"
    with open_world(incident) as world:
        loki = ReplayLoki(world.evidence, world.alert, {"lab": "lab-c"}, lambda: world.now)
        found = loki.query_logs(
            '{job="airflow", task_id=~"ingest.*"} |~ "Contract\\\\w+"', "1h", None, 100
        )
        assert found["lines"] and all("ingest_landing" in line for line in found["lines"])
        none = loki.query_logs(
            '{job="airflow"} |= "ContractViolationError" != "ContractViolationError"',
            "1h",
            None,
            100,
        )
        assert none["lines"] == []
        with pytest.raises(Exception, match="replay supports stream selectors and line filters"):
            loki.query_logs('{job="airflow"} | json', "1h", None, 10)


def test_a_view_broken_by_the_fault_raises_its_recorded_error(tmp_path: Path) -> None:
    folder = tmp_path / "evidence" / "warehouse"
    folder.mkdir(parents=True)
    duckdb.execute(f"COPY (SELECT 1 AS id) TO '{folder / 'raw.t.parquet'}' (FORMAT parquet)")
    index = {
        "raw.t": {"kind": "table", "columns": [{"name": "id", "type": "INTEGER"}], "rows": 1},
        "main.stg_t": {"kind": "view", "error": 'Binder Error: Referenced column "gone" not found'},
    }
    (folder / "_index.json").write_text(json.dumps(index))
    target = _warehouse(tmp_path / "evidence", tmp_path / "wh.duckdb")
    assert target is not None
    with duckdb.connect(str(target)) as con:
        assert con.execute("SELECT * FROM raw.t").fetchall() == [(1,)]
        with pytest.raises(
            duckdb.Error, match='recorded error: Binder Error: Referenced column "gone"'
        ):
            con.execute("SELECT * FROM main.stg_t").fetchall()


def test_cli_replays_one_call(capsys: pytest.CaptureFixture[str]) -> None:
    from evals.replay.__main__ import main

    args = ["lab_c__dq_null_spike__2024-01-05", "quality-mcp", "get_check_results"]
    assert main([*args, '{"asset": "stg_green_trips"}']) == 0
    assert '"not_null(pickup_zone_id)"' in capsys.readouterr().out
    assert (
        main(
            [
                "lab_c__dq_null_spike__2024-01-05",
                "warehouse-mcp",
                "run_readonly_sql",
                '{"sql": "drop table x"}',
            ]
        )
        == 1
    )
    assert main(["nope", "logs-mcp", "query_logs"]) == 2


def test_an_error_reads_the_same_in_every_replay() -> None:
    """dbt names the folder it ran in, which is a new one each time."""

    def upstream() -> str:
        with replay(DATASET / "lab_c__dependency_dbt_version_pin__2024-01-26__l3") as session:

            async def fn() -> str:
                async with Client(session.servers["lineage-mcp"]) as c:
                    result = await c.call_tool("upstream", {"asset": "stg_green_trips"})
                return "".join(t.text for t in result.content if isinstance(t, TextContent))

            text = anyio.run(fn)
        return text.split("\n---\n")[1].rsplit("\n", 1)[0]

    first = upstream()
    assert "Required version of dbt" in first and "<replay>/workspace/dbt" in first
    assert first == upstream()


@pytest.mark.parametrize(
    ("text", "shown"),
    [
        ("in /var/folders/zz/T/replay-khf_kmm1/workspace/a.yml", "in <replay>/workspace/a.yml"),
        ("'/private/tmp/lineage-3hkrw2bs/x'", "'<replay>/x'"),
        ("/opt/replay-notes/a.md", "/opt/replay-notes/a.md"),
    ],
)
def test_only_temporary_folders_are_hidden(text: str, shown: str) -> None:
    assert ReplayRedactor().value({"a": [text]}).value == {"a": [shown]}
