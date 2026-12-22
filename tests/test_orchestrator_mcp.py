import json
import os
import re
import sys
import threading
import urllib.parse
from collections.abc import Callable, Coroutine, Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import anyio
import pytest
from mcp import Client, StdioServerParameters
from mcp.types import CallToolResult, TextContent

from mcp_servers.common.calls import ToolCall
from mcp_servers.common.redaction import Redactor
from mcp_servers.orchestrator.adapters import AirflowAdapter
from mcp_servers.orchestrator.server import build_server

DATASET = Path("evals/datasets/lab_c")
POOL = DATASET / "lab_c__orchestration_missing_pool__2024-01-13/evidence"
CONTRACT = DATASET / "lab_c__contract_payment_type_code__2024-01-14/evidence"
PASSWORD = "viewer-pw"  # noqa: S105 - the stand-in Airflow's test password


class FakeAirflow:
    """Airflow 3's /auth/token and the /api/v2 GETs the adapter uses, built from dataset evidence.
    Tokens can be expired to test logging in again."""

    def __init__(self) -> None:
        self.tokens: set[str] = set()
        self.logins = 0
        self.paths: list[str] = []
        pool_run = json.loads((POOL / "airflow_dag_run.json").read_text())
        contract_run = json.loads((CONTRACT / "airflow_dag_run.json").read_text())
        self.runs = {}
        for run, conf in [(pool_run, {}), (contract_run, {"api_token": "tok-" + "123456789"})]:
            run = {**run, "dag_run_id": run.pop("run_id"), "conf": conf, "duration": 1.0}
            self.runs[run["dag_run_id"]] = run
        self.tasks = {
            "manual__2024-01-13": json.loads((POOL / "airflow_task_instances.json").read_text()),
            "manual__2024-01-14": json.loads(
                (CONTRACT / "airflow_task_instances.json").read_text()
            ),
        }
        for tasks in self.tasks.values():
            for t in tasks:
                t["pool"] = "lab_c_pool" if t["task_id"] == "dbt_build" else "default_pool"
                t["operator_name"] = "BashOperator"
                t["max_tries"] = 1
        rows = [json.loads(line) for line in (CONTRACT / "logs.jsonl").read_text().splitlines()]
        log = [json.loads(r["line"]) for r in rows if r["task_id"] == "ingest_landing"]
        # The real API returns the task's whole log; pad it well past the output cap.
        filler = [
            {
                "timestamp": log[0]["timestamp"],
                "level": "info",
                "event": f"dbt model {i} OK " + "x" * 80,
            }
            for i in range(150)
        ]
        self.log = filler + log

    def token(self, body: dict[str, str]) -> tuple[int, Any]:
        if body != {"username": "oncall_viewer", "password": PASSWORD}:
            return 401, {"detail": "Invalid credentials"}
        self.logins += 1
        token = f"token-{self.logins}"
        self.tokens.add(token)
        return 201, {"access_token": token}

    def get(self, path: str, token: str | None) -> tuple[int, Any]:
        self.paths.append(path)
        if token not in self.tokens:
            return 401, {"detail": "Not authenticated"}
        url = urllib.parse.urlparse(path)
        query = dict(urllib.parse.parse_qsl(url.query))
        parts = url.path.removeprefix("/api/v2/").split("/")
        if parts[:2] == ["dagSources", "lab_c_daily"]:
            source = Path("lab/lab_c/dags/lab_c_daily.py").read_text()
            return 200, {"dag_id": "lab_c_daily", "content": source, "version_number": 3}
        if parts[:2] != ["dags", "lab_c_daily"]:
            return 404, {"detail": "DAG not found"}
        rest = parts[2:]
        if rest == ["tasks"]:
            tasks = [
                {
                    "task_id": t,
                    "operator_name": "BashOperator",
                    "downstream_task_ids": d,
                    "pool": "lab_c_pool" if t == "dbt_build" else "default_pool",
                    "retries": 0,
                }
                for t, d in [
                    ("fetch_zone_reference", ["ingest_landing"]),
                    ("ingest_landing", ["dbt_build"]),
                    ("dbt_build", []),
                ]
            ]
            return 200, {"tasks": tasks, "total_entries": 3}
        if rest == ["dagRuns"]:
            runs = sorted(self.runs.values(), key=lambda r: r["logical_date"], reverse=True)
            if "state" in query:
                runs = [r for r in runs if r["state"] == query["state"]]
            return 200, {"dag_runs": runs[: int(query["limit"])], "total_entries": len(runs)}
        if len(rest) >= 2 and rest[0] == "dagRuns":
            run = self.runs.get(rest[1])
            if run is None:
                return 404, {"detail": f"DagRun {rest[1]} not found"}
            if len(rest) == 2:
                return 200, run
            tasks = self.tasks[rest[1]]
            if rest[2:] == ["taskInstances"]:
                return 200, {"task_instances": tasks, "total_entries": len(tasks)}
            task = next((t for t in tasks if t["task_id"] == rest[3]), None)
            if task is None:
                return 404, {"detail": "Task instance not found"}
            if len(rest) == 4:
                return 200, task
            if rest[4] == "logs" and query.get("full_content") == "true":
                return 200, {"content": self.log, "continuation_token": None}
        return 404, {"detail": "not found"}


@pytest.fixture
def airflow() -> Iterator[tuple[FakeAirflow, str]]:
    fake = FakeAirflow()

    class Handler(BaseHTTPRequestHandler):
        def _send(self, status: int, body: Any) -> None:
            raw = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_POST(self) -> None:
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            self._send(*fake.token(body) if self.path == "/auth/token" else (404, {}))

        def do_GET(self) -> None:
            assert self.headers["Accept"] == "application/json"
            auth = self.headers.get("Authorization", "")
            self._send(*fake.get(self.path, auth.removeprefix("Bearer ") or None))

        def log_message(self, *_: Any) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield fake, f"http://127.0.0.1:{server.server_address[1]}"
    server.shutdown()


def _run(
    url: str, fn: Callable[[Client], Coroutine[Any, Any, Any]], password: str = PASSWORD
) -> tuple[Any, list[ToolCall]]:
    calls: list[ToolCall] = []
    adapter = AirflowAdapter(url, "oncall_viewer", password, timeout_s=5)
    server = build_server(adapter, Redactor(), calls.append)

    async def main() -> Any:
        async with Client(server) as client:
            return await fn(client)

    return anyio.run(main), calls


def _text(result: CallToolResult) -> str:
    assert isinstance(result.content[0], TextContent)
    return result.content[0].text


def _body(result: CallToolResult) -> Any:
    return json.loads(_text(result).split("\n---\n", 1)[1].rsplit("\n", 1)[0])


def test_publishes_four_read_only_tools(airflow: tuple[FakeAirflow, str]) -> None:
    async def fn(c: Client) -> Any:
        return (await c.list_tools()).tools

    tools, _ = _run(airflow[1], fn)
    assert sorted(t.name for t in tools) == [
        "get_dag_or_flow_definition",
        "get_run",
        "get_task_log",
        "list_runs",
    ]
    assert all(t.annotations and t.annotations.read_only_hint for t in tools)


def test_list_runs_newest_first_and_by_state(airflow: tuple[FakeAirflow, str]) -> None:
    fake, url = airflow

    async def fn(c: Client) -> Any:
        everything = await c.call_tool("list_runs", {"limit": 50})
        failed = await c.call_tool("list_runs", {"state": "failed", "limit": 1})
        return everything, failed

    (everything, failed), _ = _run(url, fn)
    runs = _body(everything)["runs"]
    assert [r["dag_run_id"] for r in runs] == ["manual__2024-01-14", "manual__2024-01-13"]
    assert set(runs[0]) <= {
        "dag_run_id",
        "state",
        "run_type",
        "logical_date",
        "start_date",
        "end_date",
        "duration",
    }
    assert len(_body(failed)["runs"]) == 1
    assert "order_by=-run_after" in fake.paths[0] and "state=failed" in fake.paths[1]


def test_get_run_shows_the_skipped_task_and_its_pool(airflow: tuple[FakeAirflow, str]) -> None:
    async def fn(c: Client) -> Any:
        return await c.call_tool("get_run", {"run_id": "manual__2024-01-13"})

    result, calls = _run(airflow[1], fn)
    body = _body(result)
    assert body["run"]["state"] == "failed"
    dbt = next(t for t in body["tasks"] if t["task_id"] == "dbt_build")
    assert (dbt["state"], dbt["pool"]) == ("skipped", "lab_c_pool")
    assert calls[0].allowed and calls[0].error is None


def test_run_conf_secrets_are_redacted(airflow: tuple[FakeAirflow, str]) -> None:
    async def fn(c: Client) -> Any:
        return await c.call_tool("get_run", {"run_id": "manual__2024-01-14"})

    result, calls = _run(airflow[1], fn)
    assert "tok-123456789" not in _text(result)
    assert _body(result)["run"]["conf"] == {"api_token": "[REDACTED:secret_field]"}
    assert calls[0].redactions == {"secret_field": 1}


def test_task_log_shows_the_cause_compactly(airflow: tuple[FakeAirflow, str]) -> None:
    async def fn(c: Client) -> Any:
        return await c.call_tool(
            "get_task_log", {"run_id": "manual__2024-01-14", "task_id": "ingest_landing"}
        )

    result, _ = _run(airflow[1], fn)
    body = _body(result)  # still valid JSON: trimmed by lines, not cut by the output cap
    assert body["try_number"] == 1 and body["error_lines"] == 1
    assert body["lines_total"] > len(body["lines"]) and len(body["lines"]) <= 36
    assert "characters cut" not in _text(result)
    joined = "\n".join(body["lines"])
    assert "ContractViolationError: 358 of 1432 rows (25.0%)" in joined
    assert "ERROR Task failed with exception | AirflowException: Bash command failed" in joined
    assert not any(re.fullmatch(r"\S* INFO [\s^~]*", line) for line in body["lines"])


def test_long_lines_stay_within_the_cap(airflow: tuple[FakeAirflow, str]) -> None:
    # Like real dbt output: long lines right before the error, more than the cap can hold.
    fake, url = airflow
    error_at = next(i for i, m in enumerate(fake.log) if m.get("level") == "error")
    stamp = fake.log[0]["timestamp"]
    long_lines = [
        {"timestamp": stamp, "level": "info", "event": f"dbt line {i}: " + "y" * 225}
        for i in range(40)
    ]
    fake.log = fake.log[:error_at] + long_lines + fake.log[error_at:]

    async def fn(c: Client) -> Any:
        return await c.call_tool(
            "get_task_log", {"run_id": "manual__2024-01-14", "task_id": "ingest_landing"}
        )

    result, _ = _run(url, fn)
    text = _text(result)
    assert len(text) < 8000 and "characters cut" not in text
    body = _body(result)
    lines = body["lines"]
    err = next(i for i, line in enumerate(lines) if "ERROR Task failed with exception" in line)
    assert lines[err - 1].endswith("dbt line 39: " + "y" * 225)  # nearest line before the error
    assert lines[err - 2].endswith("dbt line 38: " + "y" * 225)
    assert body["lines_shown"] == len(lines) < 36 and err + 1 < len(lines)  # lines after kept


def test_definition_has_tasks_and_source(airflow: tuple[FakeAirflow, str]) -> None:
    async def fn(c: Client) -> Any:
        return await c.call_tool("get_dag_or_flow_definition", {})

    result, _ = _run(airflow[1], fn)
    body = _body(result)
    assert [t["task_id"] for t in body["tasks"]] == [
        "fetch_zone_reference",
        "ingest_landing",
        "dbt_build",
    ]
    assert body["tasks"][2]["pool"] == "lab_c_pool"
    assert "lab_c_daily" in body["source"] and body["source_version"] == 3


def test_logs_in_again_when_the_token_expires(airflow: tuple[FakeAirflow, str]) -> None:
    fake, url = airflow

    async def fn(c: Client) -> Any:
        first = await c.call_tool("list_runs", {})
        fake.tokens.clear()  # Airflow restarted or the token expired
        second = await c.call_tool("list_runs", {})
        return first, second

    (first, second), _ = _run(url, fn)
    assert not first.is_error and not second.is_error
    assert fake.logins == 2


@pytest.mark.parametrize(
    ("tool", "args", "reason"),
    [
        ("list_runs", {"pipeline": "other_dag"}, "not available"),
        ("list_runs", {"state": "deleted"}, "state must be one of"),
        ("get_run", {"run_id": "../../variables"}, "run_id may contain"),
        (
            "get_task_log",
            {"run_id": "manual__2024-01-14", "task_id": "x/../y"},
            "task_id may contain",
        ),
    ],
)
def test_refused_calls(
    airflow: tuple[FakeAirflow, str], tool: str, args: dict[str, str], reason: str
) -> None:
    fake, url = airflow

    async def fn(c: Client) -> Any:
        return await c.call_tool(tool, args)

    result, calls = _run(url, fn)
    assert result.is_error and reason in _text(result)
    assert calls[0].allowed is False and fake.paths == []


def test_failures_are_reported(airflow: tuple[FakeAirflow, str]) -> None:
    _, url = airflow

    async def missing(c: Client) -> Any:
        return await c.call_tool("get_run", {"run_id": "manual__1999-01-01"})

    result, calls = _run(url, missing)
    assert (
        result.is_error and "not found" in _text(result) and calls[0].error == "OrchestratorError"
    )

    async def any_call(c: Client) -> Any:
        return await c.call_tool("list_runs", {})

    result, calls = _run(url, any_call, password="wrong")  # noqa: S106 - a wrong test password
    assert result.is_error and "Airflow login failed (HTTP 401)" in _text(result)
    result, calls = _run("http://127.0.0.1:9", any_call)
    assert result.is_error and "Airflow is not reachable" in _text(result)


def test_password_never_appears_in_output_or_repr(airflow: tuple[FakeAirflow, str]) -> None:
    adapter = AirflowAdapter(airflow[1], "oncall_viewer", PASSWORD)
    assert PASSWORD not in repr(adapter)


def test_runs_as_a_stdio_server(airflow: tuple[FakeAirflow, str]) -> None:
    _, url = airflow
    params = StdioServerParameters(
        command=sys.executable,
        args=["-m", "mcp_servers.orchestrator"],
        env={**os.environ, "AIRFLOW_URL": url, "AIRFLOW_VIEWER_PASSWORD": PASSWORD},
        cwd=str(Path.cwd()),
    )

    async def main() -> CallToolResult:
        async with Client(params) as client:
            return await client.call_tool("get_run", {"run_id": "manual__2024-01-13"})

    result = anyio.run(main)
    assert not result.is_error and '"pool": "lab_c_pool"' in _text(result)
