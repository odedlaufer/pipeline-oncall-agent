"""One adapter per orchestrator (FR-MCP4), so the tools work the same for Airflow and Prefect.

AirflowAdapter reads Airflow 3's REST API (/api/v2) as the read-only oncall_viewer login (SAFE-1).
Only allowlisted pipelines can be read, and ids are validated before they go into a URL.
"""

from __future__ import annotations

import json
import re
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from typing import Any, Protocol

from mcp_servers.common.platform import LAB_C
from mcp_servers.common.tools import Blocked
from mcp_servers.logs.backend import LINES_BUDGET, compact_event, is_noise, pick_lines

MAX_RUNS = 50
LOG_BEFORE, LOG_AFTER = 30, 5
_ID = re.compile(r"^[A-Za-z0-9_.:+\-]{1,250}$")
_RUN_STATES = ("queued", "running", "success", "failed")


class OrchestratorError(RuntimeError):
    pass


class Orchestrator(Protocol):
    def list_runs(self, pipeline: str, limit: int, state: str | None) -> dict[str, Any]: ...
    def get_run(self, pipeline: str, run_id: str) -> dict[str, Any]: ...
    def get_task_log(
        self, pipeline: str, run_id: str, task_id: str, try_number: int | None
    ) -> dict[str, Any]: ...
    def get_definition(self, pipeline: str) -> dict[str, Any]: ...


def _id(name: str, value: str) -> str:
    if not _ID.match(value):
        raise Blocked(f"{name} may contain only letters, digits and _ . : + -")
    return urllib.parse.quote(value, safe="")


def _pick(item: dict[str, Any], keys: tuple[str, ...]) -> dict[str, Any]:
    return {k: item.get(k) for k in keys if k in item}


RUN_FIELDS = (
    "dag_run_id",
    "state",
    "run_type",
    "logical_date",
    "start_date",
    "end_date",
    "duration",
)
TASK_FIELDS = (
    "task_id",
    "state",
    "try_number",
    "max_tries",
    "start_date",
    "end_date",
    "duration",
    "operator_name",
    "pool",
    "queued_when",
)
DEFINITION_FIELDS = (
    "task_id",
    "operator_name",
    "downstream_task_ids",
    "trigger_rule",
    "retries",
    "pool",
    "execution_timeout",
    "depends_on_past",
)


def task_log(
    pipeline: str, run_id: str, task_id: str, try_number: int, messages: list[Any]
) -> dict[str, Any]:
    """A task try's log as the tools return it: Airflow's structured events shortened, trimmed by
    lines within a budget (each error with what led to it), never cut mid-text."""
    lines: list[str] = []
    errors: list[int] = []
    for message in messages:
        if is_noise(message if isinstance(message, dict) else str(message)):
            continue
        if isinstance(message, dict):
            stamp = str(message.get("timestamp") or "")[11:23]
            text = compact_event(message)
            is_error = str(message.get("level", "")).lower() in ("error", "critical")
        else:
            stamp, text, is_error = "", str(message).rstrip(), False
        if text:
            if is_error:
                errors.append(len(lines))
            lines.append(f"{stamp} {text}".strip())
    shown = pick_lines(lines, errors, LOG_BEFORE, LOG_AFTER)
    return {
        "pipeline": pipeline,
        "run_id": run_id,
        "task_id": task_id,
        "try_number": try_number,
        "lines_total": len(lines),
        "error_lines": len(errors),
        "lines_shown": len(shown),
        "note": (
            f"error lines with up to {LOG_BEFORE} lines before and {LOG_AFTER} after each, "
            f"nearest first, within {LINES_BUDGET} characters"
            if errors
            else f"no error lines; up to the last {LOG_BEFORE} lines"
        ),
        "lines": [lines[i] for i in shown],
    }


@dataclass
class AirflowAdapter:
    url: str
    username: str
    password: str = field(repr=False)
    pipelines: frozenset[str] = frozenset({LAB_C.pipeline})
    timeout_s: float = 30
    _token: str | None = field(default=None, init=False, repr=False)

    def __post_init__(self) -> None:
        if not self.url.startswith(("http://", "https://")):
            raise ValueError(f"refusing non-http URL: {self.url}")
        self.url = self.url.rstrip("/")

    def _send(self, method: str, path: str, body: Any = None, token: str | None = None) -> Any:
        headers = {"Accept": "application/json", "Content-Type": "application/json"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(  # noqa: S310 - scheme validated in __post_init__
            self.url + path, data=data, headers=headers, method=method
        )
        with urllib.request.urlopen(req, timeout=self.timeout_s) as resp:  # noqa: S310
            return json.load(resp)

    def _login(self) -> str:
        try:
            body = self._send(
                "POST", "/auth/token", {"username": self.username, "password": self.password}
            )
        except urllib.error.HTTPError as e:
            raise OrchestratorError(f"Airflow login failed (HTTP {e.code})") from e
        except urllib.error.URLError as e:
            raise OrchestratorError(f"Airflow is not reachable: {e.reason}") from e
        return str(body["access_token"])

    def _get(self, path: str) -> Any:
        for attempt in (1, 2):
            if self._token is None:
                self._token = self._login()
            try:
                return self._send("GET", path, token=self._token)
            except urllib.error.HTTPError as e:
                if e.code == 401 and attempt == 1:  # expired token: log in again once
                    self._token = None
                    continue
                detail = e.read().decode(errors="replace")[:300]
                if e.code == 404:
                    raise OrchestratorError(f"not found: {detail}") from e
                raise OrchestratorError(f"Airflow answered HTTP {e.code}: {detail}") from e
            except urllib.error.URLError as e:
                raise OrchestratorError(f"Airflow is not reachable: {e.reason}") from e
        raise OrchestratorError("Airflow login failed")

    def _dag(self, pipeline: str) -> str:
        if pipeline not in self.pipelines:
            raise Blocked(
                f"pipeline {pipeline!r} is not available; available: {sorted(self.pipelines)}"
            )
        return _id("pipeline", pipeline)

    def list_runs(self, pipeline: str, limit: int, state: str | None) -> dict[str, Any]:
        dag = self._dag(pipeline)
        query = {"limit": max(1, min(limit, MAX_RUNS)), "order_by": "-run_after"}
        if state:
            if state not in _RUN_STATES:
                raise Blocked(f"state must be one of {', '.join(_RUN_STATES)}")
            query["state"] = state
        data = self._get(f"/api/v2/dags/{dag}/dagRuns?{urllib.parse.urlencode(query)}")
        return {
            "pipeline": pipeline,
            "total_runs": data.get("total_entries"),
            "runs": [_pick(r, RUN_FIELDS) for r in data["dag_runs"]],
        }

    def get_run(self, pipeline: str, run_id: str) -> dict[str, Any]:
        dag, run = self._dag(pipeline), _id("run_id", run_id)
        info = self._get(f"/api/v2/dags/{dag}/dagRuns/{run}")
        tasks = self._get(f"/api/v2/dags/{dag}/dagRuns/{run}/taskInstances?limit=100")
        return {
            "pipeline": pipeline,
            "run": _pick(info, (*RUN_FIELDS, "conf", "note")),
            "tasks": [_pick(t, TASK_FIELDS) for t in tasks["task_instances"]],
        }

    def get_task_log(
        self, pipeline: str, run_id: str, task_id: str, try_number: int | None
    ) -> dict[str, Any]:
        dag, run, task = self._dag(pipeline), _id("run_id", run_id), _id("task_id", task_id)
        base = f"/api/v2/dags/{dag}/dagRuns/{run}/taskInstances/{task}"
        if try_number is None:
            try_number = int(self._get(base)["try_number"]) or 1
        data = self._get(f"{base}/logs/{int(try_number)}?full_content=true")
        return task_log(pipeline, run_id, task_id, try_number, data.get("content") or [])

    def pools(self) -> list[str]:
        """The names of the pools that exist (not a tool: the fix sandbox needs them)."""
        return [str(p["name"]) for p in self._get("/api/v2/pools?limit=100")["pools"]]

    def get_definition(self, pipeline: str) -> dict[str, Any]:
        dag = self._dag(pipeline)
        tasks = self._get(f"/api/v2/dags/{dag}/tasks")
        source = self._get(f"/api/v2/dagSources/{dag}")
        return {
            "pipeline": pipeline,
            "orchestrator": "airflow",
            "tasks": [_pick(t, DEFINITION_FIELDS) for t in tasks["tasks"]],
            "source_version": source.get("version_number"),
            "source": source.get("content"),
        }
