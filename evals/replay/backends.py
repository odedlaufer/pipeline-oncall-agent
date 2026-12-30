"""Replay backends for the two servers whose live systems are not rebuilt: Loki and Airflow.

ReplayLoki answers LogQL from the recorded task and service logs: stream selectors (=, !=, =~,
!~) and line filters (|=, !=, |~, !~) are supported; other pipeline stages are refused with the
reason. ReplayOrchestrator answers from the recorded runs, task instances, task logs and the DAG
source in the replayed workspace. Unavailable stands in for anything the snapshot does not hold.
"""

from __future__ import annotations

import itertools
import json
import re
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import duckdb

from mcp_servers.common.platform import Platform
from mcp_servers.common.tools import Blocked
from mcp_servers.logs.backend import Line, LokiBackend, LokiError
from mcp_servers.logs.logql import parse_selector
from mcp_servers.orchestrator.adapters import (
    MAX_RUNS,
    RUN_FIELDS,
    TASK_FIELDS,
    _id,
    _pick,
    task_log,
)
from mcp_servers.warehouse.backend import DuckDBBackend

_FILTER = re.compile(r'\s*(\|=|!=|\|~|!~)\s*("(?:[^"\\]|\\.)*"|`[^`]*`)')


class Unavailable:
    """Every call fails with the reason: this part of the world was not recorded."""

    def __init__(self, what: str) -> None:
        self.what = what

    def __getattr__(self, name: str) -> Any:
        def refuse(*_: Any, **__: Any) -> Any:
            raise LookupError(f"{self.what} was not recorded for this incident")

        return refuse


def _string(token: str) -> str:
    return token[1:-1] if token.startswith("`") else str(json.loads(token))


def _line_filters(rest: str) -> list[tuple[str, str]]:
    filters, pos = [], 0
    while rest[pos:].strip():
        m = _FILTER.match(rest, pos)
        if not m:
            raise LokiError(
                "replay supports stream selectors and line filters (|= != |~ !~) only; "
                f"not: {rest[pos:].strip()[:60]!r}"
            )
        filters.append((m.group(1), _string(m.group(2))))
        pos = m.end()
    return filters


def _label_match(labels: dict[str, str], key: str, op: str, value: str) -> bool:
    actual = labels.get(key, "")
    if op == "=":
        return actual == value
    if op == "!=":
        return actual != value
    matched = re.fullmatch(value, actual) is not None
    return matched if op == "=~" else not matched


def _line_match(text: str, op: str, value: str) -> bool:
    if op == "|=":
        return value in text
    if op == "!=":
        return value not in text
    found = re.search(value, text) is not None
    return found if op == "|~" else not found


class ReplayLoki(LokiBackend):
    def __init__(
        self, evidence: Path, alert: dict[str, Any], labels: dict[str, str], now: Any
    ) -> None:
        super().__init__("http://replay.invalid", labels, dag_id=alert["dag_id"], now=now)
        self.lines: list[Line] = []
        task = {**labels, "job": "airflow", "dag_id": alert["dag_id"], "run_id": alert["run_id"]}
        for name, base in (("logs.jsonl", task), ("airflow_service_logs.jsonl", None)):
            path = evidence / name
            for raw in path.read_text().splitlines() if path.exists() else []:
                row = json.loads(raw)
                if base is None:
                    stream = {**labels, "job": "airflow-service"}
                else:
                    stream = {
                        **base,
                        "task_id": str(row["task_id"] or ""),
                        "attempt": str(row["attempt"] or ""),
                    }
                self.lines.append(Line(int(row["ts"]), stream, row["line"]))

    def _query(
        self, query: str, t0: datetime, t1: datetime, limit: int, direction: str
    ) -> list[Line]:
        matchers, rest = parse_selector(query)
        filters = _line_filters(rest)
        lo, hi = int(t0.timestamp() * 1e9), int(t1.timestamp() * 1e9)
        found = [
            line
            for line in self.lines
            if lo <= line.ts <= hi
            and all(_label_match(line.labels, k, op, v) for k, op, v in matchers)
            and all(_line_match(line.raw, op, v) for op, v in filters)
        ]
        found.sort(key=lambda line: line.ts, reverse=direction == "backward")
        return sorted(found[:limit], key=lambda line: line.ts)


class ReplayWarehouse(DuckDBBackend):
    """The live warehouse backend on the rebuilt warehouse; compare_schema reads the recorded
    landing schemas, and a day whose file could not be read raises the recorded error."""

    def __init__(
        self, warehouse: Path, landing: dict[str, list[dict[str, str]]], platform: Platform
    ) -> None:
        kept = dict.fromkeys(platform.schema_history, Path("recorded")) if landing else {}
        super().__init__(warehouse, kept, platform=platform)
        self.recorded = landing

    def _landing_schema(self, landing_dir: Path, day: str) -> list[tuple[str, str]]:  # type: ignore[override]
        columns = self.recorded.get(day, [])
        for column in columns:
            if "error" in column:
                raise duckdb.IOException(column["error"])
        return [(c["column"], c["type"]) for c in columns]


@dataclass
class ReplayOrchestrator:
    evidence: Path
    workspace: Path | None
    dag_id: str
    dags_dir: str = "dags"

    def _json(self, name: str) -> Any:
        path = self.evidence / name
        return json.loads(path.read_text()) if path.exists() else None

    def _dag(self, pipeline: str) -> None:
        if pipeline != self.dag_id:
            raise Blocked(f"pipeline {pipeline!r} is not available; available: ['{self.dag_id}']")

    @staticmethod
    def _run(run: dict[str, Any]) -> dict[str, Any]:
        return _pick({"dag_run_id": run.get("run_id"), **run}, RUN_FIELDS)

    def list_runs(self, pipeline: str, limit: int, state: str | None) -> dict[str, Any]:
        self._dag(pipeline)
        runs = sorted(
            self._json("airflow_recent_runs.json") or [],
            key=lambda r: r["logical_date"],
            reverse=True,
        )
        if state:
            runs = [r for r in runs if r["state"] == state]
        return {
            "pipeline": pipeline,
            "total_runs": len(runs),
            "runs": [self._run(r) for r in runs[: max(1, min(limit, MAX_RUNS))]],
        }

    def get_run(self, pipeline: str, run_id: str) -> dict[str, Any]:
        self._dag(pipeline)
        _id("run_id", run_id)
        incident = self._json("airflow_dag_run.json") or {}
        if incident.get("run_id") == run_id:
            tasks = [_pick(t, TASK_FIELDS) for t in self._json("airflow_task_instances.json") or []]
            return {"pipeline": pipeline, "run": self._run(incident), "tasks": tasks}
        other = next(
            (r for r in self._json("airflow_recent_runs.json") or [] if r["run_id"] == run_id), None
        )
        if other is None:
            raise LookupError(f"not found: run {run_id}")
        note = "task details were recorded only for the incident's run"
        return {"pipeline": pipeline, "run": self._run(other), "tasks": [], "note": note}

    def get_task_log(
        self, pipeline: str, run_id: str, task_id: str, try_number: int | None
    ) -> dict[str, Any]:
        self._dag(pipeline)
        _id("run_id", run_id)
        _id("task_id", task_id)
        incident = self._json("airflow_dag_run.json") or {}
        if incident.get("run_id") != run_id:
            raise LookupError(
                f"task logs were recorded only for the incident's run {incident.get('run_id')}"
            )
        path = self.evidence / "logs.jsonl"
        rows = [json.loads(r) for r in path.read_text().splitlines()] if path.exists() else []
        rows = [r for r in rows if r["task_id"] == task_id]
        tries = sorted({int(r["attempt"] or 1) for r in rows}) or [1]
        chosen = try_number or tries[-1]
        messages: list[Any] = []
        for row in rows:
            if int(row["attempt"] or 1) == chosen:
                try:
                    messages.append(json.loads(row["line"]))
                except ValueError:
                    messages.append(row["line"])
        return task_log(pipeline, run_id, task_id, chosen, messages)

    def get_definition(self, pipeline: str) -> dict[str, Any]:
        self._dag(pipeline)
        folder = self.workspace / self.dags_dir if self.workspace else None
        source_path = folder / f"{self.dag_id}.py" if folder else None
        if source_path is None or not source_path.exists():
            raise LookupError("the pipeline definition was not recorded for this incident")
        source = source_path.read_text()
        tasks = [t["task_id"] for t in self._json("airflow_task_instances.json") or []]
        downstream: dict[str, list[str]] = {t: [] for t in tasks}
        for chain in re.findall(r"^\s*([\w\s>]+>>[\w\s>]+)$", source, re.M):
            steps = [s.strip() for s in chain.split(">>")]
            for a, b in itertools.pairwise(steps):
                downstream.setdefault(a, []).append(b)
        return {
            "pipeline": pipeline,
            "orchestrator": "airflow",
            "tasks": [{"task_id": t, "downstream_task_ids": downstream.get(t, [])} for t in tasks],
            "source_version": None,
            "source": source,
        }
