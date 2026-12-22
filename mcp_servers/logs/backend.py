"""What logs-mcp reads: Loki's query_range API (a replay backend comes later)."""

from __future__ import annotations

import json
import re
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

from mcp_servers.logs.logql import MAX_LOOKBACK, label_value, scope, window

MAX_LINES = 500
_CARETS = re.compile(r"^[\s^~]*$")  # Python's traceback markers under a source line
_ERROR_TEXT = re.compile(r"Traceback|Error|Exception|FAILED")


class LokiError(RuntimeError):
    pass


class Backend(Protocol):
    def query_logs(
        self, query: str, start: str | None, end: str | None, limit: int
    ) -> dict[str, Any]: ...
    def error_context(
        self, run_id: str, task_id: str | None, before: int, after: int, since: str | None
    ) -> dict[str, Any]: ...


@dataclass(frozen=True)
class Line:
    ts: int
    labels: dict[str, str]
    raw: str

    @property
    def parsed(self) -> dict[str, Any] | None:
        if not self.raw.startswith("{"):
            return None
        try:
            value = json.loads(self.raw)
        except ValueError:
            return None
        return value if isinstance(value, dict) else None

    def is_error(self) -> bool:
        parsed = self.parsed
        if parsed is not None:
            return str(parsed.get("level", "")).lower() in ("error", "critical")
        return bool(_ERROR_TEXT.search(self.raw))

    def text(self) -> str:
        """The line made short for a small model: Airflow's JSON reduced to level and event."""
        parsed = self.parsed
        if parsed is None or "event" not in parsed:
            return self.raw.rstrip()
        text = f"{str(parsed.get('level', '')).upper()} {parsed['event']}".strip()
        for err in parsed.get("error_detail") or []:
            frames = err.get("frames") or [{}]
            last = frames[-1]
            where = (
                f" at {last.get('filename')}:{last.get('lineno')}" if last.get("filename") else ""
            )
            text += f" | {err.get('exc_type')}: {err.get('exc_value')}{where}"
        return text

    def render(self) -> str:
        stamp = datetime.fromtimestamp(self.ts / 1e9, UTC).isoformat(timespec="milliseconds")
        source = self.labels.get("task_id") or self.labels.get("job", "")
        return f"{stamp[:-6]}Z {source}: {self.text()}"


def _keep(line: Line) -> bool:
    return not _CARETS.match(line.text())


@dataclass
class LokiBackend:
    url: str
    labels: dict[str, str]  # forced into every query, e.g. {"lab": "lab-c"}
    dag_id: str = "lab_c_daily"
    timeout_s: float = 30

    def __post_init__(self) -> None:
        if not self.url.startswith(("http://", "https://")):
            raise ValueError(f"refusing non-http URL: {self.url}")

    def _query(
        self, query: str, t0: datetime, t1: datetime, limit: int, direction: str
    ) -> list[Line]:
        params = {
            "query": query,
            "start": str(int(t0.timestamp() * 1e9)),
            "end": str(int(t1.timestamp() * 1e9)),
            "limit": str(limit),
            "direction": direction,
        }
        url = f"{self.url.rstrip('/')}/loki/api/v1/query_range?{urllib.parse.urlencode(params)}"
        try:
            with urllib.request.urlopen(url, timeout=self.timeout_s) as resp:  # noqa: S310
                data = json.load(resp)
        except urllib.error.HTTPError as e:
            raise LokiError(
                f"Loki refused the query: {e.read().decode(errors='replace')[:300]}"
            ) from e
        except urllib.error.URLError as e:
            raise LokiError(f"Loki is not reachable: {e.reason}") from e
        if data.get("data", {}).get("resultType") != "streams":
            raise LokiError("not a log query")
        lines = [
            Line(int(ts), stream["stream"], text)
            for stream in data["data"]["result"]
            for ts, text in stream["values"]
        ]
        return sorted(lines, key=lambda line: line.ts)

    def query_logs(
        self, query: str, start: str | None, end: str | None, limit: int
    ) -> dict[str, Any]:
        scoped = scope(query, self.labels)
        t0, t1 = window(start, end)
        limit = max(1, min(limit, MAX_LINES))
        # backward: the most recent lines when there are more than limit
        lines = self._query(scoped, t0, t1, limit, "backward")
        kept = [line for line in lines if _keep(line)]
        return {
            "query": scoped,
            "start": t0.isoformat(),
            "end": t1.isoformat(),
            "lines_found": len(lines),
            "limit_reached": len(lines) >= limit,
            "lines": [line.render() for line in kept],
        }

    def error_context(
        self, run_id: str, task_id: str | None, before: int, after: int, since: str | None
    ) -> dict[str, Any]:
        selector = {
            "job": "airflow",
            "dag_id": self.dag_id,
            "run_id": label_value("run_id", run_id),
            **({"task_id": label_value("task_id", task_id)} if task_id else {}),
            **self.labels,
        }
        query = "{" + ", ".join(f'{k}="{v}"' for k, v in selector.items()) + "}"
        now = datetime.now(UTC)
        t0, t1 = (
            window(since, None, now) if since else (now - MAX_LOOKBACK + timedelta(minutes=1), now)
        )
        lines = self._query(query, t0, t1, 5000, "forward")
        tasks: list[dict[str, Any]] = []
        for task, task_lines in _latest_try_per_task(lines).items():
            errors = [i for i, line in enumerate(task_lines) if line.is_error()]
            if errors:
                keep: set[int] = set()
                for i in errors:
                    keep.update(range(max(0, i - before), min(len(task_lines), i + after + 1)))
                picked = [task_lines[i] for i in sorted(keep)]
            else:
                picked = task_lines[-before:]
            picked = [line for line in picked if _keep(line)]
            tasks.append(
                {
                    "task_id": task,
                    "error_lines": len(errors),
                    "total_lines": len(task_lines),
                    "lines": [line.render() for line in picked],
                }
            )
        tasks.sort(key=lambda t: (-int(t["error_lines"]), str(t["task_id"])))
        return {
            "dag_id": self.dag_id,
            "run_id": run_id,
            "note": "latest try of each task; error lines with the lines before them, or the "
            "last lines of tasks without errors",
            "tasks": tasks,
        }


def _latest_try_per_task(lines: list[Line]) -> dict[str, list[Line]]:
    """Lines of each task's most recent try. Airflow 3 tags each try's JSON lines with a ti_id;
    a plain-text line belongs to the try of the line before it."""
    by_task: dict[str, list[tuple[str | None, Line]]] = {}
    current: dict[str, str | None] = {}
    for line in lines:
        task = line.labels.get("task_id", "")
        parsed = line.parsed
        if parsed and parsed.get("ti_id"):
            current[task] = str(parsed["ti_id"])
        by_task.setdefault(task, []).append((current.get(task), line))
    result = {}
    for task, tagged in by_task.items():
        latest = tagged[-1][0]
        result[task] = [line for ti, line in tagged if ti == latest]
    return result
