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

from mcp_servers.common.clock import Clock, utc_now
from mcp_servers.common.platform import LAB_C
from mcp_servers.logs.logql import MAX_LOOKBACK, label_value, scope, window

MAX_LINES = 500
_COLOUR = re.compile(r"\x1b\[[0-9;]*m")  # dbt colours its output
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
        return compact_event(parsed)

    def render(self) -> str:
        stamp = datetime.fromtimestamp(self.ts / 1e9, UTC).isoformat(timespec="milliseconds")
        source = self.labels.get("task_id") or self.labels.get("job", "")
        return f"{stamp[:-6]}Z {source}: {self.text()}"


LINES_BUDGET = 6000  # characters of log lines per result, leaving room under the 8,000 cap


def pick_lines(
    texts: list[str], errors: list[int], before: int, after: int, budget: int = LINES_BUDGET
) -> list[int]:
    """Indexes of the lines to show (FR-MCP2: the error window plus N lines), within a character
    budget so the result is never cut mid-text. Error lines come first, then the lines just
    before each error, nearest first (where the cause usually is), then the lines after it.
    Without errors, the last `before` lines, newest first."""
    n = len(texts)
    if errors:
        ranked = [(0.0, i) for i in errors]
        for i in errors:
            ranked += [(float(d), i - d) for d in range(1, before + 1) if i - d >= 0]
            ranked += [(d + 0.5, i + d) for d in range(1, after + 1) if i + d < n]
    else:
        ranked = [(float(d), n - 1 - d) for d in range(min(before, n))]
    chosen: set[int] = set()
    used = 0
    for _, j in sorted(ranked):
        if j in chosen:
            continue
        cost = len(json.dumps(texts[j])) + 4  # as serialised in the result
        if used + cost > budget:
            break
        chosen.add(j)
        used += cost
    return sorted(chosen)


def compact_event(event: dict[str, Any]) -> str:
    """An Airflow structured log event as "LEVEL event", with each exception as type: value and
    where it was raised, instead of the full frames."""
    message = _COLOUR.sub("", str(event.get("event", "")))
    text = f"{str(event.get('level', '')).upper()} {message}".strip()
    for err in event.get("error_detail") or []:
        frames = err.get("frames") or [{}]
        last = frames[-1]
        where = f" at {last.get('filename')}:{last.get('lineno')}" if last.get("filename") else ""
        text += f" | {err.get('exc_type')}: {err.get('exc_value')}{where}"
    return text


def is_noise(message: str | dict[str, Any]) -> bool:
    """Python's caret markers under a traceback's source line carry nothing for the model; for a
    structured event the event text is checked, not the level in front of it."""
    text = str(message.get("event", "")) if isinstance(message, dict) else message
    return bool(_CARETS.match(text))


def _keep(line: Line) -> bool:
    parsed = line.parsed
    return not is_noise(parsed if parsed is not None and "event" in parsed else line.raw)


@dataclass
class LokiBackend:
    url: str
    labels: dict[str, str]  # forced into every query, e.g. {"lab": "lab-c"}
    dag_id: str = LAB_C.pipeline
    timeout_s: float = 30
    now: Clock = utc_now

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
        t0, t1 = window(start, end, self.now())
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
        now = self.now()
        t0, t1 = (
            window(since, None, now) if since else (now - MAX_LOOKBACK + timedelta(minutes=1), now)
        )
        lines = self._query(query, t0, t1, 5000, "forward")
        by_task = {
            task: [line for line in task_lines if _keep(line)]
            for task, task_lines in _latest_try_per_task(lines).items()
        }
        errors = {
            task: [i for i, line in enumerate(task_lines) if line.is_error()]
            for task, task_lines in by_task.items()
        }
        # Tasks with errors share most of the budget; the others show their last few lines.
        failing = sum(1 for e in errors.values() if e) or 1
        quiet = (len(by_task) - sum(1 for e in errors.values() if e)) or 1
        tasks: list[dict[str, Any]] = []
        for task, task_lines in by_task.items():
            texts = [line.render() for line in task_lines]
            budget = (
                LINES_BUDGET * 5 // 6 // failing if errors[task] else LINES_BUDGET // 6 // quiet
            )
            shown = pick_lines(texts, errors[task], before, after, budget)
            tasks.append(
                {
                    "task_id": task,
                    "error_lines": len(errors[task]),
                    "total_lines": len(texts),
                    "lines": [texts[i] for i in shown],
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
