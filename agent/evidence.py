"""Tool results as the models see them: numbered, shortened and marked as untrusted data.

The local models read 8k tokens at most, so JSON is turned into short lines and log noise is
dropped. When everything together is too long, the longest results are cut first.
"""

from __future__ import annotations

import hashlib
import json
import re
from typing import Any, TypedDict

from agent.tools import ToolResult
from mcp_servers.common.output import TAG, cap

MAX_ITEM_CHARS = 4500
MIN_ITEM_CHARS = 250
_LOG_PREFIX = re.compile(r"^\S+Z \S+: (?:INFO +)?")
_NOISE = re.compile(
    r"::(end)?group::|\[RUN\]\s*$|^\s*$|^[\d:]+\s*$|DAG bundles loaded|Filling up the DagBag|"
    r"Worker startup|Tmp dir root|Pushing xcom"
)


class Evidence(TypedDict):
    id: str
    tool: str
    arguments: dict[str, Any]
    ok: bool
    empty: bool  # it worked and found nothing
    text: str
    notes: list[str]


def _log_lines(lines: list[str]) -> list[str]:
    short = [_LOG_PREFIX.sub("", line) for line in lines]
    return [re.sub(r"\.{4,}", " ", line) for line in short if not _NOISE.search(line)]


def _log(data: dict[str, Any]) -> str:
    out = []
    for task in data["tasks"]:
        out.append(f"task {task['task_id']}: {task['error_lines']} error lines")
        out += _log_lines(task["lines"])
    return "\n".join(out) or "no log lines for this run"


def _runs(data: dict[str, Any]) -> str:
    return "\n".join(
        f"{r['logical_date'][:10]} {r['state']} (run {r['dag_run_id']}, started {r['start_date']})"
        for r in data["runs"]
    )


def _commits(data: dict[str, Any]) -> str:
    return (
        "\n".join(
            f"{c['commit'][:10]} {c['date']} {c['author']}: {c['subject']} "
            f"[{', '.join(c['files'][:6])}]"
            for c in data["commits"]
        )
        or f"no commits since {data['since']}"
    )


def _diff(data: dict[str, Any]) -> str:
    return f"{data['commit'][:10]} {data['author']}: {data['message']}\n{data['patch']}"


# dbt counts the rows that break a test, which reads easily as the opposite.
_DBT_FAILURE = re.compile(r"Got (\d+) results?, configured to fail if != 0")


def _checks(data: dict[str, Any]) -> str:
    def line(check: dict[str, Any]) -> str:
        message = _DBT_FAILURE.sub(r"\1 rows break this rule", str(check["message"]))
        return f"{check['run_id']} {check['check']}: {check['status']} ({message})"

    failing = {c["check"] for c in data["failing_now"]}
    passing = [c["check"] for c in data["latest"] if c["check"] not in failing]
    return "\n".join(
        [
            f"failing now on {data['asset']}:",
            *([line(c) for c in data["failing_now"]] or ["nothing"]),
            f"checked and not failing: {', '.join(passing) or 'nothing'}",
            f"dbt tests on it: {', '.join(data['checks_known']) or 'none'}. A problem that no "
            "check looks for does not show here.",
            "earlier results of the failing checks:",
            *([line(c) for c in data["history"] if c["check"] in failing][:8] or ["none"]),
        ]
    )


def _table(data: dict[str, Any]) -> str:
    columns = ", ".join(f"{c['name']} {c['type']}" for c in data["columns"])
    return f"{data['table']}: {data['row_count']} rows; columns: {columns}"


def _lineage(data: dict[str, Any]) -> str:
    return "\n".join(
        f"{data['direction']} {n['depth']}: {n['name']} ({n['type']})" for n in data["nodes"]
    )


_SHORT = {
    "get_error_context": _log,
    "list_runs": _runs,
    "recent_commits": _commits,
    "get_diff": _diff,
    "get_check_results": _checks,
    "describe_table": _table,
    "upstream": _lineage,
    "downstream": _lineage,
}


def shorten(tool: str, result: ToolResult) -> str:
    """The result in few characters; as it came when it is an error, was cut or is unexpected."""
    if not result.ok:
        return result.body
    try:
        data = json.loads(result.body)
        short = _SHORT.get(tool)
        return short(data) if short else json.dumps(data, separators=(",", ":"))
    except (ValueError, KeyError, TypeError):
        return result.body


_ANSWER = {
    "get_error_context": "tasks",
    "query_logs": "lines",
    "recent_commits": "commits",
    "get_quarantine_stats": "days",
    "run_readonly_sql": "rows",
}


def found_nothing(tool: str, result: ToolResult) -> bool:
    """Whether a call that worked came back without any log line, commit or row."""
    if not result.ok or tool not in _ANSWER:
        return False
    try:
        return not json.loads(result.body)[_ANSWER[tool]]
    except (ValueError, KeyError, TypeError):
        return False


def shows_a_cause(item: Evidence) -> bool:
    """Whether a finding can rest on this result. A failed or empty lookup says nothing about the
    cause, and the run history only says that the run failed."""
    return item["ok"] and not item["empty"] and item["tool"] != "list_runs"


def label(item: Evidence) -> str:
    arguments = ", ".join(f"{k}={v}" for k, v in item["arguments"].items())
    arguments = re.sub(r"\s+", " ", arguments)[:160]
    outcome = " (found nothing)" if item["empty"] else "" if item["ok"] else " FAILED"
    return f"{item['id']}: {item['tool']}({arguments}){outcome}"


def _block(item: Evidence, limit: int) -> str:
    # The key closes the block. Data cannot contain it: it is a hash of the data itself, and
    # unlike a random one it leaves the prompt the same on every run.
    key = hashlib.sha256(item["text"].encode()).hexdigest()[:12]
    text, _ = cap(item["text"], limit)
    notes = "".join(f"note: {n}\n" for n in item["notes"])
    return f'### {label(item)}\n<{TAG} id="{key}">\n{notes}{text}\n</{TAG} id="{key}">'


def render(evidence: list[Evidence], budget: int) -> str:
    """Every result, each cut to the largest common length that keeps the total in the budget."""
    limit = MAX_ITEM_CHARS
    while True:
        text = "\n\n".join(_block(item, limit) for item in evidence)
        if len(text) <= budget or limit <= MIN_ITEM_CHARS:
            return text
        limit = max(int(limit * 0.85), MIN_ITEM_CHARS)
