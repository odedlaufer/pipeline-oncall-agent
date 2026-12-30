"""The checks a model can choose from to test a hypothesis: one tool, one text argument.

A narrow menu instead of every tool's full schema, so that small models can use it.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable
from typing import Any

from mcp_servers.common.platform import LAB_C, Platform

_NAME = re.compile(r"^[\w.]+$")
_SHA = re.compile(r"\b[0-9a-f]{7,40}\b")


def _named(key: str) -> Callable[[str], dict[str, Any] | None]:
    return lambda value: {key: value} if _NAME.match(value) else None


def _commit(value: str) -> dict[str, Any] | None:
    found = _SHA.search(value)
    return {"commit": found[0][:10]} if found else None


def _path(value: str) -> dict[str, Any] | None:
    """The first path in the text. Logs show full paths of the machine, but only a path inside the
    repository has a history."""
    words = re.findall(r"[\w./~-]+", value.split("@")[0])
    paths = [w for w in words if "/" in w or "." in w] or (words if len(words) == 1 else [])
    if not paths:
        return None
    path = paths[0].removeprefix("./")
    inside = re.match(r"[A-Za-z0-9_][A-Za-z0-9_./-]*$", path) and ".." not in path.split("/")
    return {"path": path} if inside else None


def _sql(value: str) -> dict[str, Any] | None:
    return {"sql": value.rstrip("; \n")} if value else None


def _log_text(value: str) -> dict[str, Any] | None:
    # A JSON string is a valid LogQL string: the text cannot leave its quotes.
    return {"query": f'{{job="airflow"}} |= {json.dumps(value)}', "limit": 30} if value else None


NO_CHECK = "none"
CHECKS: dict[str, tuple[str, Callable[[str], dict[str, Any] | None]]] = {
    "get_diff": ("what a commit changed; argument: its id", _commit),
    "recent_commits": ("commits that touched a file; argument: its path", _path),
    "get_check_results": ("quality checks of a table; argument: its name", _named("asset")),
    "describe_table": ("a table's columns and row count; argument: its name", _named("table")),
    "run_readonly_sql": (
        "one DuckDB SELECT on tables of the {schemas} schemas; it cannot read files such as "
        "parquet or csv, the {raw} tables hold what was delivered; argument: the SQL",
        _sql,
    ),
    "query_logs": ("task log lines of all runs that contain a text; argument: the text", _log_text),
    "get_dag_or_flow_definition": ("the pipeline's tasks and code; no argument", lambda _: {}),
}


def menu(platform: Platform = LAB_C) -> str:
    *others, last = platform.schemas
    names = {"schemas": f"{', '.join(others)} and {last}", "raw": platform.schemas[0]}
    lines = [f"- {tool}: {text.format(**names)}" for tool, (text, _) in CHECKS.items()]
    return "\n".join([*lines, f"- {NO_CHECK}: the evidence above is already enough"])


def arguments(tool: str, value: str) -> dict[str, Any] | None:
    """The tool's arguments, or None when there is nothing to call."""
    if tool not in CHECKS:
        return None
    return CHECKS[tool][1](value.strip())
