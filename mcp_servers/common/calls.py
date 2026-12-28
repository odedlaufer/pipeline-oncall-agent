"""One record per tool call (FR-MCP5), written by every MCP server.

The record has the columns of the tool_calls table in the PRD's data model. The default sink writes
one JSON line per call to stderr (stdout carries the MCP protocol over stdio); the on-call service
reads those lines and saves them with the incident.
"""

from __future__ import annotations

import hashlib
import json
import sys
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass(frozen=True)
class ToolCall:
    server: str
    tool: str
    arguments_hash: str
    duration_ms: int
    result_size: int  # characters before redaction and cutting
    allowed: bool
    blocked_reason: str | None = None
    error: str | None = None
    redactions: dict[str, int] = field(default_factory=dict)
    suspicious: tuple[str, ...] = ()


CallSink = Callable[[ToolCall], None]


def arguments_hash(arguments: dict[str, Any]) -> str:
    """Hash of the arguments, so calls can be grouped without storing what was asked."""
    canonical = json.dumps(arguments, sort_keys=True, default=str, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()[:16]


def stderr_sink(call: ToolCall) -> None:
    print(json.dumps({"tool_call": asdict(call)}, default=list), file=sys.stderr, flush=True)
