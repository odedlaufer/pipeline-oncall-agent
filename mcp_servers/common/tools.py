"""Runs one tool call the same way in every MCP server.

The tool's result, or the reason it was refused or failed, goes through the shared output pipeline
(redaction, size cap, untrusted wrapper) and one ToolCall record is written. Refusals, failures and
timeouts reach the model as tool errors with the reason, so it can adjust; nothing crashes the
server.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations

from mcp_servers.common.calls import CallSink, ToolCall, arguments_hash, stderr_sink
from mcp_servers.common.output import prepare
from mcp_servers.common.redaction import Redactor

READ_ONLY = ToolAnnotations(read_only_hint=True, destructive_hint=False, open_world_hint=False)


class Blocked(ValueError):
    """The call is not allowed; str(error) is the reason given to the model and logged."""


@dataclass
class ToolRunner:
    server: str
    redactor: Redactor
    sink: CallSink = stderr_sink
    # Errors from the system behind the tool (a failed query): reported with their message.
    failures: tuple[type[Exception], ...] = ()

    def call(self, tool: str, arguments: dict[str, Any], fn: Callable[[], Any]) -> str:
        start = time.monotonic()
        allowed, reason, error = True, None, None
        try:
            result: Any = fn()
        except Blocked as e:
            allowed, reason, result = False, str(e), f"blocked: {e}"
        except TimeoutError as e:
            error, result = str(e), f"timeout: {e}"
        except self.failures as e:
            # Error text can quote data, so it goes through the same pipeline as results.
            error, result = type(e).__name__, f"query failed: {e}"
        except Exception as e:  # anything else: report it, never crash the server
            error, result = type(e).__name__, f"tool error: {type(e).__name__}: {e}"
        output = prepare(self.server, tool, result, self.redactor)
        self.sink(
            ToolCall(
                server=self.server,
                tool=tool,
                arguments_hash=arguments_hash(arguments),
                duration_ms=int((time.monotonic() - start) * 1000),
                result_size=output.raw_chars,
                allowed=allowed,
                blocked_reason=reason,
                error=error,
                redactions=dict(output.redactions),
                suspicious=output.suspicious,
            )
        )
        if allowed and error is None:
            return output.text
        raise ToolError(output.text)
