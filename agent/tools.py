"""The agent's only way to the outside world: read-only tools of the MCP servers.

A tool that its server does not mark as read-only cannot be called from here, whatever a model
asks for.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from contextlib import AsyncExitStack
from dataclasses import dataclass
from types import TracebackType
from typing import Any, Self

from mcp import Client

_WRAPPED = re.compile(
    r"<tool_output [^>]*>\n[^\n]*\n(?P<notes>(?:note: [^\n]*\n)*)---\n(?P<body>.*)\n</tool_output ",
    re.S,
)


class ToolUnavailable(RuntimeError):
    """The tool does not exist or is not read-only."""


@dataclass(frozen=True)
class ToolResult:
    ok: bool
    body: str  # untrusted data
    notes: tuple[str, ...] = ()  # added by the server: what was redacted, cut or flagged


def unwrap(text: str, ok: bool) -> ToolResult:
    found = _WRAPPED.search(text)
    if not found:
        return ToolResult(ok, text)
    notes = tuple(line.removeprefix("note: ") for line in found["notes"].splitlines())
    return ToolResult(ok, found["body"], notes)


class Toolbox:
    """Open connections to the MCP servers, by name. A server is anything mcp.Client accepts."""

    def __init__(self, servers: Mapping[str, Any]) -> None:
        self._servers = servers
        self._stack = AsyncExitStack()
        self._tools: dict[str, Client] = {}

    async def __aenter__(self) -> Self:
        try:
            for server in self._servers.values():
                client = await self._stack.enter_async_context(Client(server))
                for tool in (await client.list_tools()).tools:
                    if tool.annotations and tool.annotations.read_only_hint:
                        self._tools[tool.name] = client
        except BaseException:
            await self._stack.aclose()
            raise
        return self

    async def __aexit__(
        self,
        kind: type[BaseException] | None,
        error: BaseException | None,
        trace: TracebackType | None,
    ) -> None:
        # Closed as if all went well: passed on, an error would come back wrapped in the clients'
        # exception groups, and callers could not catch it by its type.
        await self._stack.aclose()

    async def call(self, tool: str, arguments: dict[str, Any]) -> ToolResult:
        client = self._tools.get(tool)
        if client is None:
            raise ToolUnavailable(f"{tool} is not a read-only tool of any connected server")
        result = await client.call_tool(tool, arguments)
        text = "\n".join(c.text for c in result.content if c.type == "text")
        return unwrap(text, not result.is_error)
