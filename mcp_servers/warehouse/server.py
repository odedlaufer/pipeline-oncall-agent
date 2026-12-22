"""warehouse-mcp: read-only warehouse tools for the agent (PRD tool catalog, FR-MCP1, SAFE-1/2).

Every result goes through the shared output pipeline (redaction, size cap, untrusted wrapper), and
every call, allowed or blocked, is recorded for the tool_calls log.
"""

from __future__ import annotations

import os
import time
from collections.abc import Callable
from pathlib import Path
from typing import Annotated, Any

import duckdb
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations
from pydantic import Field

from mcp_servers.common.calls import CallSink, ToolCall, arguments_hash, stderr_sink
from mcp_servers.common.output import prepare
from mcp_servers.common.redaction import Redactor
from mcp_servers.warehouse.backend import MAX_SAMPLE, Backend, DuckDBBackend
from mcp_servers.warehouse.readonly import SqlTimeout
from mcp_servers.warehouse.sql_guard import SqlBlocked

NAME = "warehouse-mcp"
READ_ONLY = ToolAnnotations(read_only_hint=True, destructive_hint=False, open_world_hint=False)
INSTRUCTIONS = (
    "Read-only access to the pipeline's DuckDB warehouse: tables in the raw and main schemas. "
    "Start with describe_table, then sample_rows or run_readonly_sql for targeted checks."
)

Table = Annotated[
    str, Field(description="Table as schema.table, e.g. raw.green_trips", max_length=128)
]


def build_server(backend: Backend, redactor: Redactor, sink: CallSink = stderr_sink) -> MCPServer:
    server = MCPServer(NAME, instructions=INSTRUCTIONS)

    def call(tool: str, arguments: dict[str, Any], fn: Callable[[], Any]) -> str:
        start = time.monotonic()
        allowed, reason, error = True, None, None
        try:
            result: Any = fn()
        except SqlBlocked as e:
            allowed, reason, result = False, str(e), f"blocked: {e}"
        except SqlTimeout as e:
            error, result = str(e), f"timeout: {e}"
        except duckdb.Error as e:
            # Error text can quote data, so it goes through the same pipeline as results.
            error, result = type(e).__name__, f"query failed: {e}"
        except Exception as e:  # anything else: report it, never crash the server
            error, result = type(e).__name__, f"tool error: {type(e).__name__}: {e}"
        output = prepare(NAME, tool, result, redactor)
        sink(
            ToolCall(
                server=NAME,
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

    @server.tool(
        description="Columns (name, type, nullable) and row count of a warehouse table.",
        annotations=READ_ONLY,
        structured_output=False,
    )
    def describe_table(table: Table) -> str:
        return call("describe_table", {"table": table}, lambda: backend.describe_table(table))

    @server.tool(
        description=f"A repeatable random sample of up to {MAX_SAMPLE} rows from a table.",
        annotations=READ_ONLY,
        structured_output=False,
    )
    def sample_rows(
        table: Table,
        n: Annotated[int, Field(description="Rows to return", ge=1, le=MAX_SAMPLE)] = 10,
    ) -> str:
        return call("sample_rows", {"table": table, "n": n}, lambda: backend.sample_rows(table, n))

    @server.tool(
        description=(
            "Run one read-only SELECT (DuckDB SQL) on the raw and main schemas, plus "
            "information_schema.tables and columns. LIMIT is capped at 1,000 rows and queries "
            "stop after 30 s. Writes, file reads and settings are refused with the reason."
        ),
        annotations=READ_ONLY,
        structured_output=False,
    )
    def run_readonly_sql(
        sql: Annotated[str, Field(description="One SELECT statement", max_length=10_000)],
    ) -> str:
        return call("run_readonly_sql", {"sql": sql}, lambda: backend.run_sql(sql))

    @server.tool(
        description=(
            "Compare a table's source schema on two days: added, removed and retyped columns. "
            "History is kept for raw.green_trips (daily landing partitions)."
        ),
        annotations=READ_ONLY,
        structured_output=False,
    )
    def compare_schema(
        table: Table,
        t1: Annotated[str, Field(description="Earlier day, YYYY-MM-DD", max_length=10)],
        t2: Annotated[str, Field(description="Later day, YYYY-MM-DD", max_length=10)],
    ) -> str:
        args = {"table": table, "t1": t1, "t2": t2}
        return call("compare_schema", args, lambda: backend.compare_schema(table, t1, t2))

    return server


def main() -> None:
    from lab.lab_c import data

    warehouse = Path(os.environ.get("WAREHOUSE_PATH", data.WAREHOUSE))
    landing = Path(os.environ.get("LANDING_DIR", data.LANDING_DIR))
    backend = DuckDBBackend(warehouse, landing={"raw.green_trips": landing})
    build_server(backend, Redactor.from_env()).run("stdio")


if __name__ == "__main__":
    main()
