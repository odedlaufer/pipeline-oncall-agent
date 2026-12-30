"""logs-mcp: read-only, time-bounded log tools for the agent (PRD tool catalog, FR-MCP1/2)."""

from __future__ import annotations

import os
from typing import Annotated

from mcp.server.mcpserver import MCPServer
from pydantic import Field

from mcp_servers.common.calls import CallSink, stderr_sink
from mcp_servers.common.platform import LAB_C
from mcp_servers.common.redaction import Redactor
from mcp_servers.common.tools import READ_ONLY, ToolRunner
from mcp_servers.logs.backend import MAX_LINES, Backend, LokiBackend, LokiError

NAME = "logs-mcp"
INSTRUCTIONS = (
    'Read-only access to the pipeline\'s logs in Loki. Streams: job="airflow" (task logs, '
    'labelled dag_id, run_id, task_id, attempt) and job="airflow-service" (scheduler and other '
    "Airflow services). Start with get_error_context for a failed run, then query_logs."
)
Time = Annotated[
    str | None,
    Field(description="ISO-8601 time or a duration back from now (30m, 2h, 1d)", max_length=40),
]


def build_server(backend: Backend, redactor: Redactor, sink: CallSink = stderr_sink) -> MCPServer:
    server = MCPServer(NAME, instructions=INSTRUCTIONS)
    call = ToolRunner(NAME, redactor, sink, failures=(LokiError,)).call

    @server.tool(
        description=(
            "Run a LogQL log query (it starts with a stream selector, e.g. "
            '{job="airflow", task_id="dbt_build"} |= "Error") over at most 24 hours in the last '
            f"7 days. Returns up to {MAX_LINES} of the most recent matching lines, shortened."
        ),
        annotations=READ_ONLY,
        structured_output=False,
    )
    def query_logs(
        query: Annotated[str, Field(description="LogQL log query", max_length=1000)],
        start: Time = None,
        end: Time = None,
        limit: Annotated[int, Field(description="Most lines to return", ge=1, le=MAX_LINES)] = 100,
    ) -> str:
        args = {"query": query, "start": start, "end": end, "limit": limit}
        return call("query_logs", args, lambda: backend.query_logs(query, start, end, limit))

    @server.tool(
        description=(
            "The errors in a pipeline run's task logs with the lines before them (where the cause "
            "usually is), from the latest try of each task; tasks without errors show their last "
            "lines."
        ),
        annotations=READ_ONLY,
        structured_output=False,
    )
    def get_error_context(
        run_id: Annotated[str, Field(description="Run id from the alert", max_length=250)],
        task_id: Annotated[str | None, Field(description="Only this task", max_length=250)] = None,
        before: Annotated[int, Field(description="Lines before each error", ge=0, le=100)] = 30,
        after: Annotated[int, Field(description="Lines after each error", ge=0, le=50)] = 5,
        since: Time = None,
    ) -> str:
        args = {"run_id": run_id, "task_id": task_id, "before": before, "after": after}
        return call(
            "get_error_context",
            {**args, "since": since},
            lambda: backend.error_context(run_id, task_id, before, after, since),
        )

    return server


def main() -> None:
    url = os.environ.get("LOKI_URL", "http://localhost:53100")
    build_server(LokiBackend(url, dict(LAB_C.log_labels), LAB_C.pipeline), Redactor.from_env()).run(
        "stdio"
    )


if __name__ == "__main__":
    main()
