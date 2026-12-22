"""quality-mcp: read-only data-quality tools for the agent (PRD tool catalog, FR-MCP1)."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Annotated

import duckdb
from mcp.server.mcpserver import MCPServer
from pydantic import Field

from mcp_servers.common.calls import CallSink, stderr_sink
from mcp_servers.common.redaction import Redactor
from mcp_servers.common.tools import READ_ONLY, ToolRunner
from mcp_servers.lineage.backend import DbtLineage, LineageError
from mcp_servers.quality.backend import LabCQuality, Quality, QualityError

NAME = "quality-mcp"
INSTRUCTIONS = (
    "Read-only data-quality results: dbt test and build results per asset over time, data "
    "contract checks on each delivery, and rows quarantined by the contract with their reasons."
)
Window = Annotated[
    str | None,
    Field(
        description="ISO-8601 time or a duration back from now (2h, 3d); default 7d", max_length=40
    ),
]


def build_server(quality: Quality, redactor: Redactor, sink: CallSink = stderr_sink) -> MCPServer:
    server = MCPServer(NAME, instructions=INSTRUCTIONS)
    failures = (QualityError, LineageError, duckdb.Error)
    call = ToolRunner(NAME, redactor, sink, failures=failures).call

    @server.tool(
        description=(
            "Quality check results for an asset: which checks fail now, the latest result of "
            "each, and their history (dbt tests and builds, and data contract checks)."
        ),
        annotations=READ_ONLY,
        structured_output=False,
    )
    def get_check_results(
        asset: Annotated[
            str,
            Field(
                description="Table or model, e.g. raw.green_trips or stg_green_trips",
                max_length=250,
            ),
        ],
        window: Window = None,
    ) -> str:
        args = {"asset": asset, "window": window}
        return call("get_check_results", args, lambda: quality.check_results(asset, window))

    @server.tool(
        description=(
            "Rows quarantined by the data contract, per delivery day: how many, which rules they "
            "broke, the most common bad values, and the day's contract status."
        ),
        annotations=READ_ONLY,
        structured_output=False,
    )
    def get_quarantine_stats(
        day: Annotated[
            str | None, Field(description="One delivery day, YYYY-MM-DD", max_length=10)
        ] = None,
        window: Window = None,
    ) -> str:
        args = {"day": day, "window": window}
        return call("get_quarantine_stats", args, lambda: quality.quarantine_stats(day, window))

    return server


def main() -> None:
    from lab.lab_c import data, dq
    from lab.lab_c.workspace import WORKSPACE

    quality = LabCQuality(
        warehouse=Path(os.environ.get("WAREHOUSE_PATH", data.WAREHOUSE)),
        run_results_dir=Path(os.environ.get("DQ_RUN_RESULTS_DIR", dq.RUN_RESULTS_DIR)),
        lineage=DbtLineage(Path(os.environ.get("DBT_PROJECT_DIR", WORKSPACE / "dbt"))),
    )
    build_server(quality, Redactor.from_env()).run("stdio")


if __name__ == "__main__":
    main()
