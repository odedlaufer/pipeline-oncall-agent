"""lineage-mcp: read-only lineage tools for the agent (PRD tool catalog, FR-MCP1)."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Annotated

from mcp.server.mcpserver import MCPServer
from pydantic import Field

from mcp_servers.common.calls import CallSink, stderr_sink
from mcp_servers.common.redaction import Redactor
from mcp_servers.common.tools import READ_ONLY, ToolRunner
from mcp_servers.lineage.backend import MAX_DEPTH, DbtLineage, Lineage, LineageError

NAME = "lineage-mcp"
INSTRUCTIONS = (
    "Read-only lineage of the pipeline's data assets from the dbt project: what an asset is built "
    "from (upstream, back to the Airflow task that loads it and the data's origin), what is built "
    "from it (downstream), its dbt tests, and who owns it."
)
Asset = Annotated[
    str,
    Field(description="Table or model, e.g. raw.green_trips or stg_green_trips", max_length=250),
]
Depth = Annotated[int, Field(description="How many steps to follow", ge=1, le=MAX_DEPTH)]


def build_server(lineage: Lineage, redactor: Redactor, sink: CallSink = stderr_sink) -> MCPServer:
    server = MCPServer(NAME, instructions=INSTRUCTIONS)
    call = ToolRunner(NAME, redactor, sink, failures=(LineageError,)).call

    @server.tool(
        description="What an asset is built from, step by step, with owners and dbt tests.",
        annotations=READ_ONLY,
        structured_output=False,
    )
    def upstream(asset: Asset, depth: Depth = 3) -> str:
        return call(
            "upstream", {"asset": asset, "depth": depth}, lambda: lineage.upstream(asset, depth)
        )

    @server.tool(
        description="What is built from an asset, step by step: what a failure here affects.",
        annotations=READ_ONLY,
        structured_output=False,
    )
    def downstream(asset: Asset, depth: Depth = 3) -> str:
        return call(
            "downstream", {"asset": asset, "depth": depth}, lambda: lineage.downstream(asset, depth)
        )

    @server.tool(
        description="Who owns an asset, with its description and source file.",
        annotations=READ_ONLY,
        structured_output=False,
    )
    def asset_owner(asset: Asset) -> str:
        return call("asset_owner", {"asset": asset}, lambda: lineage.owner(asset))

    return server


def main() -> None:
    from lab.lab_c.workspace import WORKSPACE

    project = Path(os.environ.get("DBT_PROJECT_DIR", WORKSPACE / "dbt"))
    build_server(DbtLineage(project), Redactor.from_env()).run("stdio")


if __name__ == "__main__":
    main()
