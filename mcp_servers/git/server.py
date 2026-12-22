"""git-mcp: read-only code history tools for the agent (PRD tool catalog, FR-MCP1)."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Annotated

from mcp.server.mcpserver import MCPServer
from pydantic import Field

from mcp_servers.common.calls import CallSink, stderr_sink
from mcp_servers.common.redaction import Redactor
from mcp_servers.common.tools import READ_ONLY, ToolRunner
from mcp_servers.git.backend import MAX_COMMITS, Backend, GitBackend, GitError

NAME = "git-mcp"
INSTRUCTIONS = (
    "Read-only access to the pipeline code repository (the dbt project and DAGs): recent commits, "
    "one commit's diff, and who last changed a line."
)
RepoPath = Annotated[
    str, Field(description="Path in the repository, e.g. dbt/models/x.sql", max_length=250)
]


def build_server(backend: Backend, redactor: Redactor, sink: CallSink = stderr_sink) -> MCPServer:
    server = MCPServer(NAME, instructions=INSTRUCTIONS)
    call = ToolRunner(NAME, redactor, sink, failures=(GitError,)).call

    @server.tool(
        description=(
            "Recent commits, newest first, with author, date, subject and files changed; "
            "optionally only those touching a path."
        ),
        annotations=READ_ONLY,
        structured_output=False,
    )
    def recent_commits(
        path: RepoPath | None = None,
        since: Annotated[
            str | None,
            Field(
                description="ISO-8601 time or a duration back from now (2h, 3d); default 7d",
                max_length=40,
            ),
        ] = None,
        limit: Annotated[int, Field(description="Commits to return", ge=1, le=MAX_COMMITS)] = 20,
    ) -> str:
        args = {"path": path, "since": since, "limit": limit}
        return call("recent_commits", args, lambda: backend.recent_commits(path, since, limit))

    @server.tool(
        description=(
            "One commit's message, file stats and patch; large patches show whole files within "
            "the size limit and list the rest."
        ),
        annotations=READ_ONLY,
        structured_output=False,
    )
    def get_diff(
        commit: Annotated[str, Field(description="Commit SHA, HEAD or HEAD~N", max_length=40)],
        path: RepoPath | None = None,
    ) -> str:
        return call(
            "get_diff", {"commit": commit, "path": path}, lambda: backend.get_diff(commit, path)
        )

    @server.tool(
        description="Who last changed a line of a file, and the lines around it, at HEAD.",
        annotations=READ_ONLY,
        structured_output=False,
    )
    def blame(
        file: RepoPath,
        line: Annotated[int, Field(description="Line number", ge=1, le=1_000_000)],
        context: Annotated[int, Field(description="Lines around it", ge=0, le=20)] = 3,
    ) -> str:
        args = {"file": file, "line": line, "context": context}
        return call("blame", args, lambda: backend.blame(file, line, context))

    return server


def main() -> None:
    from lab.lab_c.workspace import WORKSPACE

    repo = Path(os.environ.get("GIT_REPO", WORKSPACE))
    build_server(GitBackend(repo), Redactor.from_env()).run("stdio")


if __name__ == "__main__":
    main()
