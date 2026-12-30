"""The six MCP servers wired to an incident's replayed world.

    with replay(incident_dir) as session:
        async with Client(session.servers["logs-mcp"]) as client: ...

Every server keeps its real tools, guards and output pipeline; only what they read changes.
Redaction uses no deployment secrets (the snapshot holds none), and every call is recorded in
session.calls, as the tool_calls log would.
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, cast

from mcp.server.mcpserver import MCPServer

from evals.replay.backends import ReplayLoki, ReplayOrchestrator, ReplayWarehouse, Unavailable
from evals.replay.world import World, open_world
from mcp_servers.common.calls import ToolCall
from mcp_servers.common.redaction import Redactor
from mcp_servers.git import server as git_server
from mcp_servers.git.backend import GitBackend
from mcp_servers.lineage import server as lineage_server
from mcp_servers.lineage.backend import DbtLineage
from mcp_servers.logs import server as logs_server
from mcp_servers.orchestrator import server as orchestrator_server
from mcp_servers.quality import server as quality_server
from mcp_servers.quality.backend import DbtQuality
from mcp_servers.warehouse import server as warehouse_server

# A folder made by tempfile for a replayed world or a dbt run, with everything before it.
_TEMP_DIR = re.compile(r"(?:/[^\s/'\":]+)*/(?:replay|lineage)-[a-z0-9_]{8}(?![a-z0-9_])")


class ReplayRedactor(Redactor):
    """Also hides where the replay runs. The folder has a random name and dbt puts it in its error
    messages, so the same incident would read differently each time."""

    def _walk(self, obj: Any, counts: Counter[str]) -> Any:
        return super()._walk(
            _TEMP_DIR.sub("<replay>", obj) if isinstance(obj, str) else obj, counts
        )


@dataclass
class Session:
    world: World
    servers: dict[str, MCPServer]
    calls: list[ToolCall] = field(default_factory=list)


def _clock(world: World) -> Any:
    return lambda: world.now


@contextmanager
def replay(incident: Path) -> Iterator[Session]:
    with open_world(incident) as world:
        calls: list[ToolCall] = []
        platform = world.platform
        redactor, sink, now = ReplayRedactor(), calls.append, _clock(world)
        if world.warehouse:
            warehouse: Any = ReplayWarehouse(world.warehouse, world.landing, platform)
        else:
            warehouse = Unavailable("the warehouse")
        if world.workspace:
            lineage: Any = DbtLineage(world.workspace / "dbt", dict(platform.dbt_env))
            git: Any = GitBackend(world.workspace, now=now)
        else:
            lineage, git = Unavailable("the dbt project"), Unavailable("the code repository")
        if world.warehouse and world.workspace:
            quality: Any = DbtQuality(world.warehouse, world.run_results, lineage, now, platform)
        else:
            quality = Unavailable("data quality results")
        loki = ReplayLoki(world.evidence, world.alert, dict(platform.log_labels), now)
        orchestrator = ReplayOrchestrator(
            world.evidence, world.workspace, platform.pipeline, platform.dags_dir
        )
        servers = {
            warehouse_server.NAME: warehouse_server.build_server(
                cast(Any, warehouse), redactor, sink
            ),
            logs_server.NAME: logs_server.build_server(loki, redactor, sink),
            orchestrator_server.NAME: orchestrator_server.build_server(
                orchestrator, redactor, sink, platform.pipeline
            ),
            git_server.NAME: git_server.build_server(git, redactor, sink),
            lineage_server.NAME: lineage_server.build_server(lineage, redactor, sink),
            quality_server.NAME: quality_server.build_server(quality, redactor, sink),
        }
        yield Session(world, servers, calls)
