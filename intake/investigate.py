"""One investigation of a real incident: the agent on the live MCP servers."""

from __future__ import annotations

import asyncio
import os
import sys
import tempfile
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import Any, TextIO, cast

from mcp.client.stdio import StdioServerParameters, stdio_client

from agent.graph import ChatModel, Investigator, investigate
from agent.schemas import Report
from agent.tools import Toolbox
from intake.alerts import Alert
from intake.store import Incident, Store, tool_calls
from mcp_servers.orchestrator.adapters import OrchestratorError

SERVERS = ("orchestrator", "logs", "warehouse", "lineage", "quality", "git")
RunLookup = Callable[[str, str], dict[str, Any]]  # (pipeline, run id) -> the run and its tasks
ServerFactory = Callable[[TextIO], Mapping[str, Any]]


def live_servers(log: TextIO) -> Mapping[str, Any]:
    """Every MCP server as its own process (FR-MCP1); what they log, tool calls too, goes to log."""
    return {
        f"{name}-mcp": stdio_client(
            StdioServerParameters(
                command=sys.executable,
                args=["-m", f"mcp_servers.{name}.server"],
                # The servers redact this deployment's secrets, so they have to know them.
                env=dict(os.environ),
                cwd=os.getcwd(),
            ),
            errlog=log,
        )
        for name in SERVERS
    }


def with_tasks(alert: Alert, lookup: RunLookup) -> Alert:
    """The alert with the run's failed and skipped tasks, which the orchestrator knows best."""
    if alert.source != "airflow" or alert.failed_tasks:
        return alert
    try:
        tasks = lookup(alert.pipeline, alert.run_id)["tasks"]
    except OrchestratorError:
        return alert  # the agent can work without them
    names = {
        state: [t["task_id"] for t in tasks if t.get("state") == state]
        for state in ("failed", "skipped")
    }
    return Alert.model_validate(
        alert.model_dump() | {"failed_tasks": names["failed"], "skipped_tasks": names["skipped"]}
    )


async def _run(alert: Alert, thread: str, model: ChatModel, servers: Mapping[str, Any]) -> Report:
    async with Toolbox(servers) as tools:
        return await investigate(Investigator(tools, model), alert.for_agent(), thread)


def investigate_incident(
    store: Store,
    incident: Incident,
    model: ChatModel,
    lookup: RunLookup,
    servers: ServerFactory = live_servers,
) -> Report:
    """Investigates and saves the report with every tool call that was made (FR-MCP5)."""
    incident = Incident(incident.incident_id, with_tasks(incident.alert, lookup))
    with tempfile.TemporaryFile("w+", encoding="utf-8") as log:
        report = asyncio.run(
            _run(incident.alert, incident.incident_id, model, servers(cast(TextIO, log)))
        )
        log.seek(0)
        calls = tool_calls(log)
    store.save(incident, report, calls, datetime.now(UTC))
    return report
