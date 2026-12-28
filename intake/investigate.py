"""One investigation of a real incident: the agent on the live MCP servers."""

from __future__ import annotations

import asyncio
import os
import sys
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, TextIO

from langgraph.checkpoint.base import BaseCheckpointSaver
from mcp.client.stdio import StdioServerParameters, stdio_client

from agent.graph import ChatModel, Investigator, investigate, next_step
from agent.schemas import Report
from agent.tools import Toolbox
from intake.alerts import Alert
from intake.show import say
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


async def investigate_incident(
    store: Store,
    incident: Incident,
    model: ChatModel,
    lookup: RunLookup,
    checkpointer: BaseCheckpointSaver[Any],
    log: Path,
    servers: ServerFactory = live_servers,
) -> Report:
    """Investigates and saves the report with every tool call that was made (FR-MCP5).

    After a crash, call it again with the same checkpointer and log: it continues after the last
    finished step, and the log still has the tool calls from before.
    """
    alert = await asyncio.to_thread(with_tasks, incident.alert, lookup)
    incident = Incident(incident.incident_id, alert)
    log.parent.mkdir(parents=True, exist_ok=True)
    with log.open("a", encoding="utf-8") as errlog:
        async with Toolbox(servers(errlog)) as tools:
            agent = Investigator(tools, model)
            step = await next_step(agent, incident.incident_id, checkpointer)
            say(f"{incident.incident_id}: " + (f"continues at {step}" if step else "investigating"))
            report = await investigate(
                agent, alert.for_agent(), incident.incident_id, checkpointer=checkpointer
            )
    calls = tool_calls(log.read_text(encoding="utf-8").splitlines())
    await asyncio.to_thread(store.save, incident, report, calls, datetime.now(UTC))
    log.unlink()
    return report
