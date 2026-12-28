"""What the incident workflow does in the world: investigate, or record that it could not."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from temporalio import activity

from agent.graph import ChatModel
from intake.investigate import RunLookup, ServerFactory, investigate_incident, live_servers
from intake.show import outcome, say
from intake.store import Store

BEAT_S = 10


@contextlib.asynccontextmanager
async def _alive() -> AsyncIterator[None]:
    """Tells Temporal every few seconds that this process still works on it."""

    async def beat() -> None:
        while True:
            activity.heartbeat()
            await asyncio.sleep(BEAT_S)

    task = asyncio.create_task(beat())
    try:
        yield
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


@dataclass
class Activities:
    store: Store
    model: ChatModel
    lookup: RunLookup
    logs: Path  # where the MCP servers of an unfinished investigation log
    servers: ServerFactory = live_servers

    @activity.defn(name="investigate")
    async def investigate(self, incident_id: str) -> str:
        """Runs the investigation, or continues it after the last step that was finished."""
        incident = await asyncio.to_thread(self.store.start, incident_id, datetime.now(UTC))
        if incident is None:  # saved by an attempt that died before it could say so
            return await asyncio.to_thread(self.store.status, incident_id)
        async with _alive(), AsyncPostgresSaver.from_conn_string(self.store.dsn) as saver:
            report = await investigate_incident(
                self.store,
                incident,
                self.model,
                self.lookup,
                saver,
                self.logs / f"{incident_id}.log",
                self.servers,
            )
        say(f"{incident_id}: {outcome(report)} (make incident ID={incident_id})")
        return await asyncio.to_thread(self.store.status, incident_id)

    @activity.defn(name="give_up")
    async def give_up(self, incident_id: str, problem: str) -> str:
        await asyncio.to_thread(self.store.fail, incident_id, problem, datetime.now(UTC))
        say(f"{incident_id}: the investigation failed: {problem}"[:300])
        return "failed"
