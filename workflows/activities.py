"""What the incident workflow does in the world: investigate, try a fix, or give up."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Callable, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path

from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from temporalio import activity

from agent.graph import ChatModel
from agent.schemas import Finding
from intake.investigate import RunLookup, ServerFactory, investigate_incident, live_servers
from intake.show import outcome, say
from intake.store import Store
from sandbox.fix import Fix, culprit, failed_tasks, propose
from sandbox.runner import Execute, Job, Pipeline, SandboxError, docker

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
    pipeline: Pipeline
    pools: Callable[[], Sequence[str]]
    servers: ServerFactory = live_servers
    execute: Execute = docker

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

    @activity.defn(name="try_fix")
    async def try_fix(self, incident_id: str) -> str:
        """Proves in the sandbox that undoing the blamed commit helps, and saves the result."""
        report = await asyncio.to_thread(self.store.report, incident_id)
        if report is None:
            raise LookupError(f"no report for {incident_id}")
        if culprit(report.finding):
            say(f"{incident_id}: trying the fix in the sandbox")
        async with _alive():
            fix = await asyncio.to_thread(self._fix, incident_id, report.finding)
        await asyncio.to_thread(self.store.save_fix, incident_id, fix, datetime.now(UTC))
        if fix.status != "no_code_fix":
            say(f"{incident_id}: fix {fix.status}: {fix.reason}")
        return fix.status

    def _fix(self, incident_id: str, finding: Finding) -> Fix:
        alert = self.store.alert(incident_id)
        job = Job(
            alert.pipeline,
            failed_tasks(alert.failed_tasks, alert.skipped_tasks),
            f"{alert.logical_date:%Y-%m-%d}",
            alert.run_id,
        )
        try:
            if culprit(finding):
                job = replace(job, pools=self.pools())
            return propose(finding, self.pipeline, job, self.logs.parent / "sandbox", self.execute)
        except SandboxError as e:
            return Fix("not_tried", str(e), culprit(finding))

    @activity.defn(name="give_up")
    async def give_up(self, incident_id: str, problem: str) -> str:
        await asyncio.to_thread(self.store.fail, incident_id, problem, datetime.now(UTC))
        say(f"{incident_id}: the investigation failed: {problem}"[:300])
        return "failed"
