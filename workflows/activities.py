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

from actions.approval import NotApproved, check_switch, key, verify
from actions.undo import UndoError, undo
from agent.graph import ChatModel
from agent.schemas import Finding
from intake.investigate import RunLookup, ServerFactory, investigate_incident, live_servers
from intake.show import outcome, say
from intake.store import Store
from mcp_servers.orchestrator.adapters import OrchestratorError
from sandbox.fix import Fix, culprit, failed_tasks, propose
from sandbox.runner import Execute, Job, Pipeline, SandboxError, docker
from workflows.incident import APPLY_ATTEMPTS

BEAT_S = 10
# (pipeline, run id, whether the DAG file changed) -> the state the run ends in
Rerun = Callable[[str, str, bool], str]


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
    rerun: Rerun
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
        if fix.status == "verified":
            say(f"{incident_id}: waiting for your decision (make approve)")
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

    @activity.defn(name="apply_fix")
    async def apply_fix(self, incident_id: str, token: str) -> str:
        """Undoes the approved commit and reruns the failed run. Without a valid approval, or with
        changes switched off, nothing happens (SAFE-3, SAFE-9)."""
        async with _alive():
            status, detail, commit = await asyncio.to_thread(self._apply, incident_id, token)
        now = datetime.now(UTC)
        await asyncio.to_thread(self.store.save_outcome, incident_id, status, detail, commit, now)
        say(f"{incident_id}: {status}: {detail}")
        return status

    def _apply(self, incident_id: str, token: str) -> tuple[str, str, str | None]:
        commit = None
        try:
            check_switch()
            approval = verify(token, incident_id, datetime.now(UTC), key())
            alert, fix = self.store.alert(incident_id), self.store.fix(incident_id)
            say(f"{incident_id}: approved by {approval.approver}, undoing {approval.commit[:10]}")
            commit = undo(self.pipeline.workspace, approval)
            in_dag = "b/dags/" in ((fix.patch if fix else None) or "")
            state = self.rerun(alert.pipeline, alert.run_id, in_dag)
        except NotApproved as e:
            return "refused", str(e), commit
        except UndoError as e:
            return "failed", str(e), commit
        except OrchestratorError as e:
            if activity.info().attempt < APPLY_ATTEMPTS:
                raise  # Airflow may be back soon; the commit is not made twice
            return "failed", f"the commit is undone, but the rerun is not: {e}", commit
        if state == "success":
            return "healed", f"{alert.run_id} succeeded with the commit undone", commit
        return "still_failing", f"{alert.run_id} failed again with the commit undone", commit

    @activity.defn(name="give_up")
    async def give_up(self, incident_id: str, problem: str) -> str:
        await asyncio.to_thread(self.store.fail, incident_id, problem, datetime.now(UTC))
        say(f"{incident_id}: the investigation failed: {problem}"[:300])
        return "failed"
