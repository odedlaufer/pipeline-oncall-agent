"""The workflow of one incident (FR-IN3). Its id is the incident id, so an incident has one.

Only Temporal is imported here: workflow code is replayed after a crash and has to do the same
every time, so all that touches the world is in the activities (workflows/activities.py).
"""

from __future__ import annotations

from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError

TASK_QUEUE = "oncall"
# Logs reach Loki some seconds after a run ends. Looking earlier finds nothing.
SETTLE = timedelta(seconds=30)
# An investigation takes at most 10 minutes of work (SAFE-6); the rest is room for slow starts.
MAX_ATTEMPT = timedelta(minutes=20)
# Without a sign of life for this long, the process is taken for dead and another attempt starts.
SILENCE = timedelta(seconds=45)
RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=5),
    maximum_interval=timedelta(minutes=2),
    maximum_attempts=8,
)


@workflow.defn
class InvestigateIncident:
    @workflow.run
    async def run(self, incident_id: str) -> str:
        """Investigates, then tries a fix for what was found. Returns the incident's status."""
        await workflow.sleep(SETTLE)
        try:
            status: str = await workflow.execute_activity(
                "investigate",
                incident_id,
                result_type=str,
                start_to_close_timeout=MAX_ATTEMPT,
                heartbeat_timeout=SILENCE,
                retry_policy=RETRY,
            )
        except ActivityError as e:
            status = await workflow.execute_activity(
                "give_up",
                args=[incident_id, str(e.cause or e)],
                result_type=str,
                start_to_close_timeout=timedelta(minutes=1),
            )
        if status == "reported":
            await workflow.execute_activity(
                "try_fix",
                incident_id,
                result_type=str,
                start_to_close_timeout=timedelta(minutes=10),
                heartbeat_timeout=SILENCE,
                retry_policy=RETRY,
            )
        return status
