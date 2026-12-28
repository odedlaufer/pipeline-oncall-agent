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
# How long a verified fix waits for a decision.
PATIENCE = timedelta(days=7)
APPLY_ATTEMPTS = 4
APPLY_RETRY = RetryPolicy(initial_interval=timedelta(seconds=10), maximum_attempts=APPLY_ATTEMPTS)


@workflow.defn
class InvestigateIncident:
    def __init__(self) -> None:
        self._decision: str | None = None

    @workflow.run
    async def run(self, incident_id: str) -> str:
        """Investigates, tries a fix, and applies it once a person has approved it."""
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
        if status != "reported":
            return status
        fix: str = await workflow.execute_activity(
            "try_fix",
            incident_id,
            result_type=str,
            start_to_close_timeout=timedelta(minutes=10),
            heartbeat_timeout=SILENCE,
            retry_policy=RETRY,
        )
        return await self._decided(incident_id) if fix == "verified" else status

    async def _decided(self, incident_id: str) -> str:
        """Waits for a person, then applies the fix. A refused approval can be given again."""
        while True:
            try:
                await workflow.wait_condition(lambda: self._decision is not None, timeout=PATIENCE)
            except TimeoutError:
                return "no decision"
            token, self._decision = self._decision, None
            if not token:
                return "rejected"
            outcome: str = await workflow.execute_activity(
                "apply_fix",
                args=[incident_id, token],
                result_type=str,
                start_to_close_timeout=timedelta(minutes=20),
                heartbeat_timeout=SILENCE,
                retry_policy=APPLY_RETRY,
            )
            if outcome not in ("refused", "failed"):
                return outcome

    @workflow.signal
    def decide(self, token: str) -> None:
        """A person's signed approval, or an empty text for no (intake/approve.py)."""
        self._decision = token
