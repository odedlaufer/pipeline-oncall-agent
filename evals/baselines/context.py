"""What a baseline sees: the alert, the error log and the recent run history, and nothing else.

Both come from the same replayed evidence the agent's tools read, cut to the same size.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from evals.replay.backends import ReplayLoki, ReplayOrchestrator
from evals.replay.world import World
from mcp_servers.logs.server import LAB_LABELS


@dataclass(frozen=True)
class Context:
    alert: dict[str, Any]
    error_log: str  # the errors of the failed tasks with the lines around them; may be empty
    run: dict[str, Any]
    history: list[dict[str, Any]]


def build(world: World) -> Context:
    run_id, dag_id = world.alert["run_id"], world.alert["dag_id"]
    loki = ReplayLoki(world.evidence, world.alert, LAB_LABELS, lambda: world.now)
    airflow = ReplayOrchestrator(world.evidence, None, dag_id)
    errors = loki.error_context(run_id, None, before=30, after=5, since=None)
    lines = [line for t in errors["tasks"] if t["error_lines"] for line in t["lines"]]
    return Context(
        alert=world.alert,
        error_log="\n".join(lines),
        run=airflow.get_run(dag_id, run_id),
        history=airflow.list_runs(dag_id, 10, None)["runs"],
    )
