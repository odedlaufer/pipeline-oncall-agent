"""Orchestration misconfiguration: a task is routed to a pool that does not exist."""

from __future__ import annotations

from datetime import date

from lab.faults.base import Category, Fault, GroundTruth, LabContext
from lab.lab_c.workspace import commit, revert_commit

DANA = ("Dana Levi", "dana.levi@lab-c.example")
DAG_FILE = "dags/lab_c_daily.py"


class MissingPool(Fault):
    fault_id = "orchestration_missing_pool"
    category = Category.ORCHESTRATION_MISCONFIG
    level = "L2"  # a DAG commit shows up as a run timeout with dbt_build never started

    def __init__(self, day: str, pool: str = "dbt_heavy") -> None:
        if not pool.isidentifier():
            raise ValueError("pool must be a plain identifier")
        self.day = date.fromisoformat(day).isoformat()
        self.pool = pool
        self.sha = ""

    def inject(self, ctx: LabContext) -> GroundTruth:
        path = ctx.workspace / DAG_FILE
        text = path.read_text()
        anchor = '        task_id="dbt_build",\n'
        if anchor not in text:
            raise ValueError(f"{DAG_FILE} has no dbt_build task anchor")
        path.write_text(text.replace(anchor, anchor + f'        pool="{self.pool}",\n', 1))
        self.sha = commit(ctx.workspace, f"perf: route dbt_build to the {self.pool} pool", DANA)
        return GroundTruth(
            fault_id=self.fault_id,
            category=self.category,
            location=f"{DAG_FILE}@{self.sha[:8]}",
            root_cause=(
                f"Commit {self.sha[:8]} by {DANA[0]} assigned dbt_build to pool '{self.pool}', "
                "which does not exist, so the scheduler never queues the task"
            ),
            expected_fix=f"Create the '{self.pool}' pool or remove the pool argument",
            fixable=True,
            symptom=(
                "run fails on dagrun_timeout with dbt_build never started; scheduler warns about "
                "a non-existent pool"
            ),
            details={"day": self.day, "commit": self.sha, "pool": self.pool},
        )

    def dag_marker(self) -> str | None:
        return self.pool

    def revert(self, ctx: LabContext) -> None:
        if self.sha:
            revert_commit(ctx.workspace, self.sha)
