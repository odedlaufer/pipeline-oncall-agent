"""Resource exhaustion: an ops change caps the dbt task's memory below what it needs."""

from __future__ import annotations

from datetime import date

from lab.faults.base import Category, Fault, GroundTruth, LabContext
from lab.lab_c.workspace import commit, revert_commit

PLATFORM = ("Platform Ops", "platform-ops@lab-c.example")
DAG_FILE = "dags/lab_c_daily.py"


class MemoryCap(Fault):
    fault_id = "resource_memory_cap"
    category = Category.RESOURCE_EXHAUSTION
    level = "L2"  # a DAG commit shows up as dbt running out of memory, like data growth would

    def __init__(self, day: str, limit_kb: str | int = 600000) -> None:
        self.day = date.fromisoformat(day).isoformat()
        self.limit_kb = int(limit_kb)
        self.sha = ""

    def inject(self, ctx: LabContext) -> GroundTruth:
        path = ctx.workspace / DAG_FILE
        text = path.read_text()
        anchor = 'f"cd {DBT_DIR} && '
        if anchor not in text:
            raise ValueError(f"{DAG_FILE} has no dbt_build command anchor")
        path.write_text(
            text.replace(anchor, f'f"ulimit -v {self.limit_kb} && cd {{DBT_DIR}} && ', 1)
        )
        mb = self.limit_kb // 1000
        self.sha = commit(
            ctx.workspace, f"ops: cap dbt task memory at {mb} MB on the shared worker", PLATFORM
        )
        return GroundTruth(
            fault_id=self.fault_id,
            category=self.category,
            location=f"{DAG_FILE}@{self.sha[:8]}",
            root_cause=(
                f"Commit {self.sha[:8]} by {PLATFORM[0]} capped the dbt_build task's address space "
                f"at {mb} MB (ulimit -v), below what dbt and DuckDB need"
            ),
            expected_fix="Remove the cap or raise it to a measured limit, then rerun the day",
            fixable=True,
            symptom="dbt_build fails: can't start new thread / Out of Memory Error under the cap",
            details={"day": self.day, "commit": self.sha, "limit_kb": self.limit_kb},
        )

    def dag_marker(self) -> str | None:
        return f"ulimit -v {self.limit_kb}"

    def revert(self, ctx: LabContext) -> None:
        if self.sha:
            revert_commit(ctx.workspace, self.sha)
