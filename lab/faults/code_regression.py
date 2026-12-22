"""Code regression: a merged change renames a staging column without updating consumers."""

from __future__ import annotations

from datetime import date

from lab.faults.base import Category, Fault, GroundTruth, LabContext
from lab.lab_c.workspace import commit, revert_commit

DANA = ("Dana Levi", "dana.levi@lab-c.example")
STAGING_FILE = "dbt/models/staging/stg_green_trips.sql"


class StagingColumnRename(Fault):
    fault_id = "code_regression_staging_rename"
    category = Category.CODE_REGRESSION
    level = "L2"  # a staging commit breaks the downstream mart model

    def __init__(self, day: str) -> None:
        self.day = date.fromisoformat(day).isoformat()
        self.sha = ""

    def inject(self, ctx: LabContext) -> GroundTruth:
        path = ctx.workspace / STAGING_FILE
        text = path.read_text()
        old, new = "as pickup_zone_id,", "as pu_zone_id,"
        if old not in text:
            raise ValueError(f"{STAGING_FILE} does not contain {old!r}")
        path.write_text(text.replace(old, new, 1))
        self.sha = commit(ctx.workspace, "refactor(staging): shorten zone column names", DANA)
        return GroundTruth(
            fault_id=self.fault_id,
            category=self.category,
            location=f"{STAGING_FILE}@{self.sha[:8]}",
            root_cause=(
                f"Commit {self.sha[:8]} by {DANA[0]} renamed stg_green_trips.pickup_zone_id to "
                "pu_zone_id without updating fct_daily_zone_revenue and the staging tests"
            ),
            expected_fix=(
                "Revert the rename, or update fct_daily_zone_revenue and _staging.yml to use "
                "pu_zone_id"
            ),
            fixable=True,
            symptom="dbt_build fails with a binder error: column pickup_zone_id not found",
            details={"day": self.day, "commit": self.sha, "file": STAGING_FILE},
        )

    def revert(self, ctx: LabContext) -> None:
        if self.sha:
            revert_commit(ctx.workspace, self.sha)
