"""Code regressions: merged changes to the staging model.

The rename breaks its consumers with a clear error. The other two fail a dbt test exactly as bad
source data would (dq_null_spike, dq_duplicate_rows): only the commit and the raw data tell them
apart.
"""

from __future__ import annotations

from abc import abstractmethod
from datetime import date
from typing import ClassVar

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


class _StagingEdit(Fault):
    """A commit that replaces one expression of the staging model."""

    category = Category.CODE_REGRESSION
    level = "L2"  # a staging commit fails a test the way bad source data does
    old: ClassVar[str]
    new: ClassVar[str]
    message: ClassVar[str]

    def __init__(self, day: str) -> None:
        self.day = date.fromisoformat(day).isoformat()
        self.sha = ""

    @abstractmethod
    def truth(self) -> GroundTruth: ...

    def inject(self, ctx: LabContext) -> GroundTruth:
        path = ctx.workspace / STAGING_FILE
        text = path.read_text()
        if self.old not in text:
            raise ValueError(f"{STAGING_FILE} does not contain {self.old!r}")
        path.write_text(text.replace(self.old, self.new, 1))
        self.sha = commit(ctx.workspace, self.message, DANA)
        return self.truth()

    def revert(self, ctx: LabContext) -> None:
        if self.sha:
            revert_commit(ctx.workspace, self.sha)


class ZoneIdNarrowed(_StagingEdit):
    fault_id = "code_regression_zone_id_tinyint"
    old = "cast(pulocationid as integer) as pickup_zone_id,"
    new = "try_cast(pulocationid as tinyint) as pickup_zone_id,"
    message = "perf(staging): store pickup zone ids as tinyint"

    def truth(self) -> GroundTruth:
        return GroundTruth(
            fault_id=self.fault_id,
            category=self.category,
            location=f"{STAGING_FILE}@{self.sha[:8]}",
            root_cause=(
                f"Commit {self.sha[:8]} by {DANA[0]} casts pickup_zone_id to tinyint with "
                "try_cast, so every zone id above 127 silently becomes NULL"
            ),
            expected_fix="Cast pickup_zone_id to integer again and rebuild",
            fixable=True,
            symptom=(
                "dbt_build fails: not_null test on stg_green_trips.pickup_zone_id, on every "
                "delivery day, while raw.green_trips has no nulls"
            ),
            details={"day": self.day, "commit": self.sha, "file": STAGING_FILE},
        )


class TripIdSimplified(_StagingEdit):
    fault_id = "code_regression_trip_id_hash"
    old = """md5(concat_ws('|', vendorid, lpep_pickup_datetime, lpep_dropoff_datetime,
                  pulocationid, dolocationid, total_amount)) as trip_id,"""
    new = """md5(concat_ws('|', vendorid, cast(lpep_pickup_datetime as date),
                  pulocationid, dolocationid)) as trip_id,"""
    message = "refactor(staging): simplify the trip_id key"

    def truth(self) -> GroundTruth:
        return GroundTruth(
            fault_id=self.fault_id,
            category=self.category,
            location=f"{STAGING_FILE}@{self.sha[:8]}",
            root_cause=(
                f"Commit {self.sha[:8]} by {DANA[0]} builds trip_id from vendor, pickup date and "
                "zones only, so different trips on the same route and day share an id"
            ),
            expected_fix=(
                "Restore the pickup and dropoff times and the amount in the trip_id hash"
            ),
            fixable=True,
            symptom=(
                "dbt_build fails: unique test on stg_green_trips.trip_id, on every delivery day, "
                "while raw.green_trips has no duplicate rows"
            ),
            details={"day": self.day, "commit": self.sha, "file": STAGING_FILE},
        )
