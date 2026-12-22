"""Data quality drift: the producer sends duplicate rows or a spike of nulls."""

from __future__ import annotations

from datetime import date

from lab.faults._landing import every_nth, landing_location, rewrite
from lab.faults.base import Category, Fault, GroundTruth, LabContext
from lab.lab_c import data


class DuplicateRows(Fault):
    fault_id = "dq_duplicate_rows"
    category = Category.DATA_QUALITY_DRIFT
    level = "L2"  # duplicates in the landing data surface as a unique test failure in dbt

    def __init__(self, day: str, fraction: str | float = 0.05) -> None:
        self.day = date.fromisoformat(day).isoformat()
        self.fraction = float(fraction)
        self.nth = every_nth(self.fraction)

    def inject(self, ctx: LabContext) -> GroundTruth:
        n = self.nth
        rewrite(
            ctx.landing_dir,
            self.day,
            lambda src: (
                f"SELECT * FROM {src} UNION ALL SELECT * EXCLUDE (__rn) FROM "
                f"(SELECT *, row_number() OVER () AS __rn FROM {src}) WHERE __rn % {n} = 0"
            ),
        )
        return GroundTruth(
            fault_id=self.fault_id,
            category=self.category,
            location=landing_location(self.day),
            root_cause=(
                f"Producer re-sent about {self.fraction:.0%} of the trips in the {self.day} "
                "delivery as exact duplicate rows"
            ),
            expected_fix=(
                "Deduplicate on the trip key in ingestion or staging and ask the producer "
                "to stop the resend"
            ),
            fixable=True,
            symptom="dbt_build fails: unique test on stg_green_trips.trip_id",
            details={"day": self.day, "fraction": self.fraction},
        )

    def revert(self, ctx: LabContext) -> None:
        data.restore_landing_day(self.day, source_dir=ctx.source_dir, landing_dir=ctx.landing_dir)


class NullSpike(Fault):
    fault_id = "dq_null_spike"
    category = Category.DATA_QUALITY_DRIFT
    level = "L2"  # nulls in the landing data surface as a not_null test failure in dbt

    def __init__(self, day: str, fraction: str | float = 0.05) -> None:
        self.day = date.fromisoformat(day).isoformat()
        self.fraction = float(fraction)
        self.nth = every_nth(self.fraction)

    def inject(self, ctx: LabContext) -> GroundTruth:
        n = self.nth
        rewrite(
            ctx.landing_dir,
            self.day,
            lambda src: (
                "SELECT * EXCLUDE (__rn) REPLACE "
                f"(CASE WHEN __rn % {n} = 0 THEN NULL ELSE PULocationID END AS PULocationID) "
                f"FROM (SELECT *, row_number() OVER () AS __rn FROM {src})"
            ),
        )
        return GroundTruth(
            fault_id=self.fault_id,
            category=self.category,
            location=landing_location(self.day),
            root_cause=(
                f"Producer sent PULocationID as NULL for about {self.fraction:.0%} of the trips "
                f"in the {self.day} delivery"
            ),
            expected_fix=(
                "Quarantine rows without a pickup zone and raise the issue with the producer"
            ),
            fixable=True,
            symptom="dbt_build fails: not_null test on stg_green_trips.pickup_zone_id",
            details={"day": self.day, "fraction": self.fraction},
        )

    def revert(self, ctx: LabContext) -> None:
        data.restore_landing_day(self.day, source_dir=ctx.source_dir, landing_dir=ctx.landing_dir)
