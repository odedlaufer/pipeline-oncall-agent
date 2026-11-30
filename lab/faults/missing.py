"""Late or missing data: the day's delivery never arrives."""

from __future__ import annotations

import shutil
from datetime import date

from lab.faults._landing import landing_location, partition, partition_files
from lab.faults.base import Category, Fault, GroundTruth, LabContext
from lab.lab_c import data


class MissingDelivery(Fault):
    fault_id = "missing_delivery"
    category = Category.LATE_OR_MISSING_DATA

    def __init__(self, day: str) -> None:
        self.day = date.fromisoformat(day).isoformat()

    def inject(self, ctx: LabContext) -> GroundTruth:
        partition_files(ctx.landing_dir, self.day)
        shutil.rmtree(partition(ctx.landing_dir, self.day))
        return GroundTruth(
            fault_id=self.fault_id,
            category=self.category,
            location=landing_location(self.day),
            root_cause=f"The producer did not deliver the file for {self.day}",
            expected_fix="Request redelivery from the producer, then rerun the day",
            fixable=False,
            symptom="ingest_landing fails: no landing file for the day",
            details={"day": self.day},
        )

    def revert(self, ctx: LabContext) -> None:
        data.restore_landing_day(self.day, source_dir=ctx.source_dir, landing_dir=ctx.landing_dir)
