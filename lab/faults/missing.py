"""Late or missing data: the day's delivery never arrives, or arrives half written."""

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


class TruncatedDelivery(Fault):
    """The upload stopped halfway: the file exists but is not valid Parquet."""

    fault_id = "truncated_delivery"
    category = Category.LATE_OR_MISSING_DATA
    level = "L2"  # the error is about the file format; the cause is an incomplete delivery

    def __init__(self, day: str) -> None:
        self.day = date.fromisoformat(day).isoformat()

    def inject(self, ctx: LabContext) -> GroundTruth:
        (path, *_) = partition_files(ctx.landing_dir, self.day)
        content = path.read_bytes()
        path.write_bytes(content[: len(content) // 2])
        return GroundTruth(
            fault_id=self.fault_id,
            category=self.category,
            location=landing_location(self.day),
            root_cause=(
                f"The producer's upload for {self.day} stopped halfway: the landing file is there "
                "but its second half, with the Parquet footer, never arrived"
            ),
            expected_fix="Request redelivery from the producer, then rerun the day",
            fixable=False,
            symptom="ingest_landing fails: the landing file is not valid Parquet",
            details={
                "day": self.day,
                "bytes_expected": len(content),
                "bytes_delivered": len(content) // 2,
            },
        )

    def revert(self, ctx: LabContext) -> None:
        data.restore_landing_day(self.day, source_dir=ctx.source_dir, landing_dir=ctx.landing_dir)
