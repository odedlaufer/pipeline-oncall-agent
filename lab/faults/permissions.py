"""Credentials and permissions: read access to a day's delivery is revoked."""

from __future__ import annotations

from datetime import date

from lab.faults._landing import partition, partition_files
from lab.faults.base import Category, Fault, GroundTruth, LabContext


class LandingPermissionRevoked(Fault):
    fault_id = "landing_permission_revoked"
    category = Category.CREDENTIALS_PERMISSIONS

    def __init__(self, day: str) -> None:
        self.day = date.fromisoformat(day).isoformat()

    def inject(self, ctx: LabContext) -> GroundTruth:
        for path in partition_files(ctx.landing_dir, self.day):
            path.chmod(0o000)
        return GroundTruth(
            fault_id=self.fault_id,
            category=self.category,
            location=f"source:landing delivery_date={self.day} (file permissions)",
            root_cause=(
                f"Read permission on the {self.day} delivery was revoked for the pipeline's "
                "service account"
            ),
            expected_fix="Restore read access for the pipeline user, then rerun the day",
            fixable=False,
            symptom="ingest_landing fails: permission denied reading the landing file",
            details={"day": self.day},
        )

    def revert(self, ctx: LabContext) -> None:
        for path in partition(ctx.landing_dir, self.day).glob("*.parquet"):
            path.chmod(0o644)
