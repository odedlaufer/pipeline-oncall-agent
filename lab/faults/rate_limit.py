"""External rate limit: the zone-reference API provider cuts the quota, so every call gets 429."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

from lab.faults.base import Category, Fault, GroundTruth, LabContext
from lab.lab_c.reference import MAX_ATTEMPTS


def api_config(ctx: LabContext) -> Path:
    return ctx.source_dir.parent / "api" / "config.json"


class ZoneApiQuotaCut(Fault):
    fault_id = "external_rate_limit_zone_api"
    category = Category.EXTERNAL_RATE_LIMIT

    def __init__(self, day: str, quota: str | int = 0) -> None:
        self.day = date.fromisoformat(day).isoformat()
        self.quota = int(quota)
        if self.quota < 0:
            raise ValueError("quota must be >= 0")

    def inject(self, ctx: LabContext) -> GroundTruth:
        path = api_config(ctx)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({"quota_per_minute": self.quota, "plan": "free"}) + "\n")
        return GroundTruth(
            fault_id=self.fault_id,
            category=self.category,
            location="external:zone-reference-api GET /v1/zones",
            root_cause=(
                f"The zone-reference API provider cut the quota to {self.quota} requests per "
                "minute (free plan), so every call returns HTTP 429 Too Many Requests"
            ),
            expected_fix=(
                "Restore the quota with the provider or wait for it to reset, then rerun the day; "
                "to stop a 429 blocking the pipeline, fall back to the last good zone lookup"
            ),
            fixable=False,
            symptom=(
                f"fetch_zone_reference fails after {MAX_ATTEMPTS} attempts with HTTP 429 "
                "Too Many Requests; ingest_landing and dbt_build are upstream_failed"
            ),
            details={"day": self.day, "quota_per_minute": self.quota},
        )

    def revert(self, ctx: LabContext) -> None:
        api_config(ctx).unlink(missing_ok=True)
