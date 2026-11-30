"""Upstream schema change: the producer renames a column in one day's delivery."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import duckdb

from lab.faults.base import Category, Fault, GroundTruth, LabContext
from lab.lab_c import data


class UpstreamColumnRename(Fault):
    fault_id = "upstream_column_rename"
    category = Category.UPSTREAM_SCHEMA_CHANGE

    def __init__(
        self, day: str, column: str = "PULocationID", new_name: str = "pickup_location_id"
    ) -> None:
        if not (column.isidentifier() and new_name.isidentifier()):
            raise ValueError("column names must be plain identifiers")
        self.day = date.fromisoformat(day).isoformat()
        self.column = column
        self.new_name = new_name

    def _partition(self, ctx: LabContext) -> Path:
        return ctx.landing_dir / f"delivery_date={self.day}"

    def inject(self, ctx: LabContext) -> GroundTruth:
        files = sorted(self._partition(ctx).glob("*.parquet"))
        if not files:
            raise FileNotFoundError(f"no landing file for {self.day}")
        for path in files:
            tmp = path.with_suffix(".tmp")
            with duckdb.connect() as con:
                con.execute(
                    f"COPY (SELECT * RENAME ({self.column} AS {self.new_name}) "
                    f"FROM read_parquet({data._lit(path)})) "
                    f"TO {data._lit(tmp)} (FORMAT parquet)"
                )
            tmp.replace(path)
        return GroundTruth(
            fault_id=self.fault_id,
            category=self.category,
            location=f"source:raw.green_trips (landing delivery_date={self.day})",
            root_cause=(
                f"Producer renamed column {self.column} to {self.new_name} "
                f"in the {self.day} delivery"
            ),
            expected_fix=(
                f"Map {self.new_name} back to {self.column} at ingestion, or agree the rename "
                "with the producer and update the raw schema and staging model"
            ),
            fixable=True,
            symptom="ingest_landing fails with a DuckDB binder error: unknown column",
            details={"day": self.day, "column": self.column, "new_name": self.new_name},
        )

    def revert(self, ctx: LabContext) -> None:
        data.restore_landing_day(self.day, source_dir=ctx.source_dir, landing_dir=ctx.landing_dir)
