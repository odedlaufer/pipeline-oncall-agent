"""Upstream schema change: the producer renames, drops or retypes a column in one day's delivery."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import duckdb

from lab.faults._landing import landing_location, rewrite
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


class UpstreamColumnDropped(Fault):
    """Ingest loads by column name and fills a missing column with NULL, so nothing fails until
    dbt's not_null test, exactly like a null spike (dq_null_spike)."""

    fault_id = "upstream_column_dropped"
    category = Category.UPSTREAM_SCHEMA_CHANGE
    level = "L2"

    def __init__(self, day: str) -> None:
        self.day = date.fromisoformat(day).isoformat()

    def inject(self, ctx: LabContext) -> GroundTruth:
        rewrite(
            ctx.landing_dir, self.day, lambda src: f"SELECT * EXCLUDE (PULocationID) FROM {src}"
        )
        return GroundTruth(
            fault_id=self.fault_id,
            category=self.category,
            location=landing_location(self.day),
            root_cause=(
                f"Producer dropped column PULocationID from the {self.day} delivery; ingestion "
                "loads by name, so the whole day has NULL pickup zones"
            ),
            expected_fix=(
                "Agree the column with the producer and reload the day; make ingestion fail when "
                "an expected column is missing"
            ),
            fixable=True,
            symptom=(
                "dbt_build fails: not_null test on stg_green_trips.pickup_zone_id for every row "
                "of the day; ingest_landing succeeds"
            ),
            details={"day": self.day, "column": "PULocationID"},
        )

    def revert(self, ctx: LabContext) -> None:
        data.restore_landing_day(self.day, source_dir=ctx.source_dir, landing_dir=ctx.landing_dir)


class UpstreamTypeChange(Fault):
    fault_id = "upstream_type_change"
    category = Category.UPSTREAM_SCHEMA_CHANGE

    def __init__(self, day: str, column: str = "PULocationID") -> None:
        if column not in ("PULocationID", "DOLocationID"):
            raise ValueError("column must be PULocationID or DOLocationID")
        self.day = date.fromisoformat(day).isoformat()
        self.column = column

    def inject(self, ctx: LabContext) -> GroundTruth:
        col = self.column
        code = f"'Z' || lpad(CAST({col} AS VARCHAR), 3, '0')"
        rewrite(
            ctx.landing_dir,
            self.day,
            lambda src: f"SELECT * REPLACE ({code} AS {col}) FROM {src}",
        )
        return GroundTruth(
            fault_id=self.fault_id,
            category=self.category,
            location=landing_location(self.day),
            root_cause=(
                f"Producer changed {col} from an integer to a text code such as 'Z074' in the "
                f"{self.day} delivery"
            ),
            expected_fix=(
                "Parse the new code at ingestion, or agree with the producer to send integers again"
            ),
            fixable=True,
            symptom="ingest_landing fails with a DuckDB conversion error: 'Z074' to INT32",
            details={"day": self.day, "column": col},
        )

    def revert(self, ctx: LabContext) -> None:
        data.restore_landing_day(self.day, source_dir=ctx.source_dir, landing_dir=ctx.landing_dir)
