"""Faults whose error looks like another cause, run through the real ingest and dbt build."""

import json
import os
import subprocess
import sys
from pathlib import Path

import duckdb
import pytest

from lab.faults.base import Category, Fault, LabContext
from lab.faults.code_regression import TripIdSimplified, ZoneIdNarrowed
from lab.faults.dq import DuplicateRows, NullSpike
from lab.faults.missing import TruncatedDelivery
from lab.faults.schema_change import UpstreamColumnDropped, UpstreamTypeChange
from lab.lab_c.data import ingest, split_daily
from lab.lab_c.workspace import git, reset_workspace
from lab.scenarios.runner import _landing_schema

DAY, BEFORE = "2024-01-02", "2024-01-01"
NOT_NULL = "not_null_stg_green_trips_pickup_zone_id"
UNIQUE = "unique_stg_green_trips_trip_id"
STAGING = "dbt/models/staging/stg_green_trips.sql"


@pytest.fixture
def lab(tmp_path: Path) -> LabContext:
    """Two days of trips over zones 1 to 260, several per route and day; the first is loaded."""
    source = tmp_path / "source"
    source.mkdir()
    duckdb.execute(
        "COPY (SELECT CAST(i % 2 + 1 AS INTEGER) AS VendorID, "
        "TIMESTAMP '2024-01-01 00:05:00' + to_minutes(CAST(4 * i AS INTEGER)) "
        "AS lpep_pickup_datetime, "
        "TIMESTAMP '2024-01-01 00:15:00' + to_minutes(CAST(4 * i AS INTEGER)) "
        "AS lpep_dropoff_datetime, "
        "'N' AS store_and_fwd_flag, 1 AS RatecodeID, "
        "CAST((i % 20) * 13 + 1 AS INTEGER) AS PULocationID, "
        "CAST((i % 10) * 26 + 1 AS INTEGER) AS DOLocationID, 1 AS passenger_count, "
        "2.5 AS trip_distance, 10.0 AS fare_amount, 1.0 AS tip_amount, 12.5 AS total_amount, "
        "1 AS payment_type, 1 AS trip_type FROM range(700) t(i)) "
        f"TO '{source / 'green_tripdata_2024-01.parquet'}' (FORMAT parquet)"
    )
    ctx = LabContext(source, tmp_path / "landing", tmp_path / "wh.duckdb", tmp_path / "ws")
    split_daily("2024-01", ctx.source_dir, ctx.landing_dir)
    reset_workspace(ctx.workspace)
    ingest(BEFORE, ctx.landing_dir, ctx.warehouse)
    with duckdb.connect(str(ctx.warehouse)) as con:
        con.execute(
            "CREATE TABLE raw.taxi_zones AS SELECT i AS LocationID, 'Queens' AS Borough, "
            "'Zone ' || i AS Zone, 'Boro Zone' AS service_zone FROM range(1, 266) t(i)"
        )
    return ctx


def _failing_tests(ctx: LabContext, target: Path) -> dict[str, int]:
    """dbt tests that fail after the real build, with their failing rows."""
    env = {
        **os.environ,
        "LAB_C_WAREHOUSE": str(ctx.warehouse),
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    }
    command = [str(Path(sys.executable).with_name("dbt")), "build", "--profiles-dir", "."]
    subprocess.run(  # noqa: S603 - the project's dbt, fixed arguments
        [*command, "--target-path", str(target), "--log-path", str(target)],
        cwd=ctx.workspace / "dbt",
        env=env,
        capture_output=True,
        check=False,
    )
    results = json.loads((target / "run_results.json").read_text())["results"]
    return {r["unique_id"].split(".")[2]: r["failures"] for r in results if r["status"] == "fail"}


@pytest.mark.parametrize(
    ("disguised", "twin", "test"),
    [
        (ZoneIdNarrowed(DAY), NullSpike(DAY), NOT_NULL),
        (UpstreamColumnDropped(DAY), NullSpike(DAY), NOT_NULL),
        (TripIdSimplified(DAY), DuplicateRows(DAY), UNIQUE),
    ],
    ids=["zone_id_tinyint", "column_dropped", "trip_id_hash"],
)
def test_fails_the_same_dbt_test_as_bad_data(
    lab: LabContext, tmp_path: Path, disguised: Fault, twin: Fault, test: str
) -> None:
    for i, fault in enumerate((twin, disguised)):
        truth = fault.inject(lab)
        ingest(DAY, lab.landing_dir, lab.warehouse)
        failing = _failing_tests(lab, tmp_path / f"target{i}")
        assert list(failing) == [test] and failing[test] > 0, fault.fault_id
        assert (truth.category == Category.DATA_QUALITY_DRIFT) is (fault is twin)
        fault.revert(lab)
    ingest(DAY, lab.landing_dir, lab.warehouse)
    assert _failing_tests(lab, tmp_path / "reverted") == {}


@pytest.mark.parametrize("fault", [ZoneIdNarrowed(DAY), TripIdSimplified(DAY)])
def test_code_faults_are_one_commit_and_leave_the_data_alone(lab: LabContext, fault: Fault) -> None:
    truth = fault.inject(lab)
    sha = git(lab.workspace, "rev-parse", "HEAD")
    assert truth.location == f"{STAGING}@{sha[:8]}"
    assert git(lab.workspace, "show", "--format=", "--name-only", "HEAD") == STAGING
    ingest(DAY, lab.landing_dir, lab.warehouse)
    with duckdb.connect(str(lab.warehouse), read_only=True) as con:
        nulls, extra = con.execute(
            "SELECT count(*) - count(PULocationID), "
            "count(*) - count(DISTINCT lpep_pickup_datetime) FROM raw.green_trips"
        ).fetchall()[0]
    assert (nulls, extra) == (0, 0)  # what tells it apart from bad source data


@pytest.mark.parametrize("column", ["PULocationID", "DOLocationID"])
def test_type_change_fails_ingest_with_a_conversion_error(lab: LabContext, column: str) -> None:
    fault = UpstreamTypeChange(DAY, column)
    assert fault.inject(lab).category == Category.UPSTREAM_SCHEMA_CHANGE
    with pytest.raises(duckdb.ConversionException, match="Could not convert string 'Z"):
        ingest(DAY, lab.landing_dir, lab.warehouse)
    types = {c["column"]: c["type"] for c in _landing_schema(lab.landing_dir, DAY)}
    assert types[column] == "VARCHAR"
    fault.revert(lab)
    assert ingest(DAY, lab.landing_dir, lab.warehouse) > 0


def test_type_change_refuses_other_columns() -> None:
    with pytest.raises(ValueError, match="PULocationID or DOLocationID"):
        UpstreamTypeChange(DAY, "x; drop table y")


def test_truncated_delivery_is_recorded_as_evidence(lab: LabContext) -> None:
    fault = TruncatedDelivery(DAY)
    truth = fault.inject(lab)
    assert truth.category == Category.LATE_OR_MISSING_DATA and not truth.fixable
    assert truth.details["bytes_delivered"] * 2 <= truth.details["bytes_expected"]
    with pytest.raises(duckdb.InvalidInputException, match="No magic bytes"):
        ingest(DAY, lab.landing_dir, lab.warehouse)
    (recorded,) = _landing_schema(lab.landing_dir, DAY)  # collecting evidence must not crash
    assert "No magic bytes" in recorded["error"]
    fault.revert(lab)
    assert ingest(DAY, lab.landing_dir, lab.warehouse) > 0
