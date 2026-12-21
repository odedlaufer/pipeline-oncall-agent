from pathlib import Path

import duckdb
import pytest

from lab.faults.base import Category, LabContext
from lab.faults.schema_change import UpstreamColumnRename
from lab.lab_c.data import ingest, split_daily
from lab.lab_c.workspace import git, reset_workspace


def _ctx(tmp_path: Path) -> LabContext:
    source = tmp_path / "source"
    source.mkdir()
    src = source / "green_tripdata_2024-01.parquet"
    duckdb.execute(
        "COPY (SELECT 1 AS VendorID, "
        "TIMESTAMP '2024-01-01 00:30:00' + to_hours(i) AS lpep_pickup_datetime, "
        "100 + i AS PULocationID, "
        # Code columns as the TLC file stores them (doubles), so the data contract is exercised.
        "1.0 AS RatecodeID, 'N' AS store_and_fwd_flag, CAST(i % 2 + 1 AS DOUBLE) AS payment_type, "
        "1.0 AS trip_type FROM range(48) AS t(i)) "
        f"TO '{src}' (FORMAT parquet)"
    )
    ctx = LabContext(
        source_dir=source,
        landing_dir=tmp_path / "landing",
        warehouse=tmp_path / "wh.duckdb",
        workspace=tmp_path / "ws",
    )
    split_daily("2024-01", ctx.source_dir, ctx.landing_dir)
    return ctx


def _columns(ctx: LabContext, day: str) -> set[str]:
    rows = duckdb.execute(
        f"DESCRIBE SELECT * FROM read_parquet('{ctx.landing_dir}/delivery_date={day}/*.parquet', "
        "hive_partitioning = false)"
    ).fetchall()
    return {str(r[0]).lower() for r in rows}


def test_column_rename_breaks_ingest_and_revert_restores(tmp_path: Path) -> None:
    ctx = _ctx(tmp_path)
    assert ingest("2024-01-01", ctx.landing_dir, ctx.warehouse) == 24

    fault = UpstreamColumnRename(day="2024-01-02")
    truth = fault.inject(ctx)
    assert truth.category is Category.UPSTREAM_SCHEMA_CHANGE
    assert truth.fixable
    assert "pickup_location_id" in _columns(ctx, "2024-01-02")
    with pytest.raises(duckdb.BinderException):
        ingest("2024-01-02", ctx.landing_dir, ctx.warehouse)

    fault.revert(ctx)
    assert "pulocationid" in _columns(ctx, "2024-01-02")
    assert ingest("2024-01-02", ctx.landing_dir, ctx.warehouse) == 24


def test_column_rename_rejects_non_identifier() -> None:
    with pytest.raises(ValueError):
        UpstreamColumnRename(day="2024-01-02", column="x; drop table y")


def test_reset_workspace_creates_single_baseline_commit(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    sha = reset_workspace(ws)
    assert len(sha) == 40
    assert (ws / "dbt" / "dbt_project.yml").exists()
    assert (ws / "dags" / "lab_c_daily.py").exists()
    assert len(git(ws, "log", "--oneline").splitlines()) == 1


def test_column_rename_fails_on_raw_table_not_quarantine(tmp_path: Path) -> None:
    # the contract check must not change where a schema change shows up
    ctx = _ctx(tmp_path)
    ingest("2024-01-01", ctx.landing_dir, ctx.warehouse)
    UpstreamColumnRename(day="2024-01-02").inject(ctx)
    with pytest.raises(duckdb.BinderException, match='"green_trips" does not have a column'):
        ingest("2024-01-02", ctx.landing_dir, ctx.warehouse)
