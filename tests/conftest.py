from pathlib import Path

import duckdb
import pytest

from lab.faults.base import LabContext
from lab.lab_c.data import split_daily


@pytest.fixture
def lab_ctx(tmp_path: Path) -> LabContext:
    """Tiny two-day month (24 trips per day) split into landing partitions."""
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
