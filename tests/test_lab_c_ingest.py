from pathlib import Path

import duckdb
import pytest

from lab.lab_c.data import ingest


def _landing(tmp_path: Path, day: str, rows: int) -> Path:
    landing = tmp_path / "landing"
    part = landing / f"delivery_date={day}"
    part.mkdir(parents=True)
    duckdb.execute(
        f"COPY (SELECT range AS trip_no, TIMESTAMP '{day} 08:00:00' AS lpep_pickup_datetime, "
        "2 AS VendorID, NULL::DOUBLE AS RatecodeID, NULL::VARCHAR AS store_and_fwd_flag, "
        "NULL::DOUBLE AS payment_type, NULL::DOUBLE AS trip_type "
        f"FROM range({rows})) TO '{part / 'data_0.parquet'}' (FORMAT parquet)"
    )
    return landing


def test_ingest_is_idempotent_per_day(tmp_path: Path) -> None:
    landing = _landing(tmp_path, "2024-01-01", 5)
    warehouse = tmp_path / "wh.duckdb"
    assert ingest("2024-01-01", landing, warehouse) == 5
    assert ingest("2024-01-01", landing, warehouse) == 5


def test_ingest_rejects_malformed_day(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        ingest("2024-01-01'; drop table x; --", tmp_path, tmp_path / "wh.duckdb")


def test_ingest_missing_partition_raises(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        ingest("2024-01-02", tmp_path, tmp_path / "wh.duckdb")
