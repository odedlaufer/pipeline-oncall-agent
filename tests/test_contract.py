import json
from pathlib import Path
from typing import Any

import duckdb
import pytest

from lab.faults.base import Category, LabContext
from lab.faults.contract import PaymentTypeCodeBreak
from lab.lab_c.contract import CONTRACT_PATH, ContractViolationError, load
from lab.lab_c.data import ingest

CONTRACT = load()


def reasons(row: str) -> Any:
    sql = f"SELECT {CONTRACT.reject_reasons_sql()} FROM (SELECT {row})"
    with duckdb.connect() as con:
        result = con.execute(sql).fetchone()
    return result[0] if result else None


GOOD = "2 AS VendorID, 1.0 AS RatecodeID, 'N' AS store_and_fwd_flag, 1 AS trip_type"


@pytest.mark.parametrize(
    "payment",
    ["1 AS payment_type", "1.0 AS payment_type", "'2' AS payment_type", "NULL AS payment_type"],
)
def test_conforming_rows_have_no_reasons(payment: str) -> None:
    # integers, doubles (as TLC stores codes), numeric strings and nulls in a nullable column
    assert reasons(f"{GOOD}, {payment}") is None


@pytest.mark.parametrize(
    ("row", "expected"),
    [
        (f"{GOOD}, 7 AS payment_type", "payment_type=7"),
        (f"{GOOD}, 7.0 AS payment_type", "payment_type=7.0"),
        (f"{GOOD}, 'card' AS payment_type", "payment_type=card"),
        (
            "NULL AS VendorID, 1 AS RatecodeID, 'X' AS store_and_fwd_flag, 1 AS trip_type, "
            "1 AS payment_type",
            "VendorID=NULL; store_and_fwd_flag=X",
        ),
    ],
)
def test_broken_rows_name_every_broken_rule(row: str, expected: str) -> None:
    assert reasons(row) == expected


def _day(tmp_path: Path, bad: int, total: int) -> Path:
    part = tmp_path / "landing" / "delivery_date=2024-01-05"
    part.mkdir(parents=True)
    duckdb.execute(
        f"COPY (SELECT i AS trip_no, {GOOD}, "
        f"CASE WHEN i < {bad} THEN 7.0 ELSE 1.0 END AS payment_type FROM range({total}) t(i)) "
        f"TO '{part / 'data_0.parquet'}' (FORMAT parquet)"
    )
    return tmp_path / "landing"


def _count(warehouse: Path, table: str) -> int:
    with duckdb.connect(str(warehouse)) as con:
        row = con.execute(f"SELECT count(*) FROM {table}").fetchone()
    return int(row[0]) if row else -1


def test_few_broken_rows_are_quarantined_and_the_rest_loads(tmp_path: Path) -> None:
    landing, wh = _day(tmp_path, bad=1, total=200), tmp_path / "wh.duckdb"
    assert ingest("2024-01-05", landing, wh) == 199
    assert _count(wh, "raw.green_trips_quarantine") == 1


def _contract_result(warehouse: Path) -> tuple[Any, ...]:
    with duckdb.connect(str(warehouse)) as con:
        rows = con.execute(
            "SELECT CAST(delivery_date AS VARCHAR), total_rows, rejected_rows, status "
            "FROM raw.contract_results"
        ).fetchall()
    assert len(rows) == 1  # one result per delivery day, replaced on re-run
    return tuple(rows[0])


def test_each_load_records_its_contract_result(tmp_path: Path) -> None:
    landing, wh = _day(tmp_path, bad=1, total=200), tmp_path / "wh.duckdb"
    ingest("2024-01-05", landing, wh)
    assert _contract_result(wh) == ("2024-01-05", 200, 1, "passed_with_quarantine")
    with pytest.raises(ContractViolationError):
        bad = _day(tmp_path / "again", bad=50, total=200)
        ingest("2024-01-05", bad, wh)
    assert _contract_result(wh) == ("2024-01-05", 200, 50, "rejected")


def test_too_many_broken_rows_reject_the_day(tmp_path: Path) -> None:
    landing, wh = _day(tmp_path, bad=50, total=200), tmp_path / "wh.duckdb"
    with pytest.raises(ContractViolationError, match=r"50 of 200 rows .*payment_type=7\.0 \(50\)"):
        ingest("2024-01-05", landing, wh)
    assert _count(wh, "raw.green_trips") == 0
    assert _count(wh, "raw.green_trips_quarantine") == 50


def test_rerun_after_fix_replaces_the_days_quarantine(tmp_path: Path) -> None:
    landing, wh = _day(tmp_path, bad=50, total=200), tmp_path / "wh.duckdb"
    with pytest.raises(ContractViolationError):
        ingest("2024-01-05", landing, wh)
    fixed = json.loads(CONTRACT_PATH.read_text())
    fixed["columns"]["payment_type"]["allowed"].append(7)
    path = tmp_path / "contract.json"
    path.write_text(json.dumps(fixed))
    assert ingest("2024-01-05", landing, wh, load(path)) == 200
    assert _count(wh, "raw.green_trips_quarantine") == 0


@pytest.mark.parametrize(
    "change",
    [
        {"max_reject_ratio": 1.5},
        {"columns": {"payment_type": {"type": "float", "allowed": [1], "nullable": True}}},
        {"columns": {"bad name": {"type": "integer", "allowed": [1], "nullable": True}}},
        {"columns": {"store_and_fwd_flag": {"type": "text", "allowed": ["N'"], "nullable": True}}},
        {"columns": {}},
    ],
)
def test_invalid_contracts_are_refused(tmp_path: Path, change: dict[str, Any]) -> None:
    path = tmp_path / "contract.json"
    path.write_text(
        json.dumps({"name": "c", "version": 1, "max_reject_ratio": 0.01, "columns": {}} | change)
    )
    with pytest.raises(ValueError):
        load(path)


def test_fault_breaks_ingest_and_revert_restores(lab_ctx: LabContext) -> None:
    fault = PaymentTypeCodeBreak(day="2024-01-02")
    truth = fault.inject(lab_ctx)
    assert truth.category is Category.CONTRACT_VIOLATION
    with pytest.raises(ContractViolationError, match="payment_type=7"):
        ingest("2024-01-02", lab_ctx.landing_dir, lab_ctx.warehouse)
    fault.revert(lab_ctx)
    assert ingest("2024-01-02", lab_ctx.landing_dir, lab_ctx.warehouse) == 24


def test_fault_refuses_a_code_the_contract_allows() -> None:
    with pytest.raises(ValueError):
        PaymentTypeCodeBreak(day="2024-01-02", code=2)
