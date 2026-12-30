"""A platform other than the lab: its own names everywhere, and nothing of the lab's."""

import json
from pathlib import Path

import duckdb
import pytest

from agent import checks, prompts
from mcp_servers.common.platform import LAB_C, Platform
from mcp_servers.quality.backend import DbtQuality
from mcp_servers.warehouse.backend import DuckDBBackend
from mcp_servers.warehouse.sql_guard import SqlBlocked

CLINIC = Platform(
    name="clinic",
    pipeline="clinic_daily",
    log_labels={"lab": "clinic"},
    schemas=("deid", "cdm", "marts"),
    default_schema="cdm",
)


@pytest.fixture
def warehouse(tmp_path: Path) -> DuckDBBackend:
    path = tmp_path / "clinic.duckdb"
    with duckdb.connect(str(path)) as con:
        for schema in ("raw_phi", "deid", "cdm"):
            con.execute(f"CREATE SCHEMA {schema}")
            con.execute(f"CREATE TABLE {schema}.person AS SELECT '{schema}' AS origin")
    return DuckDBBackend(path, platform=CLINIC)


def test_sql_reads_only_the_schemas_of_the_platform(warehouse: DuckDBBackend) -> None:
    assert warehouse.run_sql("SELECT origin FROM deid.person")["rows"] == [["deid"]]
    assert warehouse.run_sql("SELECT origin FROM person")["rows"] == [["cdm"]]
    for blocked in ("raw_phi.person", "raw.green_trips", "main.person"):
        with pytest.raises(SqlBlocked):
            warehouse.run_sql(f"SELECT * FROM {blocked}")
        with pytest.raises(SqlBlocked):
            warehouse.describe_table(blocked)
        with pytest.raises(SqlBlocked):
            warehouse.sample_rows(blocked, 1)


def test_the_model_reads_the_schemas_of_the_platform() -> None:
    assert "tables of the deid, cdm and marts schemas" in checks.menu(CLINIC)
    assert "the deid tables hold what was delivered" in checks.menu(CLINIC)
    assert "tables of the raw and main schemas" in checks.menu(LAB_C)


def test_the_lab_reads_the_prompts_its_results_were_measured_with() -> None:
    measured = json.loads(Path("evals/results/lab_c/agent.json").read_text())["prompt_version"]
    assert prompts.version() == measured


def test_without_a_quarantine_table_nothing_is_queried(tmp_path: Path) -> None:
    quality = DbtQuality(tmp_path / "missing.duckdb", tmp_path, None, platform=CLINIC)  # type: ignore[arg-type]
    assert quality.quarantine_stats(None, None)["days"] == []
