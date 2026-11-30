import os
from importlib.metadata import version

import duckdb
import pytest

from lab.faults.base import Category, LabContext
from lab.faults.code_regression import STAGING_FILE, StagingColumnRename
from lab.faults.dependency import PROJECT_FILE, DbtVersionPin
from lab.faults.dq import DuplicateRows, NullSpike
from lab.faults.missing import MissingDelivery
from lab.faults.permissions import LandingPermissionRevoked
from lab.lab_c.data import ingest
from lab.lab_c.workspace import git, reset_workspace

DAY = "2024-01-02"


def _count(ctx: LabContext, where: str = "true") -> int:
    row = duckdb.execute(
        f"SELECT count(*) FROM read_parquet('{ctx.landing_dir}/delivery_date={DAY}/*.parquet', "
        f"hive_partitioning = false) WHERE {where}"
    ).fetchone()
    assert row is not None
    return int(row[0])


def test_duplicate_rows_adds_exact_duplicates(lab_ctx: LabContext) -> None:
    fault = DuplicateRows(day=DAY, fraction="0.25")
    assert fault.inject(lab_ctx).category is Category.DATA_QUALITY_DRIFT
    assert _count(lab_ctx) == 30
    fault.revert(lab_ctx)
    assert _count(lab_ctx) == 24


def test_null_spike_nulls_pickup_zone(lab_ctx: LabContext) -> None:
    fault = NullSpike(day=DAY, fraction="0.5")
    fault.inject(lab_ctx)
    assert _count(lab_ctx, "PULocationID IS NULL") == 12
    fault.revert(lab_ctx)
    assert _count(lab_ctx, "PULocationID IS NULL") == 0


def test_missing_delivery_breaks_ingest(lab_ctx: LabContext) -> None:
    fault = MissingDelivery(day=DAY)
    assert not fault.inject(lab_ctx).fixable
    with pytest.raises(FileNotFoundError):
        ingest(DAY, lab_ctx.landing_dir, lab_ctx.warehouse)
    fault.revert(lab_ctx)
    assert ingest(DAY, lab_ctx.landing_dir, lab_ctx.warehouse) == 24


@pytest.mark.skipif(os.geteuid() == 0, reason="root ignores file permissions")
def test_permission_revoked_blocks_reads(lab_ctx: LabContext) -> None:
    fault = LandingPermissionRevoked(day=DAY)
    fault.inject(lab_ctx)
    path = next((lab_ctx.landing_dir / f"delivery_date={DAY}").glob("*.parquet"))
    with pytest.raises(PermissionError):
        path.open("rb")
    fault.revert(lab_ctx)
    assert path.open("rb").read(4) == b"PAR1"


def test_staging_rename_commits_as_dana_and_reverts(lab_ctx: LabContext) -> None:
    reset_workspace(lab_ctx.workspace)
    fault = StagingColumnRename(day=DAY)
    truth = fault.inject(lab_ctx)
    assert "pu_zone_id" in (lab_ctx.workspace / STAGING_FILE).read_text()
    assert fault.sha[:8] in truth.location
    assert git(lab_ctx.workspace, "log", "-1", "--format=%an") == "Dana Levi"
    fault.revert(lab_ctx)
    assert "as pickup_zone_id," in (lab_ctx.workspace / STAGING_FILE).read_text()
    assert len(git(lab_ctx.workspace, "log", "--oneline").splitlines()) == 3


def test_dbt_version_pin_excludes_installed_dbt(lab_ctx: LabContext) -> None:
    reset_workspace(lab_ctx.workspace)
    fault = DbtVersionPin(day=DAY)
    fault.inject(lab_ctx)
    major, minor = version("dbt-core").split(".")[:2]
    text = (lab_ctx.workspace / PROJECT_FILE).read_text()
    assert f'"<{major}.{minor}.0"' in text
    fault.revert(lab_ctx)
    assert "require-dbt-version" not in (lab_ctx.workspace / PROJECT_FILE).read_text()


@pytest.mark.skipif(os.geteuid() == 0, reason="root ignores file permissions")
def test_ingest_reports_permission_denied_not_missing(lab_ctx: LabContext) -> None:
    fault = LandingPermissionRevoked(day=DAY)
    fault.inject(lab_ctx)
    try:
        with pytest.raises(PermissionError):
            ingest(DAY, lab_ctx.landing_dir, lab_ctx.warehouse)
    finally:
        fault.revert(lab_ctx)
