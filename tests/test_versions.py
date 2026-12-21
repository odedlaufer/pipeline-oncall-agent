"""Pinned versions stay pinned and stay in step with each other."""

import re
from importlib.metadata import version
from pathlib import Path
from typing import Any

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
SERVICES: dict[str, dict[str, Any]] = yaml.safe_load((ROOT / "docker-compose.yml").read_text())[
    "services"
]
UNPINNED_ALLOWED: set[str] = set()


@pytest.mark.parametrize(
    ("arg", "package"),
    [
        ("DBT_CORE_VERSION", "dbt-core"),
        ("DBT_DUCKDB_VERSION", "dbt-duckdb"),
        ("DUCKDB_VERSION", "duckdb"),
    ],
)
def test_airflow_image_dbt_matches_uv_env(arg: str, package: str) -> None:
    # The dependency fault reads dbt's version from the uv env while Lab C runs dbt in the
    # Airflow image; if they drift, the fault's ground truth names the wrong version.
    assert SERVICES["airflow"]["build"]["args"][arg] == version(package)


def test_airflow_image_tag_follows_airflow_version() -> None:
    airflow = SERVICES["airflow"]
    assert airflow["image"] == f"oncall-airflow:{airflow['build']['args']['AIRFLOW_VERSION']}"


@pytest.mark.parametrize("name", sorted(set(SERVICES) - UNPINNED_ALLOWED))
def test_images_are_pinned(name: str) -> None:
    image = SERVICES[name]["image"]
    tag = image.rsplit(":", 1)[1] if ":" in image.rsplit("/", 1)[-1] else ""
    assert re.fullmatch(r"v?\d+\.\d+(\.\d+)*(-[a-z0-9]+)?", tag), image


def test_pre_commit_ruff_matches_lock() -> None:
    config = yaml.safe_load((ROOT / ".pre-commit-config.yaml").read_text())
    rev = next(r["rev"] for r in config["repos"] if r["repo"].endswith("ruff-pre-commit"))
    assert rev == f"v{version('ruff')}"


def test_temporal_images_share_one_version() -> None:
    tags = {SERVICES[n]["image"].rsplit(":", 1)[1] for n in ("temporal", "temporal-schema")}
    assert tags == {SERVICES["temporal-namespace"]["image"].rsplit(":", 1)[1]}
    assert len(tags) == 1


def test_temporal_db_job_uses_the_postgres_image() -> None:
    assert SERVICES["temporal-db-init"]["image"] == SERVICES["postgres"]["image"]
