"""What differs between the data platforms the agent works on: names, never behaviour.

Adding a platform means describing it here. The servers, the replay and the agent read these names
and have none of their own.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field


@dataclass(frozen=True)
class Platform:
    name: str
    pipeline: str  # the Airflow DAG
    log_labels: Mapping[str, str]  # forced into every log query
    schemas: tuple[str, ...]  # the only ones SQL may read, the one with the raw input first
    default_schema: str  # where a table name without a schema is looked up first
    dags_dir: str = "dags"  # in the platform's repository
    # Settings the dbt profile needs to be parsed. The warehouse is never opened with them.
    dbt_env: Mapping[str, str] = field(default_factory=dict)
    # Tables whose source schema is kept per delivery day.
    schema_history: tuple[str, ...] = ()
    # Tables loaded under a data contract, with the table that holds the contract's results.
    contracts: Mapping[str, str] = field(default_factory=dict)
    quarantine_table: str | None = None


LAB_C = Platform(
    name="lab_c",
    pipeline="lab_c_daily",
    log_labels={"lab": "lab-c"},
    schemas=("raw", "main"),
    default_schema="main",
    dbt_env={"LAB_C_WAREHOUSE": "unused.duckdb"},
    schema_history=("raw.green_trips",),
    contracts={"raw.green_trips": "raw.contract_results"},
    quarantine_table="raw.green_trips_quarantine",
)
# https://github.com/odedlaufer/healthcare-data-platform. The schemas that identify patients
# (raw_phi, mpi, truth, audit) are left out on purpose.
HEALTHCARE = Platform(
    name="healthcare",
    pipeline="mpi_deid_omop",
    log_labels={"lab": "healthcare"},
    schemas=("deid", "omop_stage", "cdm", "vocab", "ops", "marts"),
    default_schema="cdm",
    dags_dir="airflow/dags",
    dbt_env={
        "HDP_DBT_HOST": "unused",
        "HDP_DBT_PORT": "5432",
        "HDP_DBT_USER": "unused",
        "HDP_DBT_PASSWORD": "unused",
        "HDP_DBT_DBNAME": "unused",
    },
)
PLATFORMS = {p.name: p for p in (LAB_C, HEALTHCARE)}
