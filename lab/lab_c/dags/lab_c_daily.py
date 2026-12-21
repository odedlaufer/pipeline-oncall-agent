"""Lab C daily pipeline: ingest one day's landing delivery, then rebuild dbt models.

Runs are triggered with an explicit logical date (the delivery day); there is no schedule,
so the lab only fails when a scenario makes it fail.
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

VENV_BIN = "/opt/airflow/dbt-venv/bin"
DBT_DIR = "/opt/oncall/data/lab_c/workspace/dbt"

with DAG(
    dag_id="lab_c_daily",
    description="Ingest a daily NYC TLC green taxi delivery and rebuild dbt models",
    schedule=None,
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=2),
    tags=["lab-c"],
    default_args={"retries": 0},
):
    ingest_landing = BashOperator(
        task_id="ingest_landing",
        bash_command=f"{VENV_BIN}/python -m lab.lab_c.data ingest --day {{{{ ds }}}}",
    )
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            f"cd {DBT_DIR} && DBT_USE_COLORS=false {VENV_BIN}/dbt build --profiles-dir . "
            "--target-path /tmp/dbt/target --log-path /tmp/dbt/logs"
        ),
    )
    ingest_landing >> dbt_build
