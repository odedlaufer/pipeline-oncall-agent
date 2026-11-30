ARG AIRFLOW_VERSION
FROM apache/airflow:${AIRFLOW_VERSION}-python3.12

ARG DBT_CORE_VERSION
ARG DBT_DUCKDB_VERSION
ARG DUCKDB_VERSION

# dbt lives in its own venv so its dependencies never conflict with Airflow's.
RUN python -m venv /opt/airflow/dbt-venv \
 && /opt/airflow/dbt-venv/bin/pip install --no-cache-dir \
      "dbt-core==${DBT_CORE_VERSION}" \
      "dbt-duckdb==${DBT_DUCKDB_VERSION}" \
      "duckdb==${DUCKDB_VERSION}"
