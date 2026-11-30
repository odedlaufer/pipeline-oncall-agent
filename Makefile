PROFILES ?= core observability
COMPOSE = docker compose $(addprefix --profile ,$(PROFILES))

.PHONY: install lint fmt typecheck test check up down ps logs

install:
	uv sync
	pre-commit install

lint:
	uv run ruff check .
	uv run ruff format --check .

fmt:
	uv run ruff check --fix .
	uv run ruff format .

typecheck:
	uv run mypy

test:
	uv run pytest

check: lint typecheck test

up:
	$(COMPOSE) up -d --wait

down:
	$(COMPOSE) down

ps:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs -f --tail=100

.PHONY: check-tracing

check-tracing:
	set -a; . ./.env; set +a; uv run python scripts/check_tracing.py

.PHONY: check-logs

check-logs:
	uv run python scripts/check_logs.py

LAB_C_DAY ?= 2024-01-01
LAB_C_WAREHOUSE ?= $(CURDIR)/data/lab_c/warehouse.duckdb

.PHONY: lab-c-data lab-c-run lab-c-dbt

lab-c-data:
	uv run python -m lab.lab_c.data fetch
	uv run python -m lab.lab_c.data split
	uv run python -m lab.lab_c.data load-zones

lab-c-run:
	uv run python -m lab.lab_c.data ingest --day $(LAB_C_DAY)
	$(MAKE) lab-c-dbt

lab-c-dbt:
	cd lab/lab_c/dbt && LAB_C_WAREHOUSE=$(LAB_C_WAREHOUSE) uv run dbt build --profiles-dir .

LAB_C_COMPOSE = docker compose --profile core --profile observability --profile lab-c

.PHONY: lab-c-up lab-c-down lab-c-trigger

lab-c-up:
	$(LAB_C_COMPOSE) up -d --build --wait

lab-c-down:
	$(LAB_C_COMPOSE) stop airflow

lab-c-trigger:
	$(LAB_C_COMPOSE) exec -T airflow airflow dags trigger lab_c_daily --run-id manual__$(LAB_C_DAY) --logical-date $(LAB_C_DAY)T00:00:00+00:00

.PHONY: check-lab-logs gate-phase0

check-lab-logs:
	uv run python scripts/check_lab_logs.py

gate-phase0: check-tracing check-lab-logs

.PHONY: lab-c-reset

lab-c-reset:
	uv run python -m lab.lab_c.reset

FAULT ?= upstream_column_rename
SCENARIO_OUT ?= evals/datasets/lab_c

.PHONY: lab-c-scenario

lab-c-scenario:
	uv run python -m lab.scenarios run $(FAULT) --day $(LAB_C_DAY) --out $(SCENARIO_OUT)
