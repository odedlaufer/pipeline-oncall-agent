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
