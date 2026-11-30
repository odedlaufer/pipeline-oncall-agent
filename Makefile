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
