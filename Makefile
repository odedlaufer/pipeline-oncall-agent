.PHONY: install lint fmt typecheck test check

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

.PHONY: up down ps logs

up:
	docker compose --profile core up -d --wait

down:
	docker compose --profile core down

ps:
	docker compose --profile core ps

logs:
	docker compose --profile core logs -f --tail=100
