# bash (3.2 on macOS) with pipefail, so a failing command piped into tail/head still fails.
SHELL := /bin/bash
.SHELLFLAGS := -eo pipefail -c

PROJECT := oncall
# Profiles that up/solo start; see the profile list at the top of docker-compose.yml. The default
# fits Docker's 6 GB; everything at once does not (make up refuses, see mem_budget.py).
PROFILES ?= core observability
COMPOSE = docker compose $(addprefix --profile ,$(PROFILES))
# Every profile, so down/ps/logs/clean reach all of this project's containers and nothing else.
COMPOSE_ALL = docker compose --profile '*'
WAIT_TIMEOUT ?= 600
LOG_LINES ?= 200
SERVICE ?=
# Limits of the services PROFILES would start plus this project's services already running.
MEM_BUDGET = uv run -q python scripts/mem_budget.py --profiles "$(PROFILES)" \
	--docker-mem-bytes "$$(docker info --format '{{.MemTotal}}')" \
	--running "$$($(COMPOSE_ALL) ps --services --status running | tr '\n' ' ')"

.PHONY: safety install lint fmt typecheck test check solo up down ps logs mem clean-docker

install:
	uv sync
	pre-commit install

lint:
	uv run ruff check .
	uv run ruff format --check .

fmt:
	uv run ruff check --fix .
	uv run ruff format .

# The attack tests: a hijacked model, planted text, forged approvals, the guards and the sandbox.
SAFETY = tests/safety tests/test_actions.py tests/test_sql_guard.py tests/test_redaction.py \
	tests/test_output.py tests/test_sandbox.py
safety:
	uv run pytest -n auto --dist loadfile $(SAFETY)

typecheck:
	uv run mypy

test:
	uv run pytest -n auto --dist loadfile

check: lint typecheck test

# Stop every running container outside this project (kept, not removed), then build and start
# PROFILES and wait until healthy.
solo:
	@$(MEM_BUDGET)
	@sh scripts/docker_scope.sh stop-others $(PROJECT)
	$(COMPOSE) up -d --build --wait --wait-timeout $(WAIT_TIMEOUT) 2>&1 | tail -n 30
	@$(MAKE) --no-print-directory ps

up:
	@$(MEM_BUDGET)
	$(COMPOSE) up -d --build --wait --wait-timeout $(WAIT_TIMEOUT) 2>&1 | tail -n 30
	@$(MAKE) --no-print-directory ps

# Stops containers only; volumes and data are kept.
down:
	$(COMPOSE_ALL) stop 2>&1 | tail -n 30

ps:
	@$(COMPOSE_ALL) ps -a --format 'table {{.Service}}\t{{.State}}\t{{.Status}}' | head -n 30

# Last LOG_LINES lines (default 200) of this project's logs, or of one SERVICE=<name>; no follow.
logs:
	@$(COMPOSE_ALL) logs --no-color --tail=$(LOG_LINES) $(SERVICE) 2>&1 | tail -n $(LOG_LINES)

mem:
	@sh scripts/docker_scope.sh mem $(PROJECT)

# This project's stopped containers and dangling images only; never volumes, data/ or build cache.
clean-docker:
	@sh scripts/docker_scope.sh clean $(PROJECT)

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

LAB_C_COMPOSE = docker compose --profile lab-c

.PHONY: lab-c-up lab-c-down lab-c-trigger

lab-c-up:
	$(MAKE) --no-print-directory up PROFILES=lab-c

lab-c-down:
	$(LAB_C_COMPOSE) stop airflow alloy docker-socket-proxy 2>&1 | tail -n 10

lab-c-trigger:
	$(LAB_C_COMPOSE) exec -T airflow airflow dags trigger lab_c_daily --run-id manual__$(LAB_C_DAY) --logical-date $(LAB_C_DAY)T00:00:00+00:00

.PHONY: check-temporal

# Temporal answers, the oncall namespace exists and the UI serves (start with PROFILES=temporal).
check-temporal:
	$(COMPOSE_ALL) run --rm --no-deps --entrypoint temporal temporal-namespace operator cluster health --address temporal:7233 2>&1 | tail -n 3
	$(COMPOSE_ALL) run --rm --no-deps --entrypoint temporal temporal-namespace operator namespace describe -n oncall --address temporal:7233 2>&1 | grep -E 'Name|State' | head -n 4
	curl -fsS -o /dev/null -w 'temporal ui http %{http_code}\n' http://localhost:58233/

.PHONY: check-airflow-auth

# oncall_viewer can read Airflow's API and cannot write; nothing is open without a token (SAFE-1).
check-airflow-auth:
	set -a; . ./.env; set +a; uv run python scripts/check_airflow_auth.py

.PHONY: check-lab-logs gate-phase0

check-lab-logs:
	uv run python scripts/check_lab_logs.py

gate-phase0: check-tracing check-lab-logs

.PHONY: lab-c-reset

lab-c-reset:
	uv run python -m lab.lab_c.reset

FAULT ?= upstream_column_rename
# Scenario runs are local working output (gitignored under data/).
SCENARIO_OUT ?= data/scenarios/lab_c
# Evidence variant: insufficient or adversarial (empty for none).
VARIANT ?=
# Set RED_HERRING=1 for difficulty L3 (a harmless recent commit and an unrelated warning).
RED_HERRING ?=

.PHONY: dataset dataset-validate dataset-sync

DATASET_PLAN ?= evals/datasets/lab_c/plan.json

# Runs the plan's missing or invalid incidents into evals/datasets/lab_c; run it again to resume
# after an interruption. caffeinate (macOS) keeps the laptop awake while it runs. LIMIT=N caps it.
dataset:
	$$(command -v caffeinate >/dev/null && echo caffeinate -i) uv run python -m lab.scenarios batch --plan $(DATASET_PLAN) $(if $(LIMIT),--limit $(LIMIT))

# Checks every incident in the plan and writes evals/datasets/lab_c/manifest.json.
dataset-validate:
	uv run python -m lab.scenarios validate --plan $(DATASET_PLAN)

# Mirrors the committed dataset into the Langfuse datasets lab_c/dev and lab_c/test (needs the
# tracing profile up and the Langfuse API keys in .env). DRY_RUN=1 reports changes, writes nothing.
dataset-sync:
	set -a; . ./.env; set +a; uv run python -m evals.langfuse_sync $(if $(DRY_RUN),--dry-run)

.PHONY: prompts-sync
# Mirrors agent/prompts into Langfuse prompt management (needs the tracing profile up and the
# Langfuse API keys in .env). DRY_RUN=1 reports changes, writes nothing.
prompts-sync:
	set -a; . ./.env; set +a; uv run python -m evals.prompt_sync $(if $(DRY_RUN),--dry-run)

.PHONY: lab-c-scenario

.PHONY: eval

# Scores a configuration on the replayed incidents and rebuilds docs/evals.md. CONFIG=b0 (rules) or
# b1 (single prompt), agent, or agent_direct (no hypotheses); these need the llm profile and Ollama.
# Model answers are cached under data/evals, so an interrupted run continues. SPLIT=dev, or LIMIT=N
# for the first N dev incidents, is a trial: it prints the wrong answers and records nothing.
CONFIG ?= b0
MODEL ?= local-mid
RUNS ?= 3
eval:
	set -a; [ ! -f .env ] || . ./.env; set +a; \
	$$(command -v caffeinate >/dev/null && echo caffeinate -i) uv run python -m evals.run $(CONFIG) \
		--model $(MODEL) --runs $(RUNS) $(if $(LIMIT),--limit $(LIMIT)) $(if $(SPLIT),--split $(SPLIT))

.PHONY: eval-healthcare
# The agent on the incidents recorded from the healthcare project (docs/healthcare.md). Needs the
# llm profile and Ollama; answers are cached like those of make eval.
eval-healthcare:
	set -a; [ ! -f .env ] || . ./.env; set +a; \
	$$(command -v caffeinate >/dev/null && echo caffeinate -i) uv run python -m evals.healthcare --runs $(RUNS)

.PHONY: evals-gate
# May the recorded agent results be merged? Compares them with main's, without a model (evals.yml).
evals-gate:
	@uv run python -m evals.gate

.PHONY: oncall incidents incident approve
# The on-call service: receives Airflow's alerts and investigates them (PROFILES="lab-c llm temporal" up).
oncall:
	@set -a; . ./.env; set +a; \
	$$(command -v caffeinate >/dev/null && echo caffeinate -i) uv run python -m intake serve
# The latest incidents, and one report (ID=..., the latest without it).
incidents:
	@set -a; . ./.env; set +a; uv run python -m intake list
incident:
	@set -a; . ./.env; set +a; uv run python -m intake show $(ID)
# Shows a verified fix and asks whether to apply it (ID=..., the latest without it).
approve:
	@set -a; . ./.env; set +a; uv run python -m intake approve $(ID)

.PHONY: env demo demo-setup
# Writes .env with new secrets, unless there is one.
env:
	@uv run -q python scripts/make_env.py

# Everything the live lab needs: secrets, a month of taxi trips, a working pipeline, the containers.
demo-setup: env
	@[ -f data/lab_c/source/green_tripdata_2024-01.parquet ] || $(MAKE) --no-print-directory lab-c-data 2>&1 | tail -n 3
	@[ -d data/lab_c/workspace/.git ] || $(MAKE) --no-print-directory lab-c-reset 2>&1 | tail -n 3
	@$(MAKE) --no-print-directory up PROFILES="lab-c llm temporal" 2>&1 | tail -n 15

# One incident from start to end: breaks the lab, shows the report, asks for the approval.
demo:
	@docker info >/dev/null 2>&1 || { echo "FAILED: Docker is not running"; exit 1; }
	@for m in qwen3:4b qwen3:8b; do ollama list 2>/dev/null | grep "^$$m " >/dev/null || { \
		echo "FAILED: Ollama is not running or has no $$m (ollama pull $$m)"; exit 1; }; done
	@$(MAKE) --no-print-directory demo-setup
	@set -a; . ./.env; set +a; \
	$$(command -v caffeinate >/dev/null && echo caffeinate -i) uv run python -m intake demo

.PHONY: judge-sample judge-score judge-calibrate
# Calibrates the LLM judge: picks 20 development reports (from saved answers of the agent), lets a
# person score them in the terminal (resumable), then compares the judge's scores with theirs.
judge-sample judge-calibrate:
	@set -a; [ ! -f .env ] || . ./.env; set +a; \
	$$(command -v caffeinate >/dev/null && echo caffeinate -i) uv run python -m evals.judge $(@:judge-%=%)
judge-score:
	@uv run python -m evals.judge score

# Breaks the pipeline with a real fault and leaves it broken, for the on-call service to find.
# make lab-c-reset repairs it.
lab-c-break:
	uv run python -m lab.scenarios break $(FAULT) --day $(LAB_C_DAY)

lab-c-scenario:
	uv run python -m lab.scenarios run $(FAULT) --day $(LAB_C_DAY) --out $(SCENARIO_OUT) $(if $(VARIANT),--variant $(VARIANT)) $(if $(RED_HERRING),--red-herring)
