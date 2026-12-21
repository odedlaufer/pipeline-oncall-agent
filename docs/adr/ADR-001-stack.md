# ADR-001: Stack

- **Status:** Accepted
- **Date:** 2026-11-30

## Context

The agent investigates data pipeline incidents on a single laptop (24 GB RAM, Docker capped at
~11.7 GB, Apple Silicon) with no paid infrastructure. It must run durably, call tools through a
standard protocol, use local and optionally hosted models behind one API, and trace every model
and tool call for evaluation. The systems it investigates (Airflow, dbt, Postgres, DuckDB, and
later Prefect, Spark, ClickHouse) already exist in other portfolio projects.

## Decision

| Layer | Choice |
| --- | --- |
| Agent framework | LangGraph |
| Tool protocol | Model Context Protocol, own Python MCP servers |
| Model access | LiteLLM proxy in front of Ollama (local) and an optional hosted model |
| Durable execution | Temporal (open source) |
| Tracing and evals | Langfuse, self-hosted |
| Retrieval | LanceDB (embedded, hybrid search) |
| Logs under investigation | Grafana Loki, shipped by Grafana Alloy |
| Code sandbox | Docker-in-Docker sandbox runner |
| SQL safety | sqlglot |
| Human in the loop | Slack app with interactive messages |
| Code actions | GitHub API |
| Incident store | PostgreSQL (shared) |

## Implementation notes (Phase 0)

- **Ollama runs natively on macOS**, not in Docker: Docker on macOS has no GPU (Metal) access.
  LiteLLM reaches it at `host.docker.internal:11434`.
- **Logical model names.** Code only uses `local-small` (qwen3:4b) and `local-mid` (qwen3:8b);
  backends are swapped in `gateway/litellm.yaml`. Both models produced correct tool calls in a
  smoke test.
- **Langfuse v4** runs in its default `events_only` mode. Ingestion is OpenTelemetry only
  (LiteLLM `langfuse_otel` callback); reads use the Observations API v2, because the v1
  traces/observations read APIs return 404 in this mode.
- **Alloy instead of Promtail** for log shipping; Promtail is deprecated in favour of Alloy.
- **Airflow service logs** (scheduler, dag-processor) only go to stdout, so Alloy reads them
  through the Docker API. It reaches Docker via `docker-socket-proxy` with only read access to
  containers and networks (`CONTAINERS=1`, `NETWORKS=1`, `POST=0`), never the raw socket, and asks
  only for this project's airflow container. Alloy's Docker discovery reads `/networks` for its
  labels and fails without it.
- **Lab C Airflow runs in standalone mode** (single container, LocalExecutor, 2 GB cap) to fit
  the memory budget; dbt is installed in a separate venv in the image to avoid dependency
  conflicts with Airflow.
- **One Postgres, one role and database per service** (oncall, litellm, langfuse, airflow),
  created by idempotent init scripts. Temporal will follow the same pattern.
- **Ports are loopback-only and in the 5xxxx range** (Postgres 55432, LiteLLM 54000, Langfuse
  53000, Loki 53100, Airflow 58080, Alloy 52345) so the stack runs next to other projects.
- **Compose profiles:** `core` (Postgres, LiteLLM), `observability` (Langfuse, Loki), `lab-c`
  (Airflow, Alloy). Further profiles: `temporal`, `lab-a`, `lab-b`.
- **Versions** of Loki, Alloy and Airflow were resolved to the latest release at build time and
  pinned in `docker-compose.yml`.

## Alternatives considered

- **CrewAI / AutoGen** instead of LangGraph: less explicit control flow and checkpointing.
- **Calling Ollama directly** instead of LiteLLM: no per-incident budgets, no single API for
  local and hosted models, no central spend tracking.
- **Celery or plain asyncio** instead of Temporal: no built-in durable timers for approval waits,
  retries or resumption after a worker restart.
- **Promtail** instead of Alloy: deprecated.
- **Separate Postgres per service:** more memory for no benefit locally.

## Consequences

- Many moving parts on one laptop; mitigated with compose profiles, memory caps and replay-mode
  evals that do not need the live stack.
- Langfuse v4 ties us to OTel ingestion and v2 read APIs; any custom ingestion must emit OTel spans.
- Local models are weaker; results are reported separately for local and hosted models.
