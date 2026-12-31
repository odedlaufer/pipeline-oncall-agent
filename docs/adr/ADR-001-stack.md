# ADR-001: Stack

- **Status:** Accepted
- **Date:** 2026-11-30

## Context

The agent investigates data pipeline incidents on a single laptop (Apple Silicon, Docker Desktop
capped at 6 GB, shared with other projects) with no paid infrastructure. It must run durably, call tools through a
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

Not built in the end (2026-12-31): LanceDB, since the agent has no search over past incidents; Slack
([ADR-006](ADR-006-terminal-instead-of-slack.md)); the GitHub API
([ADR-008](ADR-008-approved-fixes-in-the-local-repository.md)); and a hosted model.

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
- **Temporal on the shared Postgres** with the supported `temporalio/server` and
  `temporalio/admin-tools` images (`auto-setup` is deprecated and the old docker-compose repository
  is archived). One-off jobs create the `temporal` role and databases (in the postgres image, since
  admin-tools has no psql), apply the schemas and create the `oncall` namespace; all are safe to
  re-run. Profile `temporal` (~1.5 GB of limits); next to `core observability` it is over the 6 GB
  budget, which Phase 4 revisits.
- **Lab C calls a mock zone-reference API** (`lab-api`, standard-library Python on
  `python:3.12.16-alpine`) so external-API failures like rate limits can be injected; its quota
  is read from `data/lab_c/api/config.json`. The DAG runs fetch, ingest and dbt in order because
  each writes the same DuckDB file, which allows one writing process.
- **SeaweedFS instead of MinIO** for Langfuse's S3 storage: MinIO stopped publishing community
  images in October 2025 and archived its repository in April 2026. `weed mini` runs the whole
  store in one container; the access key from the environment is an admin identity and the
  `langfuse` bucket is created at startup.
- **Airflow service logs** (scheduler, dag-processor) only go to stdout, so Alloy reads them
  through the Docker API. It reaches Docker via `docker-socket-proxy` with only read access to
  containers and networks (`CONTAINERS=1`, `NETWORKS=1`, `POST=0`), never the raw socket, and asks
  only for this project's airflow container. Alloy's Docker discovery reads `/networks` for its
  labels and fails without it.
- **Lab C Airflow runs in standalone mode** (single container, LocalExecutor, 1.5 GB cap,
  parallelism 2, one DAG-parsing process) to fit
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

## Memory budget (Docker capped at 6 GB)

Every service has a `mem_limit`, set from measured use (`make mem`, idle full stack: 4.4 GB) plus
headroom (Alloy grew to 252 of 256 MiB while shipping Airflow's service logs, so it has 512 MiB;
it sets its own GOMEMLIMIT to 90% of the limit; Node sizes its heap from the limit, so the
Langfuse containers set `--max-old-space-size` explicitly, below their limits). Limits make a runaway
service fail fast on its own instead of the Docker VM running out
of memory. ClickHouse uses a low-memory config (smaller mark cache, no system-log tables).

| Set | Services | Sum of limits |
| --- | --- | --- |
| `core observability` | postgres, litellm, Langfuse (web, worker, ClickHouse, SeaweedFS, Redis), loki | ~5.3 GB |
| `lab-c` | airflow, alloy, docker-socket-proxy, lab-api, postgres, loki | ~2.9 GB |
| all | both | ~7 GB: over budget, refused by `make up` unless `ALLOW_OVERCOMMIT=1` |

The remaining ~0.5 GB next to `core observability` is for Temporal (Phase 0); an end-to-end run
that needs the lab and Langfuse together (Phase 4) revisits these limits.
