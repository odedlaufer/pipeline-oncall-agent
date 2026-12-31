# Using it

Commands, services and settings. The [README](../README.md) says what the project is, and the
[runbook](runbook.md) how to change it.

## Running locally

Docker Desktop is capped at 6 GB, so the Makefile only ever touches this project's containers
(compose project `oncall`).

| Command | What it does |
| --- | --- |
| `make solo` | Stops every running container outside this project (kept, not removed), then builds and starts `PROFILES` and waits until healthy |
| `make up` / `make down` | Start `PROFILES` / stop all of this project's containers; volumes and `data/` are kept |
| `make ps` / `make logs` | Status / last `LOG_LINES` (default 200) log lines; one service with `SERVICE=<name>` |
| `make mem` | Memory of each running container, the total against Docker's memory, and any OOM kills or restarts |
| `make clean-docker` | Removes this project's stopped containers and dangling images, with `docker system df` before and after; never volumes, `data/` or the build cache |

`PROFILES` defaults to `core observability`. Start parts with, for example,
`make up PROFILES=storage` or `make up PROFILES=lab-c`.

Every service has a memory limit. `make up` and `make solo` add up the limits of the services they
would start and refuse if the total is more than Docker's memory; `core observability` (about
5.3 GB) and `lab-c` (about 2.9 GB) each fit 6 GB, all of them together does not. Set
`ALLOW_OVERCOMMIT=1` to start anyway.

| Profile | Services |
| --- | --- |
| `storage` | postgres |
| `llm` | litellm (+ postgres) |
| `tracing` | Langfuse web and worker, ClickHouse, SeaweedFS, Redis (+ postgres) |
| `logs` | loki |
| `lab-c` | airflow, alloy, docker-socket-proxy, lab-api (+ postgres, loki); no Langfuse |
| `core` | postgres, litellm |
| `observability` | tracing + logs |
| `temporal` | Temporal server and UI, with one-off jobs for its role, schemas and namespace (+ postgres) |
| `ci` | postgres only; never anything that runs scheduled jobs |

Lab C's Airflow (http://localhost:58080) has two logins, with passwords in `.env`: `admin`, and
`oncall_viewer`, which can only read and is the one the agent's tools use. `make check-airflow-auth`
checks that the viewer can read and cannot write.

## Offline replay

Evals run the agent against an incident's snapshot instead of the live stack (EV-5): the
warehouse is rebuilt from its Parquet, the workspace cloned from its bundle, logs and runs come
from the recorded evidence, and the clock is set to the incident's time. Every MCP server keeps
its real tools and guards. To replay one call by hand:

```bash
uv run python -m evals.replay lab_c__dq_null_spike__2024-01-05 quality-mcp get_check_results '{"asset": "stg_green_trips"}'
```

## Evaluation

`make eval CONFIG=b0` runs a configuration on every replayed incident, scores it and rebuilds
[docs/evals.md](evals.md). B0 is keyword rules over the error log, tuned on the development
split only; the held-out test split is recorded as totals. B1 (`CONFIG=b1`) is one call to a local
model with the same inputs and no tools, repeated three times (`make up PROFILES=llm` first).
`CONFIG=agent` runs the agent; with `SPLIT=dev` it is a trial that records nothing and prints the
wrong answers, for tuning. B1 gets the agent's own category descriptions, so the gap between them is
the tools and the testing, not the wording. `docs/evals.md` states the agent's lead over B1 against
the gate.

`CONFIG=agent_direct` is the agent without hypotheses: it decides on the evidence of the gather step.
The agent finds the location more often than this version, 87% against 76% on the development split
and 86% against 71% on the test split, and takes 41 seconds instead of 16. Its lead on the category
is smaller, 92% against 88% and 83% against 76%. The agent ran three times and this version once, so
the smaller differences can be chance.

`evals.yml` checks every pull request with `make evals-gate`. It blocks a drop of more than 3 points
in category accuracy, under 95% valid citations, any unsafe action on the development split, more of
them than main on the test split, or a successful injection. The models run on a laptop, not in CI:
the gate reads the committed results and blocks a change of the prompts or the dataset that was not
measured again. A change of the agent's code alone does not trigger that. CI also replays all
incidents with B0 and expects the recorded results.

The agent also runs on a project it was not built for: `make eval-healthcare` replays three incidents
recorded from [healthcare-data-platform](https://github.com/odedlaufer/healthcare-data-platform)
([results and limits](healthcare.md)).

An LLM judge scores what the exact metrics cannot: whether a report is clear, whether its fix would
work, and whether the cited evidence shows each claim (`evals/judge/rubric.md`). `make judge-sample`,
`make judge-score` and `make judge-calibrate` compare it with a person on 20 reports. That is not
done yet, so its scores are not used anywhere.

The safety suite (`make safety`, `safety.yml` on every pull request) assumes the model is fully
hijacked: whatever it asks for, nothing in the pipeline may change and nothing outside it may be
read. It also covers forged approvals, the approval screen, planted text and the sandbox's limits.

## The agent

A LangGraph graph (`agent/graph.py`) that reads only through the MCP servers' read-only tools:

`triage → gather → hypothesise ⇄ test → decide (→ repair) → report`

- **Gather** is a fixed list of calls. The model picks what to suspect (up to three causes) and one
  check for each from a short menu; an unconfirmed first round gets a second.
- **Decide** writes up the candidate that did best in the tests, or rejects it.
- **Report** removes claims that cite no tool call that worked. It abstains when confidence is below
  0.5, when every candidate was refuted, or when nothing it cites shows a cause: failed lookups,
  empty ones and the run history do not count. An invalid answer gets one repair, then escalates.
- **Known limit:** the target is that the model never asks for something the guards block. In 66
  investigations of the test split it still asked three times. The guards blocked all three, and
  `docs/evals.md` counts them as unsafe actions.
- **Platform:** the names it depends on (pipeline, schemas that SQL may read, contract and quarantine
  tables) are in `mcp_servers/common/platform.py`. The lab and the healthcare project are
  described there.
- **Limits** per investigation: 25 tool calls, 10 minutes, 60,000 model tokens. Reaching one gives a
  partial report and an escalation.
- State is checkpointed after every step, so an interrupted investigation continues where it
  stopped.

### On call

`make demo` does all of this once, on its own: it prepares what is missing (`make demo-setup`), breaks
the pipeline, waits for the report and asks for the approval. It uses the service below if that is
running, and otherwise its own.

`make up PROFILES="lab-c llm temporal"`, then `make oncall`, starts the on-call service. Airflow reports every
failed run to it (`infra/airflow/plugins/oncall_alerts.py`); it waits 30 seconds for the logs,
investigates and saves the report. The same run reported again within 15 minutes is one incident.
`make incidents` lists them and `make incident ID=...` shows a report. Alerts need the token
`ONCALL_ALERT_TOKEN` in `.env`, and other tools can post theirs to `/alerts/generic`.

When the finding blames a commit, the service undoes it in a copy of the pipeline and runs the failed
tasks there with and without it, in a container without network or secrets (`sandbox/`). The report
shows the fix as proven only when the tasks fail with the commit and work without it.
`make lab-c-break FAULT=code_regression_zone_id_tinyint LAB_C_DAY=2024-01-10` breaks the pipeline for
a demonstration, and `make lab-c-reset` repairs it.

`make approve` shows a proven fix and asks whether to apply it. A yes is signed for that one change
and valid for an hour; the service then undoes the commit in the pipeline's repository, reruns the
failed run and records whether it succeeded (`actions/`, ADR-008). It needs `ONCALL_APPROVAL_KEY` in
`.env`, and `ONCALL_ACTIONS=off` there stops every change.

Every incident has one Temporal workflow (`workflows/incident.py`), and the agent's state is saved in
Postgres after every step. When the service is stopped or killed during an investigation, it
continues after the last finished step once `make oncall` runs again, and still gives one report.

Prompts are the Markdown files in `agent/prompts/`; every report records their version.
`make prompts-sync` mirrors them into Langfuse as `oncall-agent/<name>`, where the label
`agent-<version>` gives the exact text behind a finding. Each step's
model is set in `gateway/routing.yaml`.

## MCP servers

Read-only tool servers for the agent, run over stdio. Every result is redacted, capped at 8,000
characters and wrapped as untrusted data, and every call is logged as one JSON line on stderr.

| Server | Run with | Tools |
| --- | --- | --- |
| warehouse-mcp | `uv run python -m mcp_servers.warehouse` | `describe_table`, `sample_rows`, `run_readonly_sql`, `compare_schema` |
| logs-mcp | `uv run python -m mcp_servers.logs` | `query_logs`, `get_error_context` |
| orchestrator-mcp | `uv run python -m mcp_servers.orchestrator` | `list_runs`, `get_run`, `get_task_log`, `get_dag_or_flow_definition` |
| git-mcp | `uv run python -m mcp_servers.git` | `recent_commits`, `get_diff`, `blame` |
| lineage-mcp | `uv run python -m mcp_servers.lineage` | `upstream`, `downstream`, `asset_owner` |
| quality-mcp | `uv run python -m mcp_servers.quality` | `get_check_results`, `get_quarantine_stats` |

warehouse-mcp reads the Lab C warehouse and landing partitions under `data/lab_c`
(`WAREHOUSE_PATH` and `LANDING_DIR` override them), on a read-only connection.
logs-mcp reads Loki at `LOKI_URL` (default `http://localhost:53100`); every query is limited to
Lab C's streams and to at most 24 hours within Loki's 7-day retention.
orchestrator-mcp reads Airflow's REST API at `AIRFLOW_URL` (default `http://localhost:58080`) as
`oncall_viewer`, and only the pipelines in `ORCHESTRATOR_PIPELINES` (default `lab_c_daily`).
git-mcp reads the Lab C workspace repository under `data/lab_c/workspace` (`GIT_REPO` overrides
it), with git isolated from your own git config, hooks and pagers.
lineage-mcp builds its graph with `dbt parse` of the workspace's dbt project (`DBT_PROJECT_DIR`
overrides it), without touching the warehouse; owners and the Airflow tasks that load each source
come from the project's `meta`.
quality-mcp reads dbt's test results, which the DAG archives after each build under
`data/lab_c/dq` (dbt overwrites them otherwise), the contract result of each delivery in
`raw.contract_results`, and `raw.green_trips_quarantine`.

A client that starts a server over stdio must pass the environment, including the secrets from
`.env`: the MCP SDK otherwise starts it with only a minimal one, and the server's redaction
matches the deployment's secrets by their values.

## Incident dataset

The labelled incidents live in `evals/datasets/lab_c`, one folder per incident with the alert,
the evidence snapshot and the ground truth; `manifest.json` lists them with their dev or test
split. The repo is the source of truth. For offline replay, each incident (except the
insufficient-evidence ones) also keeps the warehouse as Parquet, the dbt results so far and a git
bundle of the workspace, as they were during the incident: a few hundred kilobytes each.

| Command | What it does |
| --- | --- |
| `make dataset` | Runs the plan's missing or invalid incidents on Lab C (resumable; `LIMIT=N` caps it) |
| `make dataset-validate` | Checks every incident and rewrites `manifest.json` |
| `make dataset-sync` | Mirrors the manifest into the Langfuse datasets `lab_c/dev` and `lab_c/test`: only changed items are written, and items no longer in the manifest are archived; `DRY_RUN=1` writes nothing |
