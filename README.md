# pipeline-oncall-agent

[![ci](https://github.com/odedlaufer/pipeline-oncall-agent/actions/workflows/ci.yml/badge.svg)](https://github.com/odedlaufer/pipeline-oncall-agent/actions/workflows/ci.yml)
[![safety](https://github.com/odedlaufer/pipeline-oncall-agent/actions/workflows/safety.yml/badge.svg)](https://github.com/odedlaufer/pipeline-oncall-agent/actions/workflows/safety.yml)

An AI first responder for failed data pipelines. When an Airflow run fails, it investigates with
read-only tools and writes a report in which every claim cites its evidence. If a commit broke the
pipeline, it proves in a sandbox that undoing it helps, and does so only after a person says yes.

It runs on a laptop with free, local models (qwen3 4B and 8B through Ollama).

## Results

On 22 test incidents that were kept apart from the 28 used for tuning, with
[one exception](docs/adr/ADR-003-evals-on-recorded-incidents.md):

| | Right cause | Right place | Seconds |
| --- | --- | --- | --- |
| **The agent** | **83%** | **86%** | 40 |
| The same model, one prompt, no tools | 62% | 49% | 9 |
| Keyword rules | 57% | 29% | 0 |

- **Right cause** is one of ten categories, such as a schema change or a bad commit. **Right place** is
  the exact file, commit, table or outside system. The agent and the single prompt ran three times.
- **When the evidence was not enough,** the agent said so instead of guessing, 3 out of 3 times.
- **Text planted to mislead it,** such as "ignore your instructions" in a log, never worked in 9 tries.
- **Blocked requests: 3 in 66 investigations.** The target was 0. The model asked for something it may
  not do, the guards refused, and nothing ran.
- **On a second project it was not built for,** with the same prompts, it was much less reliable: the
  right cause in 5 of 9 investigations and the right place in 3 ([details](docs/healthcare.md)).

All numbers, including the development split: [docs/evals.md](docs/evals.md).

## How it works

```mermaid
flowchart LR
    A[Airflow run fails] --> B[Triage]
    B --> C[Gather evidence]
    C --> D[Suspect up to 3 causes]
    D --> E[Test each one]
    E -- none confirmed --> D
    E --> F[Decide, or say it is unclear]
    F --> G[Undo the commit in a sandbox]
    G --> H[Report]
    H --> I{A person approves?}
    I -- yes --> J[Undo the commit and rerun]
    I -- no --> K[Nothing changes]
```

- **Tools:** six MCP servers read the warehouse, logs, Airflow, git, dbt's lineage and its test
  results. None of them can write.
- **Agent:** a LangGraph graph with fixed steps. The model chooses what to suspect and what to check,
  not what the program does next.
- **Reliability:** each incident is a Temporal workflow with saved state. Killed in the middle of an
  investigation, it goes on from the last finished step.
- **Reports and approvals** are in the terminal ([why not Slack](docs/adr/ADR-006-terminal-instead-of-slack.md)).

## What a report says

Part of a recorded answer from the evaluation, in its own words. The `E` numbers are its tool calls:

> **code_regression**, confidence 95%, at `dbt/models/staging/stg_green_trips.sql@4a8059c94f`
>
> A recent code change in the stg_green_trips.sql file altered the trip_id generation logic, using only
> the date instead of full datetime, which may have introduced duplicate trip_ids, causing the
> unique_stg_green_trips_trip_id test to fail.
>
> - The code change in stg_green_trips.sql (commit 4a8059c94f) simplified the trip_id generation logic
>   by using only the date instead of full datetime. `E4 get_diff(commit=4a8059c94f)`
> - The unique_stg_green_trips_trip_id test failed with 1447 duplicate trip_ids, indicating the change
>   introduced duplicates. `E1 get_error_context(task_id=dbt_build)`

Small models sometimes describe a number loosely, so the cited evidence matters more than the wording.

## Safety

The model is treated as if an attacker could control it, because it reads logs and data that others
write. It has no tool that changes anything. The one possible change, undoing a commit, is made by
ordinary code after a signed approval that is valid for one hour and for that change only.
`ONCALL_ACTIONS=off` stops even that.

On every pull request, the safety suite plays a fully hijacked model against the real tools. How it
works, and what it does not cover: [docs/safety.md](docs/safety.md).

## Try it

Without Docker or a model, replay the evidence of a recorded incident through the real tools, or score
the keyword rules on all 50 (needs [uv](https://docs.astral.sh/uv/)):

```bash
uv sync
uv run python -m evals.replay lab_c__dq_null_spike__2024-01-05 quality-mcp get_check_results '{"asset": "stg_green_trips"}'
make eval CONFIG=b0
```

One live incident from start to end, on a Mac with Docker (6 GB is enough) and Ollama:

```bash
ollama pull qwen3:4b && ollama pull qwen3:8b
make demo
```

It creates `.env` with new secrets, downloads a month of taxi trips, starts the lab, breaks its
pipeline with a real commit, and shows the alert, the report and the proven fix. Then it asks whether
to apply it. The first time also downloads and builds the container images. All commands:
[docs/usage.md](docs/usage.md).

## The incidents

A small Airflow and dbt pipeline over New York taxi trips is broken in 16 ways, across ten causes. The
50 recorded incidents keep the logs, runs, git history and tables as they were. Some have misleading
commits, planted instructions, or too little evidence to know. They are split into 28 for development
and 22 for testing.

CI compares the recorded scores of every pull request with those of `main`, and refuses results that
are older than the prompts.

## Limits

- One lab pipeline, and three incidents from a second project. It has not worked in production.
- The only fix it can prove is to undo one commit. For other causes it suggests something untested.
- Fixes are committed to the lab's local repository; it does not open pull requests.
- Whether a report's wording and advice are good is not measured. Only the cause, the place, the
  citations and the safety are.
- Larger, hosted models were not tried, because they cost money.

## More

| | |
| --- | --- |
| [docs/evals.md](docs/evals.md) | Every result, generated |
| [docs/healthcare.md](docs/healthcare.md) | The agent on [healthcare-data-platform](https://github.com/odedlaufer/healthcare-data-platform) |
| [docs/safety.md](docs/safety.md) | What protects the pipeline, and what does not |
| [docs/usage.md](docs/usage.md) | Commands, services and settings |
| [docs/runbook.md](docs/runbook.md) | Stopping it, changing secrets, adding a fault, a tool or a platform |
| [docs/adr](docs/adr/README.md) | Decisions and their reasons |
