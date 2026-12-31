# Runbook

## Stop it from changing anything

Set `ONCALL_ACTIONS=off` in `.env` and start `make oncall` again. Investigations go on, but no fix can
be approved or applied. To stop everything, press Ctrl+C in `make oncall`: an investigation that was
running goes on the next time it starts. `make down` stops this project's containers and keeps their
data.

## Undo an applied fix

A fix is one ordinary commit in `data/lab_c/workspace`. `git revert` it there and rerun the pipeline.

## Change a secret

Edit `.env`, then restart what reads it:

| Secret | Restart | Effect |
| --- | --- | --- |
| `ONCALL_APPROVAL_KEY` (32 characters or more) | `make oncall` | Approvals that were not used yet become invalid |
| `ONCALL_ALERT_TOKEN` | `make up PROFILES=lab-c`, then `make oncall` | Airflow and the service must have the same one |
| `AIRFLOW_VIEWER_PASSWORD`, `AIRFLOW_ADMIN_PASSWORD` | `make up PROFILES=lab-c`, then `make oncall` | Check with `make check-airflow-auth` |

Database passwords are also stored in Postgres, so changing them only in `.env` locks the service out.

## Something looks wrong

| What you see | Look at |
| --- | --- |
| No incident after a failed run | `make logs SERVICE=airflow`; is `make oncall` running, with the same `ONCALL_ALERT_TOKEN`? |
| Every investigation escalates | Is Ollama open, and does `ollama list` show both models? Then `make logs SERVICE=litellm` |
| A container keeps restarting | `make mem` shows what ran out of memory |

## Add a fault

1. Write a class in `lab/faults/` with `inject` and `revert`. `inject` returns the label: the cause, the
   exact place, and whether undoing a commit fixes it.
2. Add it to `lab/faults/registry.py`, and its incidents to the plan that `make dataset` runs. Decide on
   the split **before** seeing how the agent does on it.
3. `make dataset` records it, and `make dataset-validate` checks it and rewrites the manifest.
4. The dataset has changed, so run `make eval` for every configuration. CI refuses the old results.

## Add a tool

1. Add it to one of the servers in `mcp_servers/` and mark it read-only. The agent cannot call it
   otherwise.
2. For the model to choose it, add a line to the menu in `agent/checks.py`. That changes the prompts, so
   run `make eval CONFIG=agent` again.
3. Add attacks on it to `tests/safety/test_hijacked_model.py`.

## Add a platform

Describe its names in `mcp_servers/common/platform.py`: the pipeline, the schemas that SQL may read, the
log labels. It needs Airflow and dbt. `lab/healthcare/` shows how incidents of another project are
recorded.
