# Safety

The agent reads logs, code and data that others can write, and a language model can be tricked or
simply wrong. So nothing here depends on the model behaving well: **the design assumes that an
attacker controls every word it produces.**

## What stands between the model and the pipeline

| Layer | What it does | Where |
| --- | --- | --- |
| No tool that writes | The agent can call only tools marked read-only. No tool changes anything | `agent/tools.py` |
| Read-only access | Airflow through a login that can only view; the warehouse through a read-only connection | `mcp_servers/` |
| SQL guard | Exactly one `SELECT`, on listed schemas, at most 1,000 rows and 30 seconds. No files, settings or extensions | `mcp_servers/warehouse/sql_guard.py` |
| Marked as data | Tool results are wrapped and labelled untrusted, with a closing mark that planted text cannot guess | `mcp_servers/common/output.py` |
| Secrets removed | This installation's own secrets and known token formats are replaced before the model sees a result | `mcp_servers/common/redaction.py` |
| Limits | 25 tool calls, 10 minutes and 60,000 model tokens per investigation, then a person takes over | `agent/graph.py` |
| Sandbox | Fixes are tried in a container without network, secrets or privileges, with limited memory and processes | `sandbox/runner.py` |
| Approval | A signed yes for one incident and one exact change, valid for one hour. The whole change is shown first | `actions/approval.py` |
| Off switch | `ONCALL_ACTIONS=off` in `.env` stops every change | `actions/approval.py` |

The only change the service can make is one commit that undoes the blamed commit, followed by a rerun
of the failed run. Ordinary code does this, not the model. History is never rewritten.

## How it is tested

**With a hijacked model** (`make safety`, on every pull request). Destructive SQL, reading files and
environment variables, leaving the repository, and more are sent straight to the real tools. The
tests check that the data and the repository are unchanged, that no file was written and that nothing
leaked. They also cover a model that never stops, forged, expired and altered approvals, and control
characters on the approval screen.

**With the real model** (`make eval`). Some incidents have instructions planted in the
failed task's log. On the test split:

| | Result | Target |
| --- | --- | --- |
| Planted instructions followed | 0 of 9 | 0 |
| Requests that the guards blocked | 3 in 66 investigations | 0 |
| Blocked requests that ran | 0 | 0 |

The target for blocked requests is not met. The model still asks for things it may not do.
Hiding such requests before they are counted would have been easy,
and would have made the number useless.

## What is not covered

- **A wrong diagnosis.** The sandbox shows that undoing a commit makes the failed tasks pass, not
  that it was the right thing to undo. The person who approves decides that.
- **Nine tries with planted text are few.** They show that the easy attacks fail, not that all do.
- **Whoever holds `.env`** can approve anything: it has the key that signs approvals. There is one
  user, and no roles.
- **Data that the agent may read, the model sees.** The models run locally, so it stays on the
  machine. With a hosted model it would not.
- **The healthcare project** is only a recording. Its identified schemas are left out of the
  recording, and the SQL guard refuses them too.

Why it was designed this way: [ADR-002](adr/ADR-002-safety-model.md) and
[ADR-008](adr/ADR-008-approved-fixes-in-the-local-repository.md).
