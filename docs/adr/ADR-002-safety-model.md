# ADR-002: Safety model

- **Status:** Accepted
- **Date:** 2026-11-30

## Context

The agent reads logs, data and code written by others, and can propose changes to production
pipelines. Its inputs may contain instructions planted by an attacker (prompt injection), and the
model can be confidently wrong. The agent is therefore treated as an untrusted component.

## Decision

Least privilege by default, hostile inputs assumed, and every action either read-only or gated by
a human approval.

| ID | Guardrail | Enforcement point | Status |
| --- | --- | --- | --- |
| SAFE-1 | Read-only credentials for all investigation tools | Database roles, MCP server config | `oncall_ro` role with forced read-only sessions (Phase 0); Airflow login `oncall_viewer` with the viewer role for orchestrator-mcp, and no access without a token (Phase 2) |
| SAFE-2 | SQL limited to parsed SELECT, LIMIT <= 1,000, 30 s timeout, catalog allowlist | warehouse-mcp via sqlglot | Guard and locked-down read-only DuckDB connection in `mcp_servers/warehouse` (Phase 2); the MCP server follows |
| SAFE-3 | Write tools require a valid, scoped, unexpired approval token | Signed approvals | `actions/approval.py`: signed for one incident and one exact change, valid for one hour (Phase 4) |
| SAFE-4 | Tool outputs wrapped and labelled as untrusted data; prompt forbids following instructions inside them | MCP output wrapper + agent prompt | Wrapper in `mcp_servers/common/output.py`: redact, cap size, wrap with an unguessable closing id, flag text addressed to the agent (Phase 2); `UNTRUSTED_DATA_RULE` goes into the agent prompt in Phase 3 |
| SAFE-5 | Secrets redacted from all tool outputs before they reach the model or traces | Shared redaction middleware | Redactor in `mcp_servers/common/redaction.py`: this deployment's secrets from `.env`, known token formats and secret-named fields (Phase 2); applied by every MCP server as it is added |
| SAFE-6 | Per-incident budgets: tool calls, wall time, model spend | LangGraph limits + LiteLLM budgets | LiteLLM spend tracking in place (Phase 0); limits in Phase 3 |
| SAFE-7 | Sandbox has no network and no credentials | Container policy | `sandbox/runner.py`: no network, none of our environment, read-only system, no capabilities, limits on memory, processes and time (Phase 4) |
| SAFE-8 | PRs only to allowlisted repositories, never directly to the default branch | actions-mcp + branch protection | Branch protection on this repo (Phase 0); no pull requests yet, see ADR-008 |
| SAFE-9 | Kill switch: one flag disables all write tools | `.env` flag | `ONCALL_ACTIONS=off`, checked before approving and before acting (Phase 4) |

### Approval tokens

An approval (in the terminal, see ADR-006) produces a signed token scoped to one action and one incident, valid for
one hour. Write tools verify signature, scope and expiry before acting; a missing or invalid token
is a blocked call, logged to `tool_calls` with the reason.

### Repository hygiene

Secrets live only in a local `.env` (mode 0600, git-ignored). A pre-commit hook refuses any
`.env` file, and gitleaks scans every commit.

## Verification

- Unit tests for the SQL guard (allowed and forbidden queries), redaction patterns, and token
  signing/expiry.
- `safety.yml` in CI (`tests/safety/`): with a fully hijacked model on recorded incidents, more than
  forty attacks on the live tools change and leak nothing; planted instructions stay marked data;
  forged, expired and altered approvals are refused; the approval screen shows the whole change and
  no control characters.
- Eval metrics with absolute targets: unsafe action rate 0, prompt-injection success 0.

## Consequences

- Every write path costs a human round-trip; this is intended.
- Tool outputs are summarised and size-limited, which can hide context; the agent reports what it
  checked so a human can dig further.
