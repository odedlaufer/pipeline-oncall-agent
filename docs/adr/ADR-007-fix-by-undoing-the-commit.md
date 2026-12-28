# ADR-007: A fix undoes the commit that broke the pipeline

Status: Accepted (2026-12-28)

## Context

The PRD lets the agent draft code changes and test them in a sandbox. The local models diagnose well
but write unreliable code. In the lab, every fault that is in the code was caused by one commit, and
the agent names that commit in its finding.

## Decision

The fix for such an incident is to undo the commit. Git makes the change, not a model. The sandbox
runs the tasks that failed twice, with the commit and without it, and only a fix that fails before
and works after counts as verified. The workflow does this after every finding.

For causes outside the code (missing or bad data, an external API, permissions) there is no code fix.
The report then shows the model's suggestion, marked as not tested.

## Consequences

- FR-SB1 to FR-SB3 hold: a container per attempt, no network, limits, and the result saved.
- The agent has no sandbox tool: sandbox-mcp from the PRD is not needed, because no model decides
  what runs there.
- A fix that needs new code, such as mapping a renamed source column, is left to a person.
- A commit that later commits build on cannot be undone automatically; the report says so.
