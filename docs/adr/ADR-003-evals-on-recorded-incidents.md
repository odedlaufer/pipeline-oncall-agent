# ADR-003: Evaluation on recorded incidents, with a held-out split

Status: Accepted (written down 2026-12-31)

## Context

Breaking a live pipeline for every measurement is slow, and no two runs are the same. Tuning a prompt
on the incidents that it is later scored on gives a number that means nothing.

## Decision

- Each incident is recorded once from the live lab: logs, runs, git history, test results and tables.
  An evaluation replays it through the real tools, with the clock set to that moment.
- 28 incidents are for development and 22 for testing. Every cause is in both. Prompts and rules are
  tuned on the first group only, and for the second only totals are recorded.
- Baselines get the same inputs, and the single prompt has the agent's own descriptions of the causes.

## Consequences

- A run needs only the model, and answers are cached, so an interrupted one continues.
- **One exception to the split:** the reasons for blocked calls on the test incidents were read. That
  led to fixes in the guards and to one line in the instructions, that SQL reads tables and never
  files. Between the runs before and after it, the right cause on the test split went from 78% to
  83%, which may be chance. Which incidents were wrong, and why, was never
  looked at there.
- What replay cannot show, such as crashes and approvals, is tested on the live lab.
