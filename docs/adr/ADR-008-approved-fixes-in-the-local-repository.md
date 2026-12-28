# ADR-008: An approved fix is committed to the pipeline's own repository

Status: Accepted (2026-12-28)

## Context

The PRD (FR-HL4, SAFE-8) has actions-mcp open a pull request on GitHub after an approval. The lab's
pipeline lives in a local git repository that exists only to be broken and repaired. A pull request
would need a second GitHub repository and a token that can write to it.

## Decision

After an approval the service itself adds one commit that undoes the blamed commit, and reruns the
failed run. This is the only change it can make (`actions/`), and it needs all of these:

- a token signed for this incident and this exact change, at most one hour old (SAFE-3)
- `ONCALL_ACTIONS=on` in `.env`, the kill switch (SAFE-9)
- a repository without uncommitted changes, where undoing the commit still gives the approved change

The commit is made in a copy, and the repository only moves forward to it. History is not rewritten.

## Consequences

- No GitHub token is needed. The agent and its tools stay read-only; there is no actions-mcp,
  because no model decides to act.
- SAFE-8 does not apply to the lab's repository. For a pipeline with a remote, `actions/undo.py` is
  the place to open a pull request instead, and SAFE-8 has to hold there.
- Airflow's admin login is used only to rerun, in `actions/airflow.py`.
