# ADR-004: One agent with fixed steps

Status: Accepted (written down 2026-12-31)

## Context

The PRD asks whether one agent is enough, or whether a planner should direct several specialists.

## Decision

One LangGraph graph: triage, gather, suspect, test, decide, report. The evidence to gather is a fixed
list. The model picks up to three suspects and one check for each from a short menu.

## Consequences

- Small local models can follow it, and each step can be tested without a model.
- Testing suspects costs time and helps mostly with the place: 86% against 71% on the test split
  without it, in 40 seconds instead of 17 (`docs/evals.md`).
- Several agents were not built or measured, so this is not a claim that they would be worse.
