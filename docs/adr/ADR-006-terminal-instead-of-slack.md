# ADR-006: Reports and approvals in the terminal instead of Slack

Status: Accepted (2026-12-28)

## Context

The PRD (FR-HL1 to FR-HL5) puts reports and approvals in Slack. That needs a workspace, an app with
interactive messages and a public or tunnelled endpoint, for a project that one person runs on a
laptop.

## Decision

Reports are shown and approved in the terminal. What matters for safety stays as designed: an
approval gives a signed token for one action on one incident, valid for one hour, and every write
tool checks it. Only the place where a person reads the report and answers is different.

## Consequences

- No Slack workspace, bot token or public endpoint is needed to run the project.
- FR-HL1 (message with buttons) and FR-HL5 (notify again after 30 minutes) are deferred. FR-HL2,
  FR-HL3 and FR-HL4 are built on the terminal.
- A Slack app can be added later next to `intake/show.py`; nothing else would change.
