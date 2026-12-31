# ADR-005: Two local models

Status: Accepted (written down 2026-12-31)

## Context

The project may not cost money, and Docker has 6 GB of memory on the laptop it runs on.

## Decision

qwen3 4B reads the alert, and qwen3 8B does the steps that need judgement. Both run in Ollama, outside
Docker. `gateway/routing.yaml` sets the model of each step, and the code knows only the names
`local-small` and `local-mid`.

## Consequences

- Nothing leaves the machine, and an investigation costs only its 40 seconds.
- The models are weak: wording can be loose, and prompts have to stay small.
- Only this pair was measured. A hosted model can be added in `gateway/litellm.yaml`, but how much
  better it would be is not known.
