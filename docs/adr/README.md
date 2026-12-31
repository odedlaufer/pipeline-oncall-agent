# Architecture Decision Records

| ADR | Decision | Status |
| --- | --- | --- |
| [ADR-001](ADR-001-stack.md) | Stack: LangGraph, MCP, LiteLLM + Ollama, Temporal, Langfuse, LanceDB, Loki, Slack, GitHub | Accepted |
| [ADR-002](ADR-002-safety-model.md) | Safety model: read-only by default, approval tokens for writes, untrusted tool outputs, kill switch | Accepted |
| [ADR-003](ADR-003-evals-on-recorded-incidents.md) | Evaluation on recorded incidents, with a held-out split | Accepted |
| [ADR-004](ADR-004-one-agent-with-fixed-steps.md) | One agent with fixed steps | Accepted |
| [ADR-005](ADR-005-local-models.md) | Two local models | Accepted |
| [ADR-006](ADR-006-terminal-instead-of-slack.md) | Reports and approvals in the terminal instead of Slack | Accepted |
| [ADR-007](ADR-007-fix-by-undoing-the-commit.md) | A fix undoes the commit that broke the pipeline, proven in a sandbox | Accepted |
| [ADR-008](ADR-008-approved-fixes-in-the-local-repository.md) | An approved fix is committed to the pipeline's own repository | Accepted |
