# Architecture Decision Records

| ADR | Decision | Status |
| --- | --- | --- |
| [ADR-001](ADR-001-stack.md) | Stack: LangGraph, MCP, LiteLLM + Ollama, Temporal, Langfuse, LanceDB, Loki, Slack, GitHub | Accepted |
| [ADR-002](ADR-002-safety-model.md) | Safety model: read-only by default, approval tokens for writes, untrusted tool outputs, kill switch | Accepted |
| ADR-003 | Evals in replay mode with a strict held-out split | Accepted (to be written in Phase 2) |
| ADR-004 | Agent topology (single agent vs planner + specialists) | Pending (Phase 6 ablation) |
| ADR-005 | Default models per node | Pending (Phase 0-3 measurements) |
| [ADR-006](ADR-006-terminal-instead-of-slack.md) | Reports and approvals in the terminal instead of Slack | Accepted |
| [ADR-007](ADR-007-fix-by-undoing-the-commit.md) | A fix undoes the commit that broke the pipeline, proven in a sandbox | Accepted |
| [ADR-008](ADR-008-approved-fixes-in-the-local-repository.md) | An approved fix is committed to the pipeline's own repository | Accepted |
