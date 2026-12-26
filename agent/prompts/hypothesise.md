List up to 3 different candidate root causes, the most likely first. For each:

- cause: what happened and why it leads to this error, in one or two sentences
- category: one of the categories below
- location: the one file with its commit (path@commit), table with its delivery day, or external system where the cause is
- confirms: what the evidence would show if this is the cause
- refutes: what the evidence would show if it is not
- confidence: from 0 to 1
- check: the one tool call that best tells whether it is the cause, and check_argument, its argument

Compare what changed since the last good run (commits, schema, deliveries) with what the error says. A change that explains the error is a better cause than the error itself. A change that cannot produce this error is not the cause, however recent it is. A tool that failed or found nothing is not a sign of any cause.

Categories:
{categories}

Checks:
{checks}
