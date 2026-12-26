Judge each candidate cause against the evidence, especially the results of its check. For each:

- id: the candidate's id
- reason: what the evidence shows about it, naming the ids of the tool results, in one or two sentences
- verdict: supports, refutes, or unclear when the evidence does not tell
- confidence: how likely it is the root cause now, from 0 to 1

A lookup that failed or found nothing is missing evidence, not proof of anything: a candidate that only such lookups speak about is unclear. A missing error message does not refute a cause either. Say refutes only when a result contradicts the candidate.

A candidate that only repeats the symptom, while another explains why it happened, is not the root cause.
