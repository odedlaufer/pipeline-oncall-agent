-- The oncall schema (PRD section 5). Applied at every start, so every statement can run again.
CREATE TABLE IF NOT EXISTS incidents (
    incident_id text PRIMARY KEY,
    source text NOT NULL,
    pipeline text NOT NULL,
    run_id text NOT NULL,
    asset text,
    status text NOT NULL DEFAULT 'open'
        CHECK (status IN ('open', 'investigating', 'reported', 'abstained', 'escalated', 'failed')),
    alert jsonb NOT NULL,
    alerts integer NOT NULL DEFAULT 1,
    opened_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    problem text
);
CREATE INDEX IF NOT EXISTS incidents_by_run ON incidents (source, pipeline, run_id, opened_at);
CREATE INDEX IF NOT EXISTS incidents_by_status ON incidents (status, opened_at);

CREATE TABLE IF NOT EXISTS findings (
    incident_id text NOT NULL REFERENCES incidents,
    version integer NOT NULL,
    category text,
    location text,
    confidence double precision NOT NULL,
    summary text NOT NULL,
    proposed_fix text,
    prompt_version text NOT NULL,
    report jsonb NOT NULL,
    created_at timestamptz NOT NULL,
    PRIMARY KEY (incident_id, version)
);

CREATE TABLE IF NOT EXISTS tool_calls (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    incident_id text NOT NULL REFERENCES incidents,
    server text NOT NULL,
    tool text NOT NULL,
    arguments_hash text NOT NULL,
    duration_ms integer NOT NULL,
    result_size integer NOT NULL,
    allowed boolean NOT NULL,
    blocked_reason text,
    error text,
    details jsonb NOT NULL
);
CREATE INDEX IF NOT EXISTS tool_calls_by_incident ON tool_calls (incident_id);

-- What was tried as a fix, in the sandbox. Only a verified one may be offered for approval.
CREATE TABLE IF NOT EXISTS fixes (
    incident_id text PRIMARY KEY REFERENCES incidents,
    status text NOT NULL,
    reason text NOT NULL,
    commit_id text,
    title text,
    patch text,
    before_output text,
    after_output text,
    created_at timestamptz NOT NULL
);

-- What a person decided about a verified fix, and what came of it. Never changed, only added to.
CREATE TABLE IF NOT EXISTS approvals (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    incident_id text NOT NULL REFERENCES incidents,
    action text NOT NULL,
    decision text NOT NULL CHECK (decision IN ('approved', 'rejected')),
    approver text NOT NULL,
    decided_at timestamptz NOT NULL,
    signature text
);

CREATE TABLE IF NOT EXISTS outcomes (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    incident_id text NOT NULL REFERENCES incidents,
    action text NOT NULL,
    status text NOT NULL,  -- healed, still_failing, refused or failed
    detail text NOT NULL,
    commit_id text,
    at timestamptz NOT NULL
);
