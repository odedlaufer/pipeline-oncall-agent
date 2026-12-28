"""Incidents, findings and tool calls in Postgres."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, cast

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from agent.schemas import Report
from intake.alerts import Alert
from sandbox.fix import Fix

SCHEMA = (Path(__file__).parent / "schema.sql").read_text()
SAME_ALERT = timedelta(minutes=15)  # FR-IN2
_STATUS = {"finding": "reported", "abstained": "abstained", "escalated": "escalated"}


@dataclass(frozen=True)
class Incident:
    incident_id: str
    alert: Alert


def incident_id(alert: Alert, opened_at: datetime) -> str:
    """Readable and unique: the run, and a hash of all that identifies this opening of it."""
    text = f"{alert.source}|{alert.pipeline}|{alert.run_id}|{opened_at.isoformat()}"
    unique = hashlib.sha256(text.encode()).hexdigest()[:8]
    return f"{alert.pipeline}-{alert.logical_date:%Y%m%d}-{unique}"


class Store:
    def __init__(self, dsn: str) -> None:
        self.dsn = dsn

    def _connect(self) -> psycopg.Connection[dict[str, Any]]:
        return cast(
            "psycopg.Connection[dict[str, Any]]",
            psycopg.connect(self.dsn, row_factory=dict_row, connect_timeout=10),
        )

    def migrate(self) -> None:
        with self._connect() as con:
            con.execute(SCHEMA.encode())

    def open_incident(self, alert: Alert, now: datetime) -> tuple[str, bool]:
        """(incident id, whether it is new). The same run within 15 minutes is the same incident."""
        key = [alert.source, alert.pipeline, alert.run_id]
        with self._connect() as con:
            # One at a time per run, so that two alerts at the same moment cannot both open one.
            con.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", ["|".join(key)])
            row = con.execute(
                "UPDATE incidents SET alerts = alerts + 1, updated_at = %s WHERE incident_id = ("
                "SELECT incident_id FROM incidents WHERE source = %s AND pipeline = %s "
                "AND run_id = %s AND opened_at > %s ORDER BY opened_at DESC LIMIT 1) "
                "RETURNING incident_id",
                [now, *key, now - SAME_ALERT],
            ).fetchone()
            if row:
                return str(row["incident_id"]), False
            new = incident_id(alert, now)
            con.execute(
                "INSERT INTO incidents (incident_id, source, pipeline, run_id, asset, alert, "
                "opened_at, updated_at) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
                [new, *key, alert.asset, Jsonb(alert.model_dump(mode="json")), now, now],
            )
            return new, True

    def unfinished(self) -> list[str]:
        """The incidents that still need a report, oldest first."""
        with self._connect() as con:
            rows = con.execute(
                "SELECT incident_id FROM incidents WHERE status IN ('open', 'investigating') "
                "ORDER BY opened_at"
            ).fetchall()
        return [r["incident_id"] for r in rows]

    def start(self, incident_id: str, now: datetime) -> Incident | None:
        """The incident, now marked as being investigated; None when it already has a result."""
        with self._connect() as con:
            row = con.execute(
                "UPDATE incidents SET status = 'investigating', updated_at = %s WHERE "
                "incident_id = %s AND status IN ('open', 'investigating') RETURNING alert",
                [now, incident_id],
            ).fetchone()
        return Incident(incident_id, Alert.model_validate(row["alert"])) if row else None

    def status(self, incident_id: str) -> str:
        with self._connect() as con:
            row = con.execute(
                "SELECT status FROM incidents WHERE incident_id = %s", [incident_id]
            ).fetchone()
        if row is None:
            raise LookupError(f"no incident {incident_id}")
        return str(row["status"])

    def save(
        self, incident: Incident, report: Report, calls: Iterable[dict[str, Any]], now: datetime
    ) -> None:
        """The report, the incident's new status and its tool calls, all or nothing."""
        f = report.finding
        with self._connect() as con:
            con.execute(
                "INSERT INTO findings (incident_id, version, category, location, confidence, "
                "summary, proposed_fix, prompt_version, report, created_at) SELECT %s, "
                "coalesce(max(version), 0) + 1, %s, %s, %s, %s, %s, %s, %s, %s "
                "FROM findings WHERE incident_id = %s",
                [
                    incident.incident_id,
                    f.category.value if f.category else None,
                    f.location,
                    f.confidence,
                    f.summary,
                    f.proposed_fix,
                    report.prompt_version,
                    Jsonb(report.model_dump(mode="json")),
                    now,
                    incident.incident_id,
                ],
            )
            con.execute(
                "UPDATE incidents SET status = %s, alert = %s, updated_at = %s, problem = NULL "
                "WHERE incident_id = %s",
                [
                    _STATUS[report.status],
                    Jsonb(incident.alert.model_dump(mode="json")),
                    now,
                    incident.incident_id,
                ],
            )
            with con.cursor() as cur:
                cur.executemany(
                    "INSERT INTO tool_calls (incident_id, server, tool, arguments_hash, "
                    "duration_ms, result_size, allowed, blocked_reason, error, details) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                    [
                        [
                            incident.incident_id,
                            *(c[k] for k in ("server", "tool", "arguments_hash", "duration_ms")),
                            *(c[k] for k in ("result_size", "allowed", "blocked_reason", "error")),
                            Jsonb({k: c[k] for k in ("redactions", "suspicious")}),
                        ]
                        for c in calls
                    ],
                )

    def fail(self, incident_id: str, problem: str, now: datetime) -> None:
        with self._connect() as con:
            con.execute(
                "UPDATE incidents SET status = 'failed', problem = %s, updated_at = %s "
                "WHERE incident_id = %s AND status IN ('open', 'investigating')",
                [problem[:1000], now, incident_id],
            )

    def save_fix(self, incident_id: str, fix: Fix, now: datetime) -> None:
        with self._connect() as con:
            con.execute(
                "INSERT INTO fixes (incident_id, status, reason, commit_id, title, patch, "
                "before_output, after_output, created_at) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) ON CONFLICT (incident_id) DO UPDATE "
                "SET (status, reason, commit_id, title, patch, before_output, after_output, "
                "created_at) = (EXCLUDED.status, EXCLUDED.reason, EXCLUDED.commit_id, "
                "EXCLUDED.title, EXCLUDED.patch, EXCLUDED.before_output, EXCLUDED.after_output, "
                "EXCLUDED.created_at)",
                [
                    incident_id,
                    *(fix.status, fix.reason, fix.commit, fix.title, fix.patch),
                    *(fix.before, fix.after, now),
                ],
            )

    def fix(self, incident_id: str) -> Fix | None:
        with self._connect() as con:
            row = con.execute(
                "SELECT status, reason, commit_id AS commit, title, patch, "
                "before_output AS before, after_output AS after FROM fixes WHERE incident_id = %s",
                [incident_id],
            ).fetchone()
        return Fix(**row) if row else None

    def save_decision(
        self, incident_id: str, decision: str, approver: str, now: datetime, token: str = ""
    ) -> None:
        with self._connect() as con:
            con.execute(
                "INSERT INTO approvals (incident_id, action, decision, approver, decided_at, "
                "signature) VALUES (%s, 'undo_commit', %s, %s, %s, %s)",
                [incident_id, decision, approver, now, token.rpartition(".")[2] or None],
            )

    def save_outcome(
        self, incident_id: str, status: str, detail: str, commit: str | None, now: datetime
    ) -> None:
        with self._connect() as con:
            con.execute(
                "INSERT INTO outcomes (incident_id, action, status, detail, commit_id, at) "
                "VALUES (%s, 'undo_commit', %s, %s, %s, %s)",
                [incident_id, status, detail[:1000], commit, now],
            )

    def outcome(self, incident_id: str) -> dict[str, Any] | None:
        """What came of the last decision: an outcome, a rejection, or None while it waits."""
        with self._connect() as con:
            return con.execute(
                "SELECT status, detail, at FROM outcomes WHERE incident_id = %(id)s UNION ALL "
                "SELECT 'rejected', 'by ' || approver, decided_at FROM approvals "
                "WHERE incident_id = %(id)s AND decision = 'rejected' ORDER BY at DESC LIMIT 1",
                {"id": incident_id},
            ).fetchone()

    def waiting(self) -> str | None:
        """The newest incident whose verified fix still waits for a decision."""
        with self._connect() as con:
            row = con.execute(
                "SELECT f.incident_id FROM fixes f WHERE f.status = 'verified' AND NOT EXISTS "
                "(SELECT 1 FROM approvals a WHERE a.incident_id = f.incident_id AND "
                "a.decision = 'rejected') AND NOT EXISTS (SELECT 1 FROM outcomes o WHERE "
                "o.incident_id = f.incident_id AND o.status IN ('healed', 'still_failing')) "
                "ORDER BY f.created_at DESC LIMIT 1"
            ).fetchone()
        return str(row["incident_id"]) if row else None

    def alert(self, incident_id: str) -> Alert:
        with self._connect() as con:
            row = con.execute(
                "SELECT alert FROM incidents WHERE incident_id = %s", [incident_id]
            ).fetchone()
        if row is None:
            raise LookupError(f"no incident {incident_id}")
        return Alert.model_validate(row["alert"])

    def latest(self, limit: int = 15) -> list[dict[str, Any]]:
        with self._connect() as con:
            return con.execute(
                "SELECT i.incident_id, i.status, i.alerts, i.opened_at, i.problem, f.category, "
                "f.confidence FROM incidents i LEFT JOIN LATERAL (SELECT category, confidence "
                "FROM findings WHERE incident_id = i.incident_id ORDER BY version DESC LIMIT 1) f "
                "ON true ORDER BY i.opened_at DESC LIMIT %s",
                [limit],
            ).fetchall()

    def report(self, incident_id: str) -> Report | None:
        with self._connect() as con:
            row = con.execute(
                "SELECT report FROM findings WHERE incident_id = %s ORDER BY version DESC LIMIT 1",
                [incident_id],
            ).fetchone()
        return Report.model_validate(row["report"]) if row else None


def tool_calls(lines: Iterable[str]) -> list[dict[str, Any]]:
    """The tool calls that the MCP servers logged, among everything else on their stderr."""
    calls = []
    for line in lines:
        if line.startswith('{"tool_call"'):
            calls.append(json.loads(line)["tool_call"])
    return calls
