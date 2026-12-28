"""Asks a person about a verified fix, in the terminal (ADR-006)."""

from __future__ import annotations

import asyncio
import getpass
from collections.abc import Callable
from datetime import UTC, datetime

from temporalio.service import RPCError, RPCStatusCode

from actions.approval import check_switch, key, sign
from intake import service, show
from intake.store import Store

Send = Callable[[str, str], None]  # (incident id, token)


def send(incident_id: str, token: str) -> None:
    async def main() -> None:
        await service.decide(await service.connect(), incident_id, token)

    asyncio.run(main())


def approve(
    store: Store, wanted: str | None, read: Callable[[str], str] = input, send: Send = send
) -> int:
    """Shows the report and the fix, and signs what the person agrees to."""
    check_switch()
    secret = key()
    incident_id = wanted or store.waiting()
    report = store.report(incident_id) if incident_id else None
    fix = store.fix(incident_id) if incident_id else None
    if not incident_id or not report or not fix:
        print("no fix is waiting for a decision")
        return 1
    if fix.status != "verified" or not fix.commit or not fix.patch:
        print(f"{incident_id} has no verified fix ({fix.status}: {fix.reason})")
        return 1
    if (last := store.outcome(incident_id)) and last["status"] not in ("refused", "failed"):
        print(f"{incident_id} is decided already: {last['status']}, {last['detail']}")
        return 1
    run_id = store.alert(incident_id).run_id
    print(show.report(incident_id, report, fix, whole=True))
    question = f"\nUndo {fix.commit[:10]} in the pipeline and rerun {run_id}? (yes/no) "
    answer = read(question).strip().lower()
    if answer not in ("yes", "no"):
        print("nothing is decided; answer yes or no")
        return 1
    now, who = datetime.now(UTC), getpass.getuser()
    approved = answer == "yes"
    token = sign(incident_id, fix.commit, fix.patch, who, now, secret) if approved else ""
    try:
        send(incident_id, token)
    except RPCError as e:
        if e.status != RPCStatusCode.NOT_FOUND:
            raise
        print(f"{incident_id} no longer waits for a decision")
        return 1
    store.save_decision(incident_id, "approved" if approved else "rejected", who, now, token)
    print("approved; make oncall shows what happens" if approved else "rejected; nothing changes")
    return 0
