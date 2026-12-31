"""One incident from start to end, for a person watching (make demo).

Breaks the lab's pipeline with a real commit, lets the on-call service find out why, and asks for
the approval. The service is told nothing about the fault: it gets Airflow's alert, like any other.
"""

from __future__ import annotations

import contextlib
import re
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Iterator
from datetime import UTC, date, datetime, timedelta

from actions.approval import check_switch, key
from intake.approve import approve
from intake.show import report, say
from intake.store import SAME_ALERT, Store
from lab.faults.code_regression import ZoneIdNarrowed
from lab.lab_c.reset import BASELINE_DAYS
from lab.scenarios.runner import break_pipeline

HEALTH = "http://127.0.0.1:58100/health"
FIRST_DAY = date.fromisoformat(BASELINE_DAYS[-1]) + timedelta(days=2)
LAST_DAY = date(2024, 1, 31)
_HINT = re.compile(r" \(make [^)]*\)")  # what to type, when the demo does it itself


class DemoError(RuntimeError):
    """The demo cannot go on; str(error) says why."""


def free_day(run_ids: set[str]) -> str:
    """A day without a recent incident: a second alert for the same run would join the first."""
    day = FIRST_DAY
    while day <= LAST_DAY:
        if f"manual__{day}" not in run_ids:
            return day.isoformat()
        day += timedelta(days=1)
    raise DemoError("every day of the month was used in the last 15 minutes")


def recent_runs(store: Store, now: datetime) -> set[str]:
    rows = store.latest(limit=100)
    recent = [r["incident_id"] for r in rows if r["opened_at"] > now - SAME_ALERT - SAME_ALERT / 3]
    return {store.alert(i).run_id for i in recent}


def answers() -> bool:
    try:
        with urllib.request.urlopen(HEALTH, timeout=2) as response:
            return bool(response.status == 200)
    except (urllib.error.URLError, OSError):
        return False


def _echo(process: subprocess.Popen[str]) -> None:
    assert process.stdout  # noqa: S101 - it is a pipe
    for line in process.stdout:
        print(_HINT.sub("", line), end="", flush=True)


@contextlib.contextmanager
def service() -> Iterator[Callable[[], bool]]:
    """The on-call service: the one that runs already, or one for the time of the demo. Gives a
    function that says whether it is still there."""
    if answers():
        say("using the on-call service that is running already")
        yield answers
        return
    process = subprocess.Popen(
        [sys.executable, "-m", "intake", "serve"],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    threading.Thread(target=_echo, args=[process], daemon=True).start()
    try:
        wait(answers, 60, "the on-call service to start", lambda: process.poll() is None)
        yield lambda: process.poll() is None
    finally:
        process.terminate()
        with contextlib.suppress(subprocess.TimeoutExpired):
            process.wait(15)
        if process.poll() is None:
            process.kill()


def wait[T](
    found: Callable[[], T | None],
    timeout_s: float,
    what: str,
    alive: Callable[[], bool] = lambda: True,
    poll_s: float = 1,
) -> T:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if value := found():
            return value
        if not alive():
            raise DemoError("the on-call service stopped; its last lines say why")
        time.sleep(poll_s)
    raise DemoError(f"gave up waiting for {what}")


def follow(
    store: Store, run_id: str, since: datetime, alive: Callable[[], bool], poll_s: float = 1
) -> int:
    """From the alert to the end. Zero when the pipeline works again."""

    def opened() -> str | None:
        return next(
            (
                str(row["incident_id"])
                for row in store.latest()
                if row["opened_at"] >= since and store.alert(row["incident_id"]).run_id == run_id
            ),
            None,
        )

    def investigated() -> str | None:
        status = store.status(incident)
        if status in ("open", "investigating") or (
            status == "reported" and not store.fix(incident)
        ):
            return None
        return status

    incident = wait(opened, 180, "Airflow's alert", alive, poll_s)
    wait(investigated, 25 * 60, "the report", alive, poll_s)
    fix = store.fix(incident)
    if fix is None or fix.status != "verified":
        found = store.report(incident)
        print(report(incident, found, fix) if found else f"{incident} has no report")
        say("no proven fix this time. The pipeline is still broken: make lab-c-reset repairs it")
        return 1
    said = ""

    def ask(question: str) -> str:
        nonlocal said
        while said not in ("yes", "no"):
            said = input(question).strip().lower()
        return said

    print()
    if approve(store, incident, ask):
        return 1  # it says why
    if said == "no":
        say("the pipeline is still broken: make lab-c-reset repairs it")
        return 0
    outcome = wait(lambda: store.outcome(incident), 15 * 60, "the rerun", alive, poll_s)
    if outcome["status"] != "healed":
        say(f"{outcome['status']}: {outcome['detail']}. make lab-c-reset repairs the pipeline")
        return 1
    say("the pipeline works again")
    return 0


def demo(store: Store) -> int:
    check_switch()
    key()
    store.migrate()
    started = datetime.now(UTC)
    day = free_day(recent_runs(store, started))
    try:
        with service() as alive:
            say(f"breaking the pipeline: one good run, then a bad commit and the run of {day}")
            break_pipeline(ZoneIdNarrowed(day), day)
            say("the run failed. The agent is not told why")
            return follow(store, f"manual__{day}", started, alive)
    except DemoError as e:
        print(f"FAILED: {e}")
        return 1
