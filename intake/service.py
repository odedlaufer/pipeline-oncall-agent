"""The on-call service: receives alerts and investigates them one at a time.

One at a time because a laptop runs one local model. The incidents table is the queue, so alerts
that arrive during an investigation, or while the service restarts, are not lost.
"""

from __future__ import annotations

import hmac
import json
import threading
import traceback
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

import psycopg
from starlette.applications import Starlette
from starlette.concurrency import run_in_threadpool
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from agent.schemas import Report
from intake.alerts import parse
from intake.store import Incident, Store

MAX_BODY = 64 * 1024
# Logs reach Loki some seconds after a run ends. Looking earlier finds nothing.
SETTLE = timedelta(seconds=30)


def _now() -> datetime:
    return datetime.now(UTC)


def say(text: str) -> None:
    print(f"{datetime.now():%H:%M:%S} {text}", flush=True)


def app(store: Store, token: str, wake: Callable[[], None] = lambda: None) -> Starlette:
    """The webhooks. Every request needs the shared token."""
    if len(token) < 16:
        raise ValueError("ONCALL_ALERT_TOKEN is missing or too short")

    async def receive(request: Request) -> Response:
        given = request.headers.get("authorization", "").removeprefix("Bearer ")
        if not hmac.compare_digest(given.encode(), token.encode()):
            return JSONResponse({"error": "wrong or missing token"}, 401)
        body = b""
        async for chunk in request.stream():
            body += chunk
            if len(body) > MAX_BODY:
                return JSONResponse({"error": "the alert is too large"}, 413)
        try:
            alert = parse(request.path_params["kind"], json.loads(body))
        except ValueError as e:
            return JSONResponse({"error": str(e)[:500]}, 422)
        try:
            incident, new = await run_in_threadpool(store.open_incident, alert, _now())
        except psycopg.OperationalError as e:
            return JSONResponse({"error": f"the database is not available: {e}"[:300]}, 503)
        say(f"alert: {alert.pipeline} {alert.run_id} -> {incident}{'' if new else ' (again)'}")
        if new:
            wake()
        return JSONResponse({"incident_id": incident, "new": new}, 202)

    async def health(_: Request) -> Response:
        return JSONResponse({"status": "ok"})

    return Starlette(
        routes=[
            Route("/alerts/{kind}", receive, methods=["POST"]),
            Route("/health", health),
        ]
    )


class Worker:
    """Investigates open incidents, oldest first, until it is stopped."""

    def __init__(
        self,
        store: Store,
        investigate: Callable[[Incident], Report],
        settle: timedelta = SETTLE,
        poll_s: float = 5,
    ) -> None:
        self.store = store
        self.investigate = investigate
        self.settle = settle
        self.poll_s = poll_s
        self._wake = threading.Event()
        self._stop = threading.Event()

    def wake(self) -> None:
        self._wake.set()

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()

    def step(self) -> bool:
        """Investigates one incident; False when there is none to investigate."""
        incident = self.store.claim(_now() - self.settle, _now())
        if incident is None:
            return False
        name = incident.incident_id
        say(f"investigating {name}")
        try:
            report = self.investigate(incident)
        except Exception as e:  # one bad incident must not stop the service
            traceback.print_exc()
            self.store.fail(incident, f"{type(e).__name__}: {e}", _now())
            say(f"{name}: the investigation failed: {type(e).__name__}: {e}"[:300])
            return True
        finding = report.finding
        result = finding.category.value if finding.category else report.reason
        say(f"{name}: {report.status}: {result} (make incident ID={name})")
        return True

    def run(self) -> None:
        if released := self.store.release():
            say(f"{released} interrupted investigation(s) start again")
        while not self._stop.is_set():
            try:
                busy = self.step()
            except psycopg.OperationalError as e:
                say(f"the database is not available: {e}"[:200])
                busy = False
            if not busy:
                self._wake.wait(self.poll_s)
                self._wake.clear()
