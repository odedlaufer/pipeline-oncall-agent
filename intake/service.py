"""The on-call service: receives alerts and has Temporal run an investigation for each incident.

One investigation at a time, because a laptop runs one local model. Alerts that arrive meanwhile
wait in the incidents table and in Temporal, so neither a restart nor a crash loses them.
"""

from __future__ import annotations

import asyncio
import contextlib
import hmac
import json
import os
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from functools import partial

import psycopg
import uvicorn
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from starlette.applications import Starlette
from starlette.concurrency import run_in_threadpool
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route
from temporalio.client import Client
from temporalio.common import WorkflowIDConflictPolicy, WorkflowIDReusePolicy
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError
from temporalio.worker import Worker

from intake.alerts import parse
from intake.show import say
from intake.store import Store
from workflows.activities import Activities
from workflows.incident import TASK_QUEUE, InvestigateIncident

POLL_S = 30
MAX_BODY = 64 * 1024


def _now() -> datetime:
    return datetime.now(UTC)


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


async def connect() -> Client:
    address = os.environ.get("TEMPORAL_ADDRESS", "localhost:57233")
    return await Client.connect(address, namespace="oncall")


async def decide(client: Client, incident_id: str, token: str) -> None:
    """Hands a person's decision to the incident's workflow, which waits for it."""
    await client.get_workflow_handle(incident_id).signal(InvestigateIncident.decide, token)


async def _start(client: Client, incident_id: str) -> None:
    """Starts the incident's workflow, unless it already has one (FR-IN3)."""
    with contextlib.suppress(WorkflowAlreadyStartedError):
        await client.start_workflow(
            InvestigateIncident.run,
            incident_id,
            id=incident_id,
            task_queue=TASK_QUEUE,
            id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
            id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
        )


async def start_workflows(
    store: Store, start: Callable[[str], Awaitable[None]], wake: asyncio.Event
) -> None:
    """Gives every unfinished incident its workflow, at each alert and every POLL_S seconds.

    From the incidents table and not from the webhook, so that an alert is not lost when Temporal
    is down at that moment.
    """
    while True:
        try:
            for incident_id in await asyncio.to_thread(store.unfinished):
                await start(incident_id)
        except (psycopg.OperationalError, RPCError) as e:
            say(f"cannot start investigations now, will try again: {e}"[:200])
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(wake.wait(), POLL_S)
        wake.clear()


async def serve(store: Store, activities: Activities, token: str, host: str, port: int) -> None:
    """Webhooks and investigations in one process, until it is stopped."""
    wake = asyncio.Event()
    web = uvicorn.Server(
        uvicorn.Config(app(store, token, wake.set), host=host, port=port, log_level="warning")
    )
    client = await connect()
    async with AsyncPostgresSaver.from_conn_string(store.dsn) as saver:
        await saver.setup()
    worker = Worker(
        client,
        task_queue=TASK_QUEUE,
        workflows=[InvestigateIncident],
        activities=[
            activities.investigate,
            activities.try_fix,
            activities.give_up,
            activities.apply_fix,
        ],
        max_concurrent_activities=1,  # a laptop runs one local model
    )
    async with worker:
        starter = asyncio.create_task(start_workflows(store, partial(_start, client), wake))
        print(f"waiting for alerts on http://{host}:{port} (Ctrl+C stops)", flush=True)
        try:
            await web.serve()
        finally:
            starter.cancel()
