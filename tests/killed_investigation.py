"""An investigation that stops in its third step and waits to be killed (tests/test_intake.py)."""

import asyncio
import contextlib
import os
import sys
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from unittest import mock

from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from temporalio.testing import ActivityEnvironment
from test_agent import Scripted

from gateway.client import Reply
from intake.store import Store
from sandbox.runner import Pipeline
from workflows.activities import Activities


@contextlib.contextmanager
def no_systems(folder: Path) -> Iterator[None]:
    """The MCP servers run as real processes, with nothing behind them."""
    missing = str(folder / "missing")
    names = ("WAREHOUSE_PATH", "LANDING_DIR", "DBT_PROJECT_DIR", "GIT_REPO", "DQ_RUN_RESULTS_DIR")
    env = dict.fromkeys(names, missing) | dict.fromkeys(
        ("AIRFLOW_URL", "LOKI_URL"), "http://127.0.0.1:9"
    )
    with mock.patch.dict(os.environ, env | {"AIRFLOW_VIEWER_PASSWORD": "x"}):
        yield


class Stuck(Scripted):
    def chat(self, model: str, messages: Any, schema: Any, seed: int, *_: Any) -> Reply:
        if "verdicts" in schema["properties"]:
            print("at the third step", flush=True)
            time.sleep(600)
        return super().chat(model, messages, schema, seed)


async def main(dsn: str, incident_id: str, folder: Path) -> None:
    async with AsyncPostgresSaver.from_conn_string(dsn) as saver:
        await saver.setup()
    run = {"tasks": [{"task_id": "dbt_build", "state": "failed"}]}
    nowhere = Pipeline(folder, folder, folder)
    activities = Activities(
        Store(dsn), Stuck(), lambda *_: run, folder, nowhere, list, lambda *_: ""
    )
    await ActivityEnvironment().run(activities.investigate, incident_id)


if __name__ == "__main__":
    with no_systems(Path(sys.argv[3])):
        asyncio.run(main(sys.argv[1], sys.argv[2], Path(sys.argv[3])))
