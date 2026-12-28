"""Reruns a failed run. Uses Airflow's admin login, which nothing else in the service has."""

from __future__ import annotations

import time
import urllib.error
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from mcp_servers.orchestrator.adapters import AirflowAdapter, OrchestratorError

FINAL = ("success", "failed")


@dataclass
class AirflowOperator(AirflowAdapter):
    poll_s: float = 3

    def _wait(self, what: str, done: Any, timeout_s: float) -> None:
        deadline = time.monotonic() + timeout_s
        while not done():
            if time.monotonic() > deadline:
                raise OrchestratorError(f"timed out waiting for {what}")
            time.sleep(self.poll_s)

    def wait_for_code(self, pipeline: str, dag_file: Path, timeout_s: float = 180) -> None:
        """Until Airflow has read the file as it is now: it looks for changes every 30 seconds."""
        wanted = dag_file.read_text().strip()
        self._wait(
            "Airflow to load the changed DAG",
            lambda: str(self.get_definition(pipeline)["source"]).strip() == wanted,
            timeout_s,
        )

    def rerun(self, pipeline: str, run_id: str, timeout_s: float = 600) -> str:
        """Runs all tasks of the run again with the current code; returns the state it ends in."""
        path = f"/api/v2/dags/{self._dag(pipeline)}/dagRuns/{run_id}"
        if self._get(path)["state"] in FINAL:
            body = {"dry_run": False, "only_failed": False, "run_on_latest_version": True}
            try:
                self._send("POST", f"{path}/clear", body, token=self._token)
            except urllib.error.URLError as e:
                raise OrchestratorError(f"Airflow did not rerun {run_id}: {e}") from e
        # Otherwise it is running already: an earlier attempt was interrupted while it waited.
        self._wait("the rerun", lambda: self._get(path)["state"] in FINAL, timeout_s)
        return str(self._get(path)["state"])
