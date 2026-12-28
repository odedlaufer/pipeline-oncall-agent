"""Tells the on-call agent about every failed DAG run (FR-IN1).

A listener, not a callback in each DAG: it also covers runs that failed without a failed task, such
as a timeout, and no DAG has to know about it. It can never delay or fail the scheduler: the alert
is sent from a thread, and a problem is only logged. Without ONCALL_ALERT_TOKEN it does nothing.
"""

from __future__ import annotations

import json
import logging
import os
import sys
import threading
import urllib.request
from typing import Any

from airflow.listeners import hookimpl
from airflow.plugins_manager import AirflowPlugin

log = logging.getLogger("oncall_alerts")
TRIES = 3
TIMEOUT_S = 5


def _send(url: str, token: str, alert: dict[str, Any]) -> None:
    for attempt in range(1, TRIES + 1):
        try:
            request = urllib.request.Request(  # noqa: S310 - the URL is this deployment's own
                url,
                data=json.dumps(alert).encode(),
                headers={"Content-Type": "application/json", "Authorization": f"Bearer {token}"},
            )
            with urllib.request.urlopen(request, timeout=TIMEOUT_S):  # noqa: S310
                return
        except OSError as e:
            log.warning("on-call alert %s of %s not delivered: %s", attempt, TRIES, e)


@hookimpl
def on_dag_run_failed(dag_run: Any, msg: str) -> None:
    url, token = os.environ.get("ONCALL_ALERT_URL"), os.environ.get("ONCALL_ALERT_TOKEN")
    if not url or not token:
        return
    try:
        when = dag_run.logical_date or dag_run.run_after
        alert = {
            "dag_id": dag_run.dag_id,
            "run_id": dag_run.run_id,
            "logical_date": when.isoformat(),
            "state": "failed",
        }
        threading.Thread(target=_send, args=(url, token, alert), daemon=True).start()
    except Exception:
        log.exception("on-call alert not sent")


class OncallAlerts(AirflowPlugin):
    name = "oncall_alerts"
    listeners = [sys.modules[__name__]]  # noqa: RUF012 - the attribute Airflow reads
