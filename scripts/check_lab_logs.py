"""Phase 0 gate: Lab C (Airflow) task logs are searchable in Loki by run and task."""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.parse
import urllib.request
from typing import Any

LOKI_URL = os.environ.get("LOKI_URL", "http://localhost:53100")
QUERY = '{job="airflow", lab="lab-c"}'
WINDOW_NS = 24 * 3600 * 10**9


def _get(url: str) -> Any:
    if not url.startswith(("http://", "https://")):
        raise ValueError(f"refusing non-http URL: {url}")
    req = urllib.request.Request(url)  # noqa: S310 - scheme validated above
    with urllib.request.urlopen(req, timeout=30) as resp:  # noqa: S310 - scheme validated above
        return json.load(resp)


def main() -> int:
    now = time.time_ns()
    params = {"query": QUERY, "start": str(now - WINDOW_NS), "end": str(now), "limit": "5000"}
    data = _get(f"{LOKI_URL}/loki/api/v1/query_range?{urllib.parse.urlencode(params)}")
    streams = data["data"]["result"]
    lines = sum(len(s["values"]) for s in streams)
    if not lines:
        print(f"FAIL: no log lines for {QUERY} in the last 24h")
        return 1
    print(f"OK: {lines} lines in {len(streams)} streams for {QUERY}")
    for labels in sorted(
        {(s["stream"].get("run_id", ""), s["stream"].get("task_id", "")) for s in streams}
    ):
        print(f"  run_id={labels[0]} task_id={labels[1]}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
