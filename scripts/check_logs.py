"""Smoke check: a log line pushed to Loki can be found again with LogQL."""

from __future__ import annotations

import json
import os
import secrets
import sys
import time
import urllib.parse
import urllib.request
from typing import Any

LOKI_URL = os.environ.get("LOKI_URL", "http://localhost:53100")


def _request(url: str, body: dict[str, Any] | None = None) -> Any:
    if not url.startswith(("http://", "https://")):
        raise ValueError(f"refusing non-http URL: {url}")
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(  # noqa: S310 - scheme validated above
        url, data=data, headers={"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(req, timeout=30) as resp:  # noqa: S310 - scheme validated above
        raw = resp.read()
    return json.loads(raw) if raw else None


def main() -> int:
    nonce = secrets.token_hex(4)
    now_ns = time.time_ns()
    line = f"smoke check nonce={nonce}"
    stream = {"stream": {"job": "oncall-smoke"}, "values": [[str(now_ns), line]]}
    _request(f"{LOKI_URL}/loki/api/v1/push", {"streams": [stream]})

    params = {
        "query": f'{{job="oncall-smoke"}} |= "{nonce}"',
        "start": str(now_ns - 60_000_000_000),
        "end": str(now_ns + 60_000_000_000),
        "limit": "10",
    }
    url = f"{LOKI_URL}/loki/api/v1/query_range?{urllib.parse.urlencode(params)}"
    for _ in range(20):
        streams = _request(url)["data"]["result"]
        if streams:
            print(f"OK: found via LogQL: {streams[0]['values'][0][1]}")
            return 0
        time.sleep(1)
    print("FAIL: pushed line not found in Loki")
    return 1


if __name__ == "__main__":
    sys.exit(main())
