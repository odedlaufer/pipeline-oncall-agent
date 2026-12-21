"""Mock zone-reference API: the external source Lab C's daily DAG calls for the zone lookup.

Standard library only (it runs in a plain Python image). GET /v1/zones serves the TLC zone lookup
as JSON. A per-minute quota comes from <data>/api/config.json ({"quota_per_minute": N}), which the
rate-limit fault writes; without the file there is no limit. Over the quota it answers like a real
provider: HTTP 429 with Retry-After and X-RateLimit-* headers.
"""

from __future__ import annotations

import csv
import json
import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

DATA_DIR = Path(os.environ.get("LAB_C_DATA_DIR", "data/lab_c"))
RETRY_AFTER_S = 2


class MinuteWindow:
    """Requests counted per wall-clock minute."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._minute = -1
        self._count = 0

    def take(self, quota: int | None) -> bool:
        """Count a request; False if it is over the quota for this minute."""
        with self._lock:
            minute = int(time.time() // 60)
            if minute != self._minute:
                self._minute, self._count = minute, 0
            if quota is not None and self._count >= quota:
                return False
            self._count += 1
            return True


def quota(data_dir: Path) -> int | None:
    path = data_dir / "api" / "config.json"
    if not path.exists():
        return None
    value = json.loads(path.read_text()).get("quota_per_minute")
    return None if value is None else int(value)


def zones(data_dir: Path) -> list[dict[str, str]]:
    with (data_dir / "source" / "taxi_zone_lookup.csv").open(newline="") as f:
        return list(csv.DictReader(f))


def make_handler(data_dir: Path, window: MinuteWindow) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        def _send(self, code: int, body: Any, headers: dict[str, str] | None = None) -> None:
            raw = json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            for name, value in (headers or {}).items():
                self.send_header(name, value)
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            if self.path == "/health":
                self._send(200, {"ok": True})
            elif self.path == "/v1/zones":
                limit = quota(data_dir)
                if window.take(limit):
                    self._send(200, {"zones": zones(data_dir)})
                else:
                    self._send(
                        429,
                        {"error": "rate limit exceeded", "limit_per_minute": limit},
                        {
                            "Retry-After": str(RETRY_AFTER_S),
                            "X-RateLimit-Limit": str(limit),
                            "X-RateLimit-Remaining": "0",
                        },
                    )
            else:
                self._send(404, {"error": "not found"})

        def log_message(self, format: str, *args: Any) -> None:
            print(f"{self.address_string()} {format % args}", file=sys.stdout, flush=True)

    return Handler


def serve(port: int = 8000, data_dir: Path = DATA_DIR) -> ThreadingHTTPServer:
    return ThreadingHTTPServer(("0.0.0.0", port), make_handler(data_dir, MinuteWindow()))  # noqa: S104


if __name__ == "__main__":
    server = serve(int(os.environ.get("PORT", "8000")))
    print(f"zone-reference API on :{server.server_address[1]}, data {DATA_DIR}", flush=True)
    server.serve_forever()
