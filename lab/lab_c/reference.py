"""Fetch the zone lookup from the zone-reference API into raw.taxi_zones (the DAG's fetch task).

HTTP 429 is retried a few times, honouring Retry-After (capped), then fails with RateLimitError,
so a rate-limited day fails fast instead of retrying forever.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Callable
from pathlib import Path

import duckdb

from lab.lab_c.data import WAREHOUSE

API_URL = os.environ.get("LAB_C_API_URL", "http://localhost:58000")
MAX_ATTEMPTS = 3
MAX_WAIT_S = 5


class RateLimitError(RuntimeError):
    """The API still answers HTTP 429 after MAX_ATTEMPTS attempts."""


def _get(url: str) -> object:
    if not url.startswith(("http://", "https://")):
        raise ValueError(f"refusing non-http URL: {url}")
    with urllib.request.urlopen(urllib.request.Request(url), timeout=10) as resp:  # noqa: S310
        return json.load(resp)


def fetch_zones(
    api_url: str = API_URL,
    warehouse: Path = WAREHOUSE,
    sleep: Callable[[float], None] = time.sleep,
) -> int:
    url = f"{api_url}/v1/zones"
    payload: object = None
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            payload = _get(url)
            break
        except urllib.error.HTTPError as err:
            if err.code != 429:
                raise
            limit = err.headers.get("X-RateLimit-Limit", "?")
            print(
                f"HTTP 429 Too Many Requests from {url} (limit {limit} requests/min), "
                f"attempt {attempt}/{MAX_ATTEMPTS}",
                flush=True,
            )
            if attempt == MAX_ATTEMPTS:
                raise RateLimitError(
                    f"zone API {url} still returns HTTP 429 after {MAX_ATTEMPTS} attempts "
                    f"(limit {limit} requests/min)"
                ) from err
            sleep(min(MAX_WAIT_S, float(err.headers.get("Retry-After", "1"))))
    if not isinstance(payload, dict) or not payload.get("zones"):
        raise ValueError(f"zone API {url} returned no zones")
    rows = [
        (int(z["LocationID"]), z["Borough"], z["Zone"], z["service_zone"]) for z in payload["zones"]
    ]
    warehouse.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(warehouse)) as con:
        con.execute("CREATE SCHEMA IF NOT EXISTS raw")
        con.execute(
            "CREATE OR REPLACE TABLE raw.taxi_zones "
            "(LocationID BIGINT, Borough VARCHAR, Zone VARCHAR, service_zone VARCHAR)"
        )
        con.executemany("INSERT INTO raw.taxi_zones VALUES (?, ?, ?, ?)", rows)
    print(f"loaded {len(rows)} zones from {url}", flush=True)
    return len(rows)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["fetch"])
    parser.add_argument("--day", help="delivery day, for the log only")
    args = parser.parse_args(argv)
    if args.day:
        print(f"fetching zone reference for {args.day}", flush=True)
    fetch_zones()
    return 0


if __name__ == "__main__":
    sys.exit(main())
