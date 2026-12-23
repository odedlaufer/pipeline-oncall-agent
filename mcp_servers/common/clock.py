"""The time "now" for tools that look back from it ("the last 7 days"). Live servers use the real
clock; offline replay sets it to the incident's time, so the same windows find the same data."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime

Clock = Callable[[], datetime]


def utc_now() -> datetime:
    return datetime.now(UTC)
