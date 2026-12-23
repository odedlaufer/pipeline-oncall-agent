"""Scopes the agent's LogQL to this lab's streams and bounds its time range."""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta

from mcp_servers.common.tools import Blocked

MAX_WINDOW = timedelta(hours=24)
MAX_LOOKBACK = timedelta(days=7)  # Loki's retention
_MATCHER = re.compile(r'\s*([A-Za-z_][A-Za-z0-9_]*)\s*(=~|!~|!=|=)\s*"((?:[^"\\]|\\.)*)"\s*')
_DURATION = re.compile(r"^(\d+)([smhd])$")
_UNITS = {"s": "seconds", "m": "minutes", "h": "hours", "d": "days"}
_VALUE = re.compile(r"^[A-Za-z0-9_.:+\-]{1,250}$")


def _selector_end(query: str) -> int:
    in_string = escaped = False
    for i, ch in enumerate(query):
        if escaped:
            escaped = False
        elif ch == "\\":
            escaped = True
        elif ch == '"':
            in_string = not in_string
        elif ch == "}" and not in_string:
            return i
    raise Blocked("the stream selector is not closed with }")


def parse_selector(query: str) -> tuple[list[tuple[str, str, str]], str]:
    """(label, operator, value) matchers of a log query's stream selector, and the rest of it.

    Only log queries are accepted: they start with a stream selector such as {job="airflow"}.
    """
    query = query.strip()
    if not query.startswith("{"):
        raise Blocked(
            'use a log query that starts with a stream selector, e.g. {job="airflow"} |= "error"'
        )
    end = _selector_end(query)
    body, rest = query[1:end], query[end + 1 :]
    matchers, pos = [], 0
    while pos < len(body):
        m = _MATCHER.match(body, pos)
        if not m:
            raise Blocked(f"could not read the stream selector near: {body[pos : pos + 40]!r}")
        matchers.append((m.group(1), m.group(2), m.group(3)))
        pos = m.end()
        if pos < len(body):
            if body[pos] != ",":
                raise Blocked("separate label matchers with commas")
            pos += 1
    return matchers, rest


def scope(query: str, forced: dict[str, str]) -> str:
    """The query with forced label matchers in its stream selector (replacing any the agent set)."""
    matchers, rest = parse_selector(query)
    kept = [f'{k}{op}"{v}"' for k, op, v in matchers if k not in forced]
    kept += [f'{k}="{v}"' for k, v in forced.items()]
    return "{" + ", ".join(kept) + "}" + rest


def label_value(name: str, value: str) -> str:
    """A label value the server puts in a selector itself (run ids, task ids)."""
    if not _VALUE.match(value):
        raise Blocked(f"{name} may contain only letters, digits and _ . : + -")
    return value


def parse_time(value: str | None, now: datetime, default: datetime) -> datetime:
    """An ISO-8601 time, a duration back from now (30m, 2h, 1d), or the default."""
    if not value:
        return default
    m = _DURATION.match(value.strip())
    if m:
        return now - timedelta(**{_UNITS[m.group(2)]: int(m.group(1))})
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError as e:
        raise Blocked(f"times are ISO-8601 or a duration like 30m, 2h, 1d; got {value!r}") from e
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def window(
    start: str | None, end: str | None, now: datetime | None = None
) -> tuple[datetime, datetime]:
    """(start, end) of a query: end defaults to now and start to an hour before end."""
    now = now or datetime.now(UTC)
    t1 = parse_time(end, now, now)
    t0 = parse_time(start, now, t1 - timedelta(hours=1))
    if t0 >= t1:
        raise Blocked("start must be before end")
    if t1 - t0 > MAX_WINDOW:
        raise Blocked("the time range can be at most 24 hours; narrow start and end")
    if t0 < now - MAX_LOOKBACK:
        raise Blocked("logs are kept for 7 days; start is earlier than that")
    return t0, t1
