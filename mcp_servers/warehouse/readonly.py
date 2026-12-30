"""Runs guarded SQL on DuckDB with a locked-down, read-only connection (SAFE-1, SAFE-2).

The connection is a second layer under the SQL guard: it is opened read-only, cannot touch files
or extensions, and its configuration is locked, so a query that got past the guard still could not
write, read the file system or change a setting. Each query is interrupted after the timeout.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb

from mcp_servers.common.platform import LAB_C, Platform
from mcp_servers.warehouse.sql_guard import Policy, guard

TIMEOUT_S = 30.0
LOCKED_CONFIG: dict[str, str | bool | int | float | list[str]] = {
    "enable_external_access": False,
    "autoinstall_known_extensions": False,
    "autoload_known_extensions": False,
    # In parallel, rows without ORDER BY come back in a different order each time, and a replayed
    # incident has to give the same evidence every time.
    "threads": 1,
    "lock_configuration": True,
}


class SqlTimeout(TimeoutError):
    pass


@dataclass(frozen=True)
class Result:
    sql: str
    columns: tuple[str, ...]
    rows: list[tuple[Any, ...]]
    tables: tuple[str, ...]
    notes: tuple[str, ...]


def connect(warehouse: Path) -> duckdb.DuckDBPyConnection:
    if not warehouse.is_file():
        raise FileNotFoundError(f"warehouse not found: {warehouse}")
    return duckdb.connect(str(warehouse), read_only=True, config=LOCKED_CONFIG)


def execute(
    con: duckdb.DuckDBPyConnection, sql: str, timeout_s: float = TIMEOUT_S
) -> tuple[tuple[str, ...], list[tuple[Any, ...]]]:
    """Runs sql, interrupting it after timeout_s. Call guard() first: this does not check sql."""
    timer = threading.Timer(timeout_s, con.interrupt)
    timer.start()
    try:
        cursor = con.execute(sql)
        rows = cursor.fetchall()
    except duckdb.InterruptException as e:
        raise SqlTimeout(f"query stopped after {timeout_s:g} s") from e
    finally:
        timer.cancel()
    columns = tuple(d[0] for d in cursor.description or [])
    return columns, rows


def policy(catalog: str, platform: Platform) -> Policy:
    return Policy(catalog, frozenset(platform.schemas), platform.default_schema)


def run_readonly_sql(
    warehouse: Path, sql: str, timeout_s: float = TIMEOUT_S, platform: Platform = LAB_C
) -> Result:
    """Guards sql (SqlBlocked if not allowed), then runs it read-only (SqlTimeout if too slow)."""
    with connect(warehouse) as con:
        catalog = str(con.execute("SELECT current_database()").fetchall()[0][0])
        guarded = guard(sql, policy(catalog, platform))
        columns, rows = execute(con, guarded.sql, timeout_s)
    return Result(guarded.sql, columns, rows, guarded.tables, guarded.notes)
