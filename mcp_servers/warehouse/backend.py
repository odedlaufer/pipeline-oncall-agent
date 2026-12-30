"""What warehouse-mcp's tools read: a live DuckDB warehouse (a replay backend comes later)."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any, Protocol

import duckdb

from mcp_servers.common.platform import LAB_C, Platform
from mcp_servers.warehouse import readonly
from mcp_servers.warehouse.readonly import TIMEOUT_S
from mcp_servers.warehouse.sql_guard import Policy, SqlBlocked, guard

_TABLE_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$")
MAX_SAMPLE = 50


class NotFound(LookupError):
    """An allowed request for something the warehouse does not have: a miss, not a violation."""


class Backend(Protocol):
    def describe_table(self, table: str) -> dict[str, Any]: ...
    def sample_rows(self, table: str, n: int) -> dict[str, Any]: ...
    def run_sql(self, sql: str) -> dict[str, Any]: ...
    def compare_schema(self, table: str, t1: str, t2: str) -> dict[str, Any]: ...


def _rows(rows: list[tuple[Any, ...]]) -> list[list[Any]]:
    return [list(r) for r in rows]


@dataclass
class DuckDBBackend:
    warehouse: Path
    # Tables whose schema history is kept as daily landing partitions (delivery_date=YYYY-MM-DD).
    landing: dict[str, Path] = field(default_factory=dict)
    timeout_s: float = TIMEOUT_S
    platform: Platform = LAB_C

    def _policy(self, con: duckdb.DuckDBPyConnection) -> Policy:
        catalog = str(con.execute("SELECT current_database()").fetchall()[0][0])
        return readonly.policy(catalog, self.platform)

    def _resolve(self, con: duckdb.DuckDBPyConnection, table: str) -> tuple[str, str]:
        """(schema, name) of a table. SqlBlocked when the guard does not allow it, NotFound when
        it does not exist. A name without a schema is looked up in all allowed ones, the default
        first, like the other servers do."""
        if not _TABLE_NAME.match(table):
            raise SqlBlocked(f"not a table name: {table!r}; use schema.table")
        policy = self._policy(con)
        if "." not in table:
            others = sorted(policy.schemas - {policy.default_schema})
            for schema in (policy.default_schema, *others):
                if self._exists(con, schema, table):
                    table = f"{schema}.{table}"
                    break
        # Safe to format: the name is only letters, digits, underscores and one dot.
        guarded = guard(f"SELECT * FROM {table}", policy)  # noqa: S608
        schema, name = guarded.tables[0].split(".", 1)
        if not self._exists(con, schema, name):
            raise NotFound(f"table {schema}.{name} does not exist")
        return schema, name

    def _exists(self, con: duckdb.DuckDBPyConnection, schema: str, name: str) -> bool:
        return bool(
            con.execute(
                "SELECT count(*) FROM information_schema.tables WHERE table_catalog = "
                "current_database() AND table_schema = ? AND lower(table_name) = lower(?)",
                [schema, name],
            ).fetchall()[0][0]
        )

    def describe_table(self, table: str) -> dict[str, Any]:
        with readonly.connect(self.warehouse) as con:
            schema, name = self._resolve(con, table)
            columns = con.execute(
                "SELECT column_name, data_type, is_nullable FROM information_schema.columns "
                "WHERE table_catalog = current_database() AND table_schema = ? AND table_name = ? "
                "ORDER BY ordinal_position",
                [schema, name],
            ).fetchall()
            count_sql = guard(f"SELECT count(*) FROM {schema}.{name}", self._policy(con)).sql  # noqa: S608
            rows = readonly.execute(con, count_sql, self.timeout_s)[1][0][0]
        return {
            "table": f"{schema}.{name}",
            "row_count": rows,
            "columns": [{"name": c, "type": t, "nullable": n == "YES"} for c, t, n in columns],
        }

    def sample_rows(self, table: str, n: int) -> dict[str, Any]:
        n = max(1, min(n, MAX_SAMPLE))
        with readonly.connect(self.warehouse) as con:
            schema, name = self._resolve(con, table)
            # A fixed seed keeps samples the same between runs.
            sql = guard(
                f"SELECT * FROM {schema}.{name} USING SAMPLE reservoir({n} ROWS) REPEATABLE (7)",  # noqa: S608
                self._policy(con),
            ).sql
            columns, rows = readonly.execute(con, sql, self.timeout_s)
        return {"table": f"{schema}.{name}", "columns": list(columns), "rows": _rows(rows)}

    def run_sql(self, sql: str) -> dict[str, Any]:
        result = readonly.run_readonly_sql(self.warehouse, sql, self.timeout_s, self.platform)
        return {
            "sql": result.sql,
            "notes": list(result.notes),
            "columns": list(result.columns),
            "row_count": len(result.rows),
            "rows": _rows(result.rows),
        }

    def compare_schema(self, table: str, t1: str, t2: str) -> dict[str, Any]:
        key = table.lower() if "." in table else f"main.{table.lower()}"
        if key not in self.landing:
            kept = ", ".join(sorted(self.landing)) or "none"
            raise NotFound(f"no schema history for {table}; kept for: {kept}")
        days = []
        for value in (t1, t2):
            try:
                days.append(date.fromisoformat(value).isoformat())
            except ValueError as e:
                raise SqlBlocked(f"t1 and t2 must be dates (YYYY-MM-DD), got {value!r}") from e
        schemas = [self._landing_schema(self.landing[key], d) for d in days]
        before, after = (dict(s) for s in schemas)
        return {
            "table": key,
            "source": "daily landing partitions",
            "t1": days[0],
            "t2": days[1],
            "t1_found": bool(before),
            "t2_found": bool(after),
            "added": [{"name": c, "type": after[c]} for c in after if c not in before],
            "removed": [{"name": c, "type": before[c]} for c in before if c not in after],
            "type_changed": [
                {"name": c, "from": before[c], "to": after[c]}
                for c in before
                if c in after and before[c] != after[c]
            ],
        }

    @staticmethod
    def _landing_schema(landing_dir: Path, day: str) -> list[tuple[str, str]]:
        files = sorted((landing_dir / f"delivery_date={day}").glob("*.parquet"))
        if not files:
            return []
        # Trusted code reading a path built from a validated date; the agent's SQL never gets here.
        with duckdb.connect() as con:
            rows = con.execute(
                "DESCRIBE SELECT * FROM read_parquet(?, hive_partitioning = false)",
                [[str(f) for f in files]],
            ).fetchall()
        return [(str(r[0]), str(r[1])) for r in rows]
