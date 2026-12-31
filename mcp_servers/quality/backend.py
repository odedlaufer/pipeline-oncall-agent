"""What quality-mcp reads on a platform that uses dbt (FR-MCP4).

- dbt test and model results, from the run_results.json files the DAG archives after each build;
  each test is mapped to its asset through the dbt manifest (the lineage graph);
- data contract results per delivery day, on a platform with contracts;
- quarantined rows and their reasons, on a platform with a quarantine table.
The warehouse is read on the same locked-down, read-only connection as warehouse-mcp.
"""

from __future__ import annotations

import json
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, Protocol

import duckdb

from mcp_servers.common.clock import Clock, utc_now
from mcp_servers.common.platform import LAB_C, Platform
from mcp_servers.common.tools import Blocked
from mcp_servers.lineage.backend import DbtLineage
from mcp_servers.logs.logql import parse_time
from mcp_servers.warehouse import readonly

MAX_HISTORY = 50
DEFAULT_WINDOW = timedelta(days=7)


class QualityError(RuntimeError):
    pass


class Quality(Protocol):
    def check_results(self, asset: str, window: str | None) -> dict[str, Any]: ...
    def quarantine_stats(self, day: str | None, window: str | None) -> dict[str, Any]: ...


def _since(window: str | None, now: datetime) -> datetime:
    return parse_time(window, now, now - DEFAULT_WINDOW)


def _tables(con: duckdb.DuckDBPyConnection) -> set[str]:
    rows = con.execute(
        "SELECT table_schema || '.' || table_name FROM information_schema.tables "
        "WHERE table_catalog = current_database()"
    ).fetchall()
    return {str(r[0]) for r in rows}


@dataclass
class DbtQuality:
    warehouse: Path
    run_results_dir: Path
    lineage: DbtLineage
    now: Clock = utc_now
    platform: Platform = LAB_C

    def _dbt_results(self, asset_key: str, since: datetime) -> list[dict[str, Any]]:
        graph = self.lineage.graph()
        found = []
        for path in sorted(self.run_results_dir.glob("*.json"), reverse=True):
            stamp, _, rest = path.stem.partition("__")
            try:
                at = datetime.strptime(stamp, "%Y%m%dT%H%M%S%fZ").replace(tzinfo=UTC)
            except ValueError:
                continue
            if at < since:
                break
            try:
                results = json.loads(path.read_text())["results"]
            except (ValueError, KeyError) as e:
                raise QualityError(f"unreadable dbt results file {path.name}") from e
            for result in results:
                uid = result.get("unique_id", "")
                if uid == asset_key:
                    kind, label = "dbt_build", "build"
                elif asset_key in graph.tests.get(uid, ([], ""))[0]:
                    kind, label = "dbt_test", graph.tests[uid][1]
                else:
                    continue
                found.append(
                    {
                        "check": label,
                        "kind": kind,
                        "status": result.get("status"),
                        "failures": result.get("failures"),
                        "message": (result.get("message") or "")[:300] or None,
                        "run_id": rest or None,
                        "at": at.isoformat(timespec="seconds"),
                    }
                )
        return found

    def _contract_results(self, table: str, since: datetime) -> list[dict[str, Any]]:
        with readonly.connect(self.warehouse) as con:
            if table not in _tables(con):
                return []
            rows = con.execute(
                f"SELECT delivery_date, contract, contract_version, total_rows, rejected_rows, "  # noqa: S608
                f"reject_ratio, max_reject_ratio, status, checked_at FROM {table} "
                "WHERE checked_at >= ? ORDER BY checked_at DESC",
                [since.replace(tzinfo=None)],
            ).fetchall()
        return [
            {
                "check": f"contract {r[1]} v{r[2]} ({r[0]})",
                "kind": "data_contract",
                "status": r[7],
                "failures": int(r[4]),
                "message": f"{r[4]} of {r[3]} rows rejected ({r[5]:.1%}; max {r[6]:.0%})",
                "delivery_date": r[0].isoformat(),
                "at": r[8].replace(tzinfo=UTC).isoformat(timespec="seconds"),
            }
            for r in rows
        ]

    def check_results(self, asset: str, window: str | None) -> dict[str, Any]:
        since = _since(window, self.now())
        graph, key = self.lineage.resolve(asset)
        name = graph.nodes[key]["name"]
        results = self._dbt_results(key, since)
        if name in self.platform.contracts:
            results += self._contract_results(self.platform.contracts[name], since)
        results.sort(key=lambda r: r["at"], reverse=True)
        latest: dict[str, dict[str, Any]] = {}
        for result in results:
            latest.setdefault(f"{result['kind']}:{result['check']}", result)
        failing = [r for r in latest.values() if r["status"] not in ("pass", "success", "passed")]
        failed = {r["check"] for r in failing}  # what always passed would only fill the result
        return {
            "asset": name,
            "since": since.isoformat(timespec="seconds"),
            "checks_known": graph.nodes[key].get("checks", []),
            "failing_now": failing,
            "latest": list(latest.values()),
            "history": [r for r in results if r["check"] in failed][:MAX_HISTORY],
            "note": None if results else "no results in this window",
        }

    def quarantine_stats(self, day: str | None, window: str | None) -> dict[str, Any]:
        if day:
            try:
                day = date.fromisoformat(day).isoformat()
            except ValueError as e:
                raise Blocked(f"day must be YYYY-MM-DD, got {day!r}") from e
        since = _since(window, self.now())
        table = self.platform.quarantine_table
        if table is None:
            return {"table": None, "days": [], "note": "this platform has no quarantine table"}
        with readonly.connect(self.warehouse) as con:
            if table not in _tables(con):
                return {"table": table, "days": [], "note": "nothing has been quarantined yet"}
            where, params = (
                ("delivery_date = CAST(? AS DATE)", [day])
                if day
                else ("loaded_at >= ?", [since.replace(tzinfo=None)])
            )
            rows = con.execute(
                f"SELECT delivery_date, reject_reasons FROM {table} WHERE {where}",  # noqa: S608
                params,
            ).fetchall()
            contract_table = next(iter(self.platform.contracts.values()), None)
            contracts = {}
            if contract_table and contract_table in _tables(con):
                for r in con.execute(
                    f"SELECT delivery_date, total_rows, status FROM {contract_table}"  # noqa: S608
                ).fetchall():
                    contracts[r[0]] = {"total_rows": int(r[1]), "contract_status": r[2]}
        by_day: dict[date, list[str]] = {}
        for delivery, reasons in rows:
            by_day.setdefault(delivery, []).append(reasons or "")
        days = []
        for delivery in sorted(by_day, reverse=True):
            reasons = [
                part.strip()
                for text in by_day[delivery]
                for part in text.split(";")
                if part.strip()
            ]
            rules = Counter(part.split("=", 1)[0] for part in reasons)
            values = Counter(reasons)
            days.append(
                {
                    "delivery_date": delivery.isoformat(),
                    "quarantined_rows": len(by_day[delivery]),
                    **contracts.get(delivery, {}),
                    "by_rule": dict(rules.most_common()),
                    "top_values": dict(values.most_common(5)),
                }
            )
        return {
            "table": table,
            "day": day,
            "since": None if day else since.isoformat(timespec="seconds"),
            "days": days,
            "note": None if days else "no quarantined rows for this day or window",
        }
