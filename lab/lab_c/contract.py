"""Data contract for the daily green-trip delivery: the allowed values of its code columns.

Ingest checks every row against the contract. Rows that break it go to a quarantine table (the
batch version of a dead-letter queue) with the reason; if more than max_reject_ratio of a day's
rows break it, the whole day is rejected. Allowed values follow the TLC data dictionary and the
values seen in the January 2024 delivery.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from pathlib import Path

CONTRACT_PATH = Path(__file__).with_name("contracts") / "green_trips.json"
_VALUE = re.compile(r"[A-Za-z0-9]+")


class ContractViolationError(ValueError):
    """A delivery breaks its data contract beyond the allowed reject ratio."""


@dataclass(frozen=True)
class ColumnRule:
    kind: str  # "integer": compared as numbers, whatever the file's type; "text": as strings
    allowed: tuple[str, ...]
    nullable: bool

    def broken_sql(self, column: str) -> str:
        """SQL condition that is true when the column breaks this rule."""
        ref = f'"{column}"'
        if self.kind == "integer":
            # TRY_CAST so integers, doubles (1.0) and numeric strings all compare as numbers; a
            # value that is not a number becomes NULL and breaks the rule.
            value = f"TRY_CAST({ref} AS DOUBLE)"
            allowed = ", ".join(self.allowed)
        else:
            value = f"CAST({ref} AS VARCHAR)"
            allowed = ", ".join(f"'{v}'" for v in self.allowed)
        bad_value = f"{value} IS NULL OR {value} NOT IN ({allowed})"
        if self.nullable:
            return f"{ref} IS NOT NULL AND ({bad_value})"
        return f"{ref} IS NULL OR {bad_value}"


@dataclass(frozen=True)
class Contract:
    name: str
    version: int
    max_reject_ratio: float
    columns: dict[str, ColumnRule]

    def reject_reasons_sql(self) -> str:
        """SQL expression: the broken rules of a row ('col=value; ...'), or NULL if it conforms."""
        parts = [
            f"CASE WHEN {rule.broken_sql(column)} THEN "
            f"'{column}=' || coalesce(CAST(\"{column}\" AS VARCHAR), 'NULL') END"
            for column, rule in self.columns.items()
        ]
        return f"nullif(concat_ws('; ', {', '.join(parts)}), '')"


def load(path: Path = CONTRACT_PATH) -> Contract:
    raw = json.loads(path.read_text())
    ratio = float(raw["max_reject_ratio"])
    if not 0 <= ratio < 1:
        raise ValueError("max_reject_ratio must be in [0, 1)")
    columns: dict[str, ColumnRule] = {}
    for column, rule in raw["columns"].items():
        kind = rule["type"]
        if kind == "integer":
            allowed = tuple(str(int(v)) for v in rule["allowed"])
        elif kind == "text":
            allowed = tuple(str(v) for v in rule["allowed"])
        else:
            raise ValueError(f"unknown type {kind!r} for {column!r}")
        if (
            not column.isidentifier()
            or not allowed
            or not all(_VALUE.fullmatch(v) for v in allowed)
        ):
            raise ValueError(f"invalid contract rule for {column!r}")
        columns[column] = ColumnRule(kind=kind, allowed=allowed, nullable=bool(rule["nullable"]))
    if not columns:
        raise ValueError("contract has no columns")
    return Contract(str(raw["name"]), int(raw["version"]), ratio, columns)
