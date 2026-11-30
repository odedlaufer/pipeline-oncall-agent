"""Helpers for faults that change a day's landing delivery."""

from __future__ import annotations

from collections.abc import Callable
from datetime import date
from pathlib import Path

import duckdb

from lab.lab_c import data


def partition(landing_dir: Path, day: str) -> Path:
    return landing_dir / f"delivery_date={date.fromisoformat(day).isoformat()}"


def partition_files(landing_dir: Path, day: str) -> list[Path]:
    files = sorted(partition(landing_dir, day).glob("*.parquet"))
    if not files:
        raise FileNotFoundError(f"no landing file for {day}")
    return files


def rewrite(landing_dir: Path, day: str, select: Callable[[str], str]) -> None:
    """Replace each landing file with the rows returned by select(<source relation>)."""
    for path in partition_files(landing_dir, day):
        tmp = path.with_suffix(".tmp")
        source = f"read_parquet({data._lit(path)}, hive_partitioning = false)"
        with duckdb.connect() as con:
            con.execute(f"COPY ({select(source)}) TO {data._lit(tmp)} (FORMAT parquet)")
        tmp.replace(path)


def every_nth(fraction: float) -> int:
    if not 0 < fraction <= 1:
        raise ValueError("fraction must be in (0, 1]")
    return max(1, round(1 / fraction))


def landing_location(day: str) -> str:
    return f"source:raw.green_trips (landing delivery_date={day})"
