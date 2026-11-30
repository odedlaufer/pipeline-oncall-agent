"""Lab C source data: NYC TLC green taxi trips delivered as daily landing files.

Commands:
  fetch       download one month of green taxi trips and the zone lookup
  split       cut the month into daily landing partitions (delivery_date=YYYY-MM-DD)
  load-zones  load the zone lookup into raw.taxi_zones
  ingest      load one day's landing partition into raw.green_trips (idempotent per day)
"""

from __future__ import annotations

import argparse
import os
import shutil
import sys
import urllib.request
from datetime import date
from pathlib import Path

import duckdb

TLC_BASE = "https://d37ci6vzurychx.cloudfront.net"
MONTH = "2024-01"
ROOT = Path(
    os.environ.get("LAB_C_DATA_DIR", Path(__file__).resolve().parents[2] / "data" / "lab_c")
)
SOURCE_DIR = ROOT / "source"
LANDING_DIR = ROOT / "landing"
WAREHOUSE = Path(os.environ.get("LAB_C_WAREHOUSE", ROOT / "warehouse.duckdb"))


def _lit(path: Path) -> str:
    """Quote a filesystem path as a SQL string literal."""
    return "'" + str(path).replace("'", "''") + "'"


def fetch(month: str = MONTH, source_dir: Path = SOURCE_DIR) -> list[Path]:
    source_dir.mkdir(parents=True, exist_ok=True)
    files = {
        f"green_tripdata_{month}.parquet": f"{TLC_BASE}/trip-data/green_tripdata_{month}.parquet",
        "taxi_zone_lookup.csv": f"{TLC_BASE}/misc/taxi_zone_lookup.csv",
    }
    out: list[Path] = []
    for name, url in files.items():
        target = source_dir / name
        if not target.exists():
            req = urllib.request.Request(  # noqa: S310 - fixed https URL
                url, headers={"User-Agent": "pipeline-oncall-agent/0.1"}
            )
            with urllib.request.urlopen(req, timeout=120) as resp:  # noqa: S310 - fixed https URL
                target.write_bytes(resp.read())
        out.append(target)
    return out


def split_daily(
    month: str = MONTH, source_dir: Path = SOURCE_DIR, landing_dir: Path = LANDING_DIR
) -> int:
    src = source_dir / f"green_tripdata_{month}.parquet"
    landing_dir.mkdir(parents=True, exist_ok=True)
    with duckdb.connect() as con:
        con.execute(
            f"""
            COPY (
                SELECT *, CAST(lpep_pickup_datetime AS DATE) AS delivery_date
                FROM read_parquet({_lit(src)})
                WHERE strftime(lpep_pickup_datetime, '%Y-%m') = '{month}'
            ) TO {_lit(landing_dir)}
              (FORMAT parquet, PARTITION_BY (delivery_date), OVERWRITE_OR_IGNORE)
            """
        )
    return len(list(landing_dir.glob("delivery_date=*")))


def restore_landing_day(
    day: str, month: str = MONTH, source_dir: Path = SOURCE_DIR, landing_dir: Path = LANDING_DIR
) -> Path:
    """Rewrite one day's landing partition from the source month (undoes injected faults)."""
    day = date.fromisoformat(day).isoformat()
    partition = landing_dir / f"delivery_date={day}"
    for path in partition.glob("*.parquet"):
        path.chmod(0o644)
    shutil.rmtree(partition, ignore_errors=True)
    partition.mkdir(parents=True)
    src = source_dir / f"green_tripdata_{month}.parquet"
    target = partition / "data_0.parquet"
    with duckdb.connect() as con:
        con.execute(
            f"COPY (SELECT * FROM read_parquet({_lit(src)}) "
            f"WHERE CAST(lpep_pickup_datetime AS DATE) = DATE '{day}') "
            f"TO {_lit(target)} (FORMAT parquet)"
        )
    return target


def load_zones(source_dir: Path = SOURCE_DIR, warehouse: Path = WAREHOUSE) -> int:
    warehouse.parent.mkdir(parents=True, exist_ok=True)
    csv = source_dir / "taxi_zone_lookup.csv"
    with duckdb.connect(str(warehouse)) as con:
        con.execute("CREATE SCHEMA IF NOT EXISTS raw")
        con.execute(
            f"CREATE OR REPLACE TABLE raw.taxi_zones AS "
            f"SELECT * FROM read_csv({_lit(csv)}, header = true)"
        )
        row = con.execute("SELECT count(*) FROM raw.taxi_zones").fetchone()
    return int(row[0]) if row else 0


def ingest(day: str, landing_dir: Path = LANDING_DIR, warehouse: Path = WAREHOUSE) -> int:
    """Load one daily landing partition into raw.green_trips; re-running replaces the day."""
    day = date.fromisoformat(day).isoformat()
    partition = landing_dir / f"delivery_date={day}"
    files = sorted(partition.glob("*.parquet"))
    if not files:
        raise FileNotFoundError(f"no landing file for {day} in {partition}")
    for path in files:  # surface the real cause: DuckDB reports unreadable files as missing
        with path.open("rb"):
            pass
    warehouse.parent.mkdir(parents=True, exist_ok=True)
    src = f"read_parquet({_lit(partition / '*.parquet')}, hive_partitioning = false)"
    with duckdb.connect(str(warehouse)) as con:
        con.execute("CREATE SCHEMA IF NOT EXISTS raw")
        con.execute(
            "CREATE TABLE IF NOT EXISTS raw.green_trips AS SELECT *, "
            "CAST(NULL AS DATE) AS delivery_date, CAST(NULL AS TIMESTAMP) AS loaded_at "
            f"FROM {src} LIMIT 0"
        )
        con.execute("DELETE FROM raw.green_trips WHERE delivery_date = CAST(? AS DATE)", [day])
        con.execute(
            "INSERT INTO raw.green_trips BY NAME SELECT *, "
            "CAST(? AS DATE) AS delivery_date, CAST(now() AS TIMESTAMP) AS loaded_at "
            f"FROM {src}",
            [day],
        )
        row = con.execute(
            "SELECT count(*) FROM raw.green_trips WHERE delivery_date = CAST(? AS DATE)", [day]
        ).fetchone()
    return int(row[0]) if row else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="lab.lab_c.data", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("fetch")
    sub.add_parser("split")
    sub.add_parser("load-zones")
    p_ingest = sub.add_parser("ingest")
    p_ingest.add_argument("--day", required=True, help="YYYY-MM-DD")
    args = parser.parse_args(argv)

    if args.command == "fetch":
        for path in fetch():
            print(f"fetched {path.name} ({path.stat().st_size // 1024} KiB)")
    elif args.command == "split":
        print(f"landing partitions: {split_daily()}")
    elif args.command == "load-zones":
        print(f"raw.taxi_zones rows: {load_zones()}")
    elif args.command == "ingest":
        print(f"raw.green_trips rows for {args.day}: {ingest(args.day)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
