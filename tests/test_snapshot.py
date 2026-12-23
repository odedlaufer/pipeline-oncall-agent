import json
import subprocess
from pathlib import Path

import duckdb

from lab.scenarios import snapshot

GIT = [
    "git",
    "-c",
    "user.name=t",
    "-c",
    "user.email=t@example.invalid",
    "-c",
    "commit.gpgsign=false",
]


def _git(cwd: Path, *args: str) -> str:
    result = subprocess.run(  # noqa: S603 - fixed git binary, test arguments
        [*GIT, *args], cwd=cwd, check=True, capture_output=True, text=True
    )
    return result.stdout


def _workspace(path: Path) -> Path:
    path.mkdir()
    _git(path, "init", "-q", "-b", "main")
    for i, message in enumerate(["baseline: Lab C pipeline", "refactor(staging): rename"]):
        (path / "model.sql").write_text(f"select {i}\n")
        _git(path, "add", "-A")
        _git(path, "commit", "-qm", message)
    return path


def _warehouse(path: Path) -> Path:
    with duckdb.connect(str(path)) as con:
        con.execute("CREATE SCHEMA raw")
        con.execute(
            "CREATE TABLE raw.green_trips AS SELECT range AS id, range % 3 AS zone FROM range(500)"
        )
        con.execute(
            "CREATE VIEW main.stg_green_trips AS "
            "SELECT id, zone AS pickup_zone_id FROM raw.green_trips"
        )
        con.execute(
            "CREATE TABLE main.fct AS SELECT zone, count(*) AS n FROM raw.green_trips GROUP BY 1"
        )
        # a view the fault broke: its column no longer exists
        con.execute("CREATE TABLE raw.old AS SELECT 1 AS gone")
        con.execute("CREATE VIEW main.stg_broken AS SELECT gone FROM raw.old")
        con.execute("ALTER TABLE raw.old RENAME COLUMN gone TO renamed")
    return path


def test_capture_and_install(tmp_path: Path) -> None:
    results = tmp_path / "results"
    results.mkdir()
    (results / "20240105T000000000000Z__manual__2024-01-05.json").write_text('{"results": []}')
    staged = tmp_path / "staged"
    warehouse, workspace = _warehouse(tmp_path / "wh.duckdb"), _workspace(tmp_path / "ws")
    names = snapshot.capture(warehouse, staged, workspace, results)
    assert names == ["warehouse", "dbt_run_results", "workspace.bundle"]

    index = json.loads((staged / "warehouse/_index.json").read_text())
    assert index["raw.green_trips"] == {
        "kind": "table",
        "columns": [{"name": "id", "type": "BIGINT"}, {"name": "zone", "type": "BIGINT"}],
        "rows": 500,
    }
    view = index["main.stg_green_trips"]
    assert view["kind"] == "view" and view["rows"] == 500
    broken = index["main.stg_broken"]
    assert "gone" in broken["error"] and "rows" not in broken
    parquet = staged / "warehouse/main.stg_green_trips.parquet"
    assert duckdb.execute(f"SELECT count(*), sum(pickup_zone_id) FROM '{parquet}'").fetchone() == (
        500,
        499,
    )
    assert not (staged / "warehouse/main.stg_broken.parquet").exists()
    assert (staged / "dbt_run_results/20240105T000000000000Z__manual__2024-01-05.json").exists()

    clone = tmp_path / "clone"
    _git(tmp_path, "clone", "-q", str(staged / "workspace.bundle"), str(clone))
    log = _git(clone, "log", "--format=%s").splitlines()
    assert log == ["refactor(staging): rename", "baseline: Lab C pipeline"]

    incident = tmp_path / "incident"
    (incident / "evidence").mkdir(parents=True)
    snapshot.install(staged, incident)
    assert sorted(p.name for p in (incident / "evidence").iterdir()) == sorted(names)
    total = sum(p.stat().st_size for p in (incident / "evidence").rglob("*") if p.is_file())
    assert total < 200_000


def test_capture_without_dbt_results(tmp_path: Path) -> None:
    staged = tmp_path / "staged"
    warehouse, workspace = _warehouse(tmp_path / "wh.duckdb"), _workspace(tmp_path / "ws")
    snapshot.capture(warehouse, staged, workspace, tmp_path / "none")
    assert list((staged / "dbt_run_results").iterdir()) == []
