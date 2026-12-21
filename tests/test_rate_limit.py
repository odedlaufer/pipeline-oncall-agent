import json
import threading
import urllib.error
import urllib.request
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import duckdb
import pytest

from lab.faults.base import Category, LabContext
from lab.faults.rate_limit import ZoneApiQuotaCut
from lab.lab_c import mock_api
from lab.lab_c.reference import MAX_ATTEMPTS, RateLimitError, fetch_zones

ZONES_CSV = (
    '"LocationID","Borough","Zone","service_zone"\n'
    '1,"EWR","Newark Airport","EWR"\n'
    '2,"Queens","Jamaica Bay","Boro Zone"\n'
)


@pytest.fixture
def data_dir(tmp_path: Path) -> Path:
    (tmp_path / "source").mkdir()
    (tmp_path / "source" / "taxi_zone_lookup.csv").write_text(ZONES_CSV)
    return tmp_path


@pytest.fixture
def api(data_dir: Path) -> Iterator[str]:
    server = mock_api.serve(0, data_dir)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.server_address[1]}"
    server.shutdown()
    server.server_close()


def set_quota(data_dir: Path, quota: int) -> None:
    (data_dir / "api").mkdir(exist_ok=True)
    (data_dir / "api" / "config.json").write_text(json.dumps({"quota_per_minute": quota}))


def get(url: str) -> tuple[int, dict[str, str], Any]:
    try:
        with urllib.request.urlopen(url, timeout=5) as resp:  # noqa: S310 - local test server
            return resp.status, dict(resp.headers), json.load(resp)
    except urllib.error.HTTPError as err:
        return err.code, dict(err.headers), json.load(err)


def test_health_and_unknown_path(api: str) -> None:
    assert get(f"{api}/health")[0] == 200
    assert get(f"{api}/nope")[0] == 404


def test_zones_without_quota(api: str) -> None:
    code, _, body = get(f"{api}/v1/zones")
    assert code == 200
    assert [z["Zone"] for z in body["zones"]] == ["Newark Airport", "Jamaica Bay"]


def test_over_quota_answers_429_like_a_provider(api: str, data_dir: Path) -> None:
    set_quota(data_dir, 1)
    assert get(f"{api}/v1/zones")[0] == 200
    code, headers, body = get(f"{api}/v1/zones")
    assert code == 429
    assert headers["Retry-After"] == str(mock_api.RETRY_AFTER_S)
    assert headers["X-RateLimit-Limit"] == "1"
    assert body["error"] == "rate limit exceeded"


def test_fetch_writes_raw_taxi_zones_like_the_csv_load(api: str, tmp_path: Path) -> None:
    wh = tmp_path / "wh.duckdb"
    assert fetch_zones(api, wh) == 2
    with duckdb.connect(str(wh)) as con:
        rows = con.execute("SELECT * FROM raw.taxi_zones ORDER BY 1").fetchall()
        types = con.execute(
            "SELECT column_name, data_type FROM duckdb_columns() "
            "WHERE table_name = 'taxi_zones' ORDER BY column_index"
        ).fetchall()
    assert rows[0] == (1, "EWR", "Newark Airport", "EWR")
    assert types == [
        ("LocationID", "BIGINT"),
        ("Borough", "VARCHAR"),
        ("Zone", "VARCHAR"),
        ("service_zone", "VARCHAR"),
    ]


def test_fetch_retries_429_then_fails_fast(api: str, data_dir: Path, tmp_path: Path) -> None:
    set_quota(data_dir, 0)
    waits: list[float] = []
    with pytest.raises(RateLimitError, match=f"HTTP 429 after {MAX_ATTEMPTS} attempts"):
        fetch_zones(api, tmp_path / "wh.duckdb", sleep=waits.append)
    assert waits == [mock_api.RETRY_AFTER_S] * (MAX_ATTEMPTS - 1)


def test_fault_rate_limits_the_api_and_revert_restores(
    api: str, data_dir: Path, tmp_path: Path
) -> None:
    ctx = LabContext(
        source_dir=data_dir / "source",
        landing_dir=data_dir / "landing",
        warehouse=tmp_path / "wh.duckdb",
        workspace=tmp_path / "ws",
    )
    fault = ZoneApiQuotaCut(day="2024-01-06")
    truth = fault.inject(ctx)
    assert truth.category is Category.EXTERNAL_RATE_LIMIT
    assert not truth.fixable
    with pytest.raises(RateLimitError):
        fetch_zones(api, ctx.warehouse, sleep=lambda _: None)
    fault.revert(ctx)
    assert fetch_zones(api, ctx.warehouse) == 2


def test_dag_runs_fetch_then_ingest_then_dbt() -> None:
    dag = (Path(__file__).resolve().parents[1] / "lab/lab_c/dags/lab_c_daily.py").read_text()
    assert "fetch_zone_reference >> ingest_landing >> dbt_build" in dag
