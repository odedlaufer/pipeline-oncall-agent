import json
from pathlib import Path

from lab.scenarios.runner import build_alert, incident_id, write_incident
from lab.scenarios.stack import parse_streams


def test_incident_id() -> None:
    assert incident_id("f", "2024-01-06") == "lab_c__f__2024-01-06"
    assert incident_id("f", "2024-01-06", "v2") == "lab_c__f__2024-01-06__v2"


def test_parse_streams_sorts_by_timestamp_and_keeps_labels() -> None:
    raw = {
        "data": {
            "result": [
                {"stream": {"task_id": "b", "attempt": "1"}, "values": [["20", "two"]]},
                {"stream": {"task_id": "a", "attempt": "1"}, "values": [["10", "one"]]},
            ]
        }
    }
    rows = parse_streams(raw)
    assert [r["line"] for r in rows] == ["one", "two"]
    assert rows[0]["task_id"] == "a"


def test_build_alert_lists_only_failed_tasks() -> None:
    alert = build_alert(
        {"run_id": "manual__2024-01-06", "state": "failed", "logical_date": "2024-01-06"},
        [{"task_id": "ingest", "state": "failed"}, {"task_id": "dbt", "state": "upstream_failed"}],
    )
    assert alert["failed_tasks"] == ["ingest"]
    assert alert["state"] == "failed"


def test_write_incident_formats_by_extension(tmp_path: Path) -> None:
    out = tmp_path / "inc"
    written = write_incident(
        out,
        {
            "alert.json": {"a": 1},
            "evidence/logs.jsonl": [{"x": 1}, {"x": 2}],
            "evidence/diff.patch": "",
        },
    )
    assert written == ["alert.json", "evidence/diff.patch", "evidence/logs.jsonl"]
    assert json.loads((out / "alert.json").read_text()) == {"a": 1}
    assert len((out / "evidence" / "logs.jsonl").read_text().splitlines()) == 2
    assert (out / "evidence" / "diff.patch").read_text() == ""


def test_landing_schema_records_unreadable_file(tmp_path: Path) -> None:
    import os

    import duckdb
    import pytest

    from lab.scenarios.runner import _landing_schema

    if os.geteuid() == 0:
        pytest.skip("root ignores file permissions")
    part = tmp_path / "delivery_date=2024-01-02"
    part.mkdir()
    target = part / "data_0.parquet"
    duckdb.execute(f"COPY (SELECT 1 AS x) TO '{target}' (FORMAT parquet)")
    target.chmod(0o000)
    try:
        result = _landing_schema(tmp_path, "2024-01-02")
    finally:
        target.chmod(0o644)
    assert "Permission denied" in result[0]["error"]
