import urllib.parse
from typing import Any

import pytest

from lab.scenarios import stack


def test_service_logs_queries_warnings_in_run_window(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[str] = []

    def fake_get_json(url: str) -> Any:
        seen.append(url)
        return {"data": {"result": [{"stream": {}, "values": [["5", "WARNING pool"]]}]}}

    monkeypatch.setattr(stack, "_get_json", fake_get_json)
    rows = stack.service_logs("2024-01-06T10:00:00+00:00", "2024-01-06T10:02:00+00:00")
    assert [r["line"] for r in rows] == ["WARNING pool"]
    params = urllib.parse.parse_qs(urllib.parse.urlparse(seen[0]).query)
    assert params["query"][0].startswith('{job="airflow-service", lab="lab-c"}')
    start, end = int(params["start"][0]), int(params["end"][0])
    assert end - start == (120 + 1 + 5) * 10**9


def test_run_dag_has_requires_every_task_on_faulted_version(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sql: list[str] = []
    answers: list[Any] = [[True, True], [True, False], []]

    def fake_sql_json(query: str) -> Any:
        sql.append(query)
        return answers.pop(0)

    monkeypatch.setattr(stack, "_sql_json", fake_sql_json)
    assert stack.run_dag_has("manual__2024-01-06", "ulimit -v 600000")
    assert not stack.run_dag_has("manual__2024-01-06", "ulimit -v 600000")
    assert not stack.run_dag_has("manual__2024-01-06", "ulimit -v 600000")
    assert "position('ulimit -v 600000' in s.data::text)" in sql[0]
    assert "t.run_id = 'manual__2024-01-06'" in sql[0]


def test_serialized_has_reads_latest_dag(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(stack, "_sql_json", lambda query: [True])
    assert stack.serialized_has("dbt_heavy")
    monkeypatch.setattr(stack, "_sql_json", lambda query: [])
    assert not stack.serialized_has("dbt_heavy")


@pytest.mark.parametrize("marker", ["x' or '1'='1", "a;b", "pool\n"])
def test_markers_and_run_ids_reject_sql(marker: str) -> None:
    with pytest.raises(ValueError):
        stack.serialized_has(marker)
    with pytest.raises(ValueError):
        stack.run_dag_has("manual__x' --", "dbt_heavy")


def test_run_id_rejects_trailing_newline() -> None:
    with pytest.raises(ValueError):
        stack.trigger("2024-01-06", "manual__2024-01-06\n")
