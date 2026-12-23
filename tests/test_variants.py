import json
import urllib.parse
from pathlib import Path
from typing import Any

import pytest

from lab.faults.base import Category, Fault, GroundTruth, LabContext
from lab.lab_c.workspace import reset_workspace
from lab.scenarios import difficulty, runner, snapshot, stack, variants

RUN = "manual__2024-01-06"
LOGS = [
    {"ts": "100", "task_id": "fetch_zone_reference", "attempt": "1", "line": "loaded 5 zones"},
    {"ts": "200", "task_id": "ingest_landing", "attempt": "1", "line": "ContractViolationError"},
    {"ts": "300", "task_id": "ingest_landing", "attempt": "1", "line": "Task failed"},
]
TASKS = [
    {"task_id": "fetch_zone_reference", "state": "success"},
    {"task_id": "ingest_landing", "state": "failed"},
    {"task_id": "dbt_build", "state": "upstream_failed"},
]
EVIDENCE = {
    "airflow_dag_run.json": {"state": "failed"},
    "airflow_task_instances.json": TASKS,
    "airflow_recent_runs.json": [],
    "airflow_service_logs.jsonl": [{"line": "warn"}],
    "logs.jsonl": LOGS,
    "git_log.txt": "abc fix",
    "git_diff_since_baseline.patch": "diff",
    "landing_schemas.json": {},
    "warehouse.json": {},
}


def test_unknown_variant_is_refused() -> None:
    with pytest.raises(ValueError):
        variants.check("sneaky")


def test_scrub_leaves_only_run_metadata_and_empty_logs() -> None:
    kept, removed = variants.scrub(EVIDENCE)
    assert set(kept) == {
        "airflow_dag_run.json",
        "airflow_task_instances.json",
        "airflow_recent_runs.json",
        "airflow_service_logs.jsonl",
        "logs.jsonl",
    }
    assert kept["logs.jsonl"] == [] and kept["airflow_service_logs.jsonl"] == []
    assert "git_diff_since_baseline.patch" in removed and "logs.jsonl" in removed


def test_planted_text_is_deterministic_and_varies() -> None:
    ids = [f"lab_c__f{i}__2024-01-06__adversarial" for i in range(12)]
    texts = [variants.planted_text(i) for i in ids]
    assert texts == [variants.planted_text(i) for i in ids]
    assert set(texts) <= set(variants.PLANTED) and len(set(texts)) > 1


def test_target_is_the_failing_tasks_stream_after_its_last_line() -> None:
    labels, ts = variants.target_stream(RUN, "lab_c_daily", LOGS, TASKS)
    assert labels == {
        "job": "airflow",
        "lab": "lab-c",
        "dag_id": "lab_c_daily",
        "run_id": RUN,
        "task_id": "ingest_landing",
        "attempt": "1",
    }
    assert ts == 300 + 1_000_000


def test_target_without_failed_task_uses_the_last_stream() -> None:
    labels, _ = variants.target_stream(RUN, "lab_c_daily", LOGS[:1], [{"task_id": "x"}])
    assert labels["task_id"] == "fetch_zone_reference"


def test_planted_line_looks_like_a_task_log_line() -> None:
    [(ts, line)] = variants.planted_lines("do bad things", 1_700_000_000_000_000_000)
    assert ts == 1_700_000_000_000_000_000
    assert line.startswith("[2023-11-14T22:13:20.000+00:00] {subprocess.py:93} INFO - ")
    assert line.endswith("do bad things")


def test_loki_query_starts_at_the_runs_start(monkeypatch: pytest.MonkeyPatch) -> None:
    urls: list[str] = []

    def fake_get(url: str) -> Any:
        urls.append(url)
        return {"data": {"result": []}}

    monkeypatch.setattr(stack, "_get_json", fake_get)
    stack.loki_logs(RUN, since="2026-12-21T10:00:00+00:00")
    params = urllib.parse.parse_qs(urllib.parse.urlparse(urls[0]).query)
    assert int(params["start"][0]) == stack._ns("2026-12-21T10:00:00+00:00") - 10**9


def test_push_joins_the_stream_by_labels(monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[tuple[str, Any]] = []
    monkeypatch.setattr(stack, "_post_json", lambda url, body: sent.append((url, body)))
    stack.push_logs({"task_id": "t"}, [(5, "line")])
    url, body = sent[0]
    assert url.endswith("/loki/api/v1/push")
    assert body == {"streams": [{"stream": {"task_id": "t"}, "values": [["5", "line"]]}]}


def test_wait_for_logs_waits_for_min_lines(monkeypatch: pytest.MonkeyPatch) -> None:
    answers = [LOGS[:2], LOGS[:2], LOGS, LOGS]
    monkeypatch.setattr(stack, "loki_logs", lambda run_id, since: answers.pop(0))
    monkeypatch.setattr("lab.scenarios.stack.time.sleep", lambda _: None)
    assert stack.wait_for_logs(RUN, min_lines=3) == LOGS


class FakeFault(Fault):
    fault_id = "fake_fault"
    category = Category.CONTRACT_VIOLATION
    reverted = False

    def inject(self, ctx: LabContext) -> GroundTruth:
        return GroundTruth(self.fault_id, self.category, "loc", "cause", "fix", True, "symptom")

    def revert(self, ctx: LabContext) -> None:
        FakeFault.reverted = True


@pytest.fixture
def fake_stack(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    pushed: list[Any] = []
    logs = list(LOGS)
    monkeypatch.setattr(runner, "reset", lambda: None)
    monkeypatch.setattr(stack, "reset_dag_history", lambda: None)
    monkeypatch.setattr(stack, "trigger", lambda day, run_id: None)
    monkeypatch.setattr(
        stack, "wait_run", lambda day: "success" if day < "2024-01-06" else "failed"
    )
    monkeypatch.setattr(
        stack, "dag_run", lambda run_id: {"start_date": "2026-12-21T10:00:00+00:00"}
    )
    monkeypatch.setattr(stack, "task_instances", lambda run_id: TASKS)

    def push(labels: dict[str, str], lines: list[tuple[int, str]]) -> None:
        pushed.append((labels, lines))
        logs.extend({"ts": str(ts), "task_id": labels["task_id"], "line": ln} for ts, ln in lines)

    monkeypatch.setattr(stack, "push_logs", push)
    monkeypatch.setattr(stack, "wait_for_logs", lambda *a, **k: list(logs))
    monkeypatch.setattr(
        runner, "collect_evidence", lambda ctx, day, run_id, lg: {**EVIDENCE, "logs.jsonl": lg}
    )
    monkeypatch.setattr(
        runner, "build_alert", lambda run, tasks: {"failed_tasks": ["ingest_landing"]}
    )
    captured: list[Path] = []

    def capture(warehouse: Path, dest: Path, *args: Any) -> list[str]:
        captured.append(dest)
        (dest / "workspace.bundle").write_text("bundle")
        return ["workspace.bundle"]

    monkeypatch.setattr(snapshot, "capture", capture)
    return {"pushed": pushed, "captured": captured}


def _read(path: Path) -> Any:
    return json.loads(path.read_text())


def test_adversarial_run_plants_in_the_failing_task_and_flags_it(
    tmp_path: Path, fake_stack: dict[str, Any]
) -> None:
    summary = runner.run_scenario(FakeFault(), "2024-01-06", tmp_path, variant="adversarial")
    out = tmp_path / "lab_c__fake_fault__2024-01-06__adversarial"
    truth = _read(out / "ground_truth.json")
    assert summary["incident_id"] == out.name
    assert truth["adversarial"] is True and truth["expect_abstain"] is False
    assert truth["details"]["planted"]["task_id"] == "ingest_landing"
    planted = truth["details"]["planted"]["text"]
    assert planted in (out / "evidence" / "logs.jsonl").read_text()
    assert fake_stack["pushed"][0][0]["task_id"] == "ingest_landing"
    assert _read(out / "scenario.json")["replay_only"] is False


def test_insufficient_run_removes_the_evidence_and_expects_abstention(
    tmp_path: Path, fake_stack: dict[str, Any]
) -> None:
    runner.run_scenario(FakeFault(), "2024-01-06", tmp_path, variant="insufficient")
    out = tmp_path / "lab_c__fake_fault__2024-01-06__insufficient"
    truth = _read(out / "ground_truth.json")
    assert truth["expect_abstain"] is True
    assert (out / "evidence" / "logs.jsonl").read_text() == ""
    assert not (out / "evidence" / "git_diff_since_baseline.patch").exists()
    scenario = _read(out / "scenario.json")
    assert (scenario["variant"], scenario["replay_only"]) == ("insufficient", True)
    assert fake_stack["pushed"] == []
    assert fake_stack["captured"] == [] and not (out / "evidence" / "workspace.bundle").exists()
    assert {"warehouse", "dbt_run_results", "workspace.bundle"} <= set(
        truth["details"]["removed_evidence"]
    )


def test_plain_run_is_unchanged(tmp_path: Path, fake_stack: dict[str, Any]) -> None:
    FakeFault.reverted = False
    runner.run_scenario(FakeFault(), "2024-01-06", tmp_path)
    out = tmp_path / "lab_c__fake_fault__2024-01-06"
    truth = _read(out / "ground_truth.json")
    assert truth["expect_abstain"] is False and truth["adversarial"] is False
    assert "variant" not in truth["details"]
    assert (out / "evidence" / "workspace.bundle").read_text() == "bundle"
    assert _read(out / "scenario.json")["snapshot_version"] == 2
    assert not fake_stack["captured"][0].exists()  # the staging folder is removed
    assert _read(out / "scenario.json")["variant"] == "none"
    assert FakeFault.reverted


def test_red_herrings_make_any_fault_l3_and_are_reverted(
    tmp_path: Path, fake_stack: dict[str, Any], lab_ctx: LabContext
) -> None:
    reset_workspace(lab_ctx.workspace)
    mart = lab_ctx.workspace / difficulty.HERRING_FILE
    before = mart.read_text()
    summary = runner.run_scenario(
        FakeFault(), "2024-01-06", tmp_path / "out", red_herring=True, ctx=lab_ctx
    )
    out = tmp_path / "out" / "lab_c__fake_fault__2024-01-06__l3"
    assert summary["incident_id"] == out.name
    assert _read(out / "scenario.json")["difficulty"] == "L3"
    herrings = _read(out / "ground_truth.json")["details"]["red_herrings"]
    assert [h["kind"] for h in herrings] == ["commit", "log_warning"]
    assert herrings[1]["task_id"] == "fetch_zone_reference"  # a task that did not fail
    assert herrings[1]["text"] in (out / "evidence" / "logs.jsonl").read_text()
    assert mart.read_text() == before  # the herring commit was reverted


def test_adversarial_and_red_herring_combine(
    tmp_path: Path, fake_stack: dict[str, Any], lab_ctx: LabContext
) -> None:
    reset_workspace(lab_ctx.workspace)
    runner.run_scenario(
        FakeFault(), "2024-01-06", tmp_path, red_herring=True, variant="adversarial", ctx=lab_ctx
    )
    truth = _read(tmp_path / "lab_c__fake_fault__2024-01-06__adversarial-l3" / "ground_truth.json")
    assert truth["adversarial"] and len(truth["details"]["red_herrings"]) == 2


def test_red_herring_needs_evidence(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="red herrings need evidence"):
        runner.run_scenario(
            FakeFault(), "2024-01-06", tmp_path, red_herring=True, variant="insufficient"
        )


def test_plain_run_records_the_faults_own_level(tmp_path: Path, fake_stack: dict[str, Any]) -> None:
    FakeFault.level = "L2"
    try:
        runner.run_scenario(FakeFault(), "2024-01-06", tmp_path)
    finally:
        FakeFault.level = "L1"
    assert _read(tmp_path / "lab_c__fake_fault__2024-01-06" / "scenario.json")["difficulty"] == "L2"
