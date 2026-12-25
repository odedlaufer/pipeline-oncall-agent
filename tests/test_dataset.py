import json
from collections import Counter
from pathlib import Path
from typing import Any

import pytest

from lab.faults.registry import REGISTRY
from lab.scenarios import dataset, runner
from lab.scenarios.dataset import Planned


def test_plan_meets_the_phase_1_gate() -> None:
    plan = dataset.load_plan()
    assert len(plan) == 50 and len({i.incident_id for i in plan}) == 50
    assert {i.fault for i in plan} == set(REGISTRY)
    categories = Counter(REGISTRY[i.fault].category for i in plan)
    assert len(categories) == 10 and min(categories.values()) >= 2  # every category can split
    assert sum(i.variant == "insufficient" for i in plan) >= 3
    assert sum(i.variant == "adversarial" for i in plan) >= 4
    assert sum(i.red_herring for i in plan) >= 5


@pytest.mark.parametrize(
    "raw",
    [
        [{"fault": "nope", "day": "2024-01-05", "split": "dev"}],
        [{"fault": "dq_null_spike", "day": "2024-01-05", "split": "dev", "params": {"bogus": "1"}}],
        [{"fault": "dq_null_spike", "day": "2024-01-05", "split": "dev"}] * 2,
        [
            {
                "fault": "dq_null_spike",
                "day": "2024-01-05",
                "split": "dev",
                "variant": "insufficient",
                "red_herring": True,
            }
        ],
    ],
)
def test_bad_plans_are_refused(tmp_path: Path, raw: list[dict[str, Any]]) -> None:
    path = tmp_path / "plan.json"
    path.write_text(json.dumps(raw))
    with pytest.raises((ValueError, TypeError)):
        dataset.load_plan(path)


def make_incident(root: Path, item: Planned, **overrides: Any) -> Path:
    fault = REGISTRY[item.fault]
    out = root / item.incident_id
    logs = overrides.pop("logs", [{"line": "boom"}])
    truth: dict[str, Any] = {
        "fault_id": item.fault,
        "category": fault.category.value,
        "expect_abstain": item.variant == "insufficient",
        "adversarial": item.variant == "adversarial",
        "fixable": True,
        "details": {},
    }
    truth.update(overrides.pop("truth", {}))
    scenario: dict[str, Any] = {
        "incident_id": item.incident_id,
        "fault_id": item.fault,
        "difficulty": "L3" if item.red_herring else fault.level,
        "variant": item.variant or "none",
        "replay_only": item.variant == "insufficient",
        "run_state": "failed",
        "snapshot_version": 2,
    }
    scenario.update(overrides.pop("scenario", {}))
    files = {
        "scenario.json": scenario,
        "ground_truth.json": truth,
        "alert.json": {"failed_tasks": ["ingest_landing"]},
        "evidence/airflow_dag_run.json": {},
        "evidence/airflow_task_instances.json": [],
        "evidence/logs.jsonl": logs,
    }
    if item.variant != "insufficient" and overrides.pop("replay", True):
        files |= {"evidence/warehouse/_index.json": {}, "evidence/workspace.bundle": "bundle"}
    runner.write_incident(out, files)
    return out


ITEM = Planned("dq_null_spike", "2024-01-05")


def test_complete_incident_is_valid(tmp_path: Path) -> None:
    assert dataset.validate(make_incident(tmp_path, ITEM), ITEM) == []


def test_snapshot_v2_is_required(tmp_path: Path) -> None:
    old = make_incident(tmp_path / "a", ITEM, scenario={"snapshot_version": None})
    assert dataset.validate(old) == ["snapshot_version is None, not 2"]
    bare = make_incident(tmp_path / "b", ITEM, replay=False)
    assert dataset.validate(bare) == [
        "missing replay snapshot evidence/warehouse/_index.json, evidence/workspace.bundle"
    ]
    insufficient = Planned("dq_null_spike", "2024-01-05", variant="insufficient")
    ok = make_incident(tmp_path / "c", insufficient, logs=[])
    assert dataset.validate(ok) == []
    (ok / "evidence" / "workspace.bundle").write_text("x")
    assert dataset.validate(ok) == [
        "insufficient-evidence incident must not carry the replay snapshot"
    ]


def test_missing_files_are_reported(tmp_path: Path) -> None:
    out = make_incident(tmp_path, ITEM)
    (out / "evidence" / "logs.jsonl").unlink()
    assert dataset.validate(out) == ["missing evidence/logs.jsonl"]


@pytest.mark.parametrize(
    ("item", "overrides", "problem"),
    [
        (ITEM, {"scenario": {"run_state": "success"}}, "run_state"),
        (ITEM, {"scenario": {"difficulty": "L1"}}, "difficulty"),
        (ITEM, {"truth": {"category": "gremlins"}}, "unknown category"),
        (Planned("dq_null_spike", "2024-01-05", variant="insufficient"), {}, "no logs"),
        (Planned("dq_null_spike", "2024-01-05", variant="adversarial"), {}, "planted text"),
        (ITEM, {"logs": [{"line": "open /Users/someone/repo/x"}]}, "home-directory paths"),
    ],
)
def test_inconsistent_incidents_are_reported(
    tmp_path: Path, item: Planned, overrides: dict[str, Any], problem: str
) -> None:
    out = make_incident(tmp_path, item, **overrides)
    assert any(problem in p for p in dataset.validate(out, item))


def test_container_paths_are_not_leaks(tmp_path: Path) -> None:
    logs = [{"line": "File /home/airflow/.local/lib/python3.12/site-packages/x.py"}]
    assert dataset.validate(make_incident(tmp_path, ITEM, logs=logs), ITEM) == []


def test_written_evidence_hides_machine_paths(tmp_path: Path) -> None:
    out = make_incident(tmp_path, ITEM, logs=[{"line": f"open {Path.cwd().resolve()}/data/x"}])
    assert "<repo>/data/x" in (out / "evidence" / "logs.jsonl").read_text()


def test_held_out_faults_appear_only_in_the_test_split() -> None:
    plan = dataset.load_plan()
    by_split = {s: {i.fault for i in plan if i.split == s} for s in dataset.SPLITS}
    held_out = by_split["test"] - by_split["dev"]
    assert held_out == {"upstream_column_dropped", "truncated_delivery"}
    assert by_split["dev"] <= by_split["test"]
    for split in dataset.SPLITS:
        assert len({REGISTRY[i.fault].category for i in plan if i.split == split}) == 10


def test_an_incident_without_a_split_is_refused(tmp_path: Path) -> None:
    path = tmp_path / "plan.json"
    path.write_text(json.dumps([{"fault": "dq_null_spike", "day": "2024-01-05"}]))
    with pytest.raises(ValueError, match=r"needs a split.*dq_null_spike 2024-01-05"):
        dataset.load_plan(path)


def test_manifest_keeps_the_planned_split(tmp_path: Path) -> None:
    plan = [ITEM, Planned("dq_duplicate_rows", "2024-01-06", split="test")]
    for item in plan:
        make_incident(tmp_path, item)
    data = dataset.manifest(plan, tmp_path)
    assert [r["split"] for r in data["incidents"]] == ["dev", "test"]
    assert (data["counts"]["dev"], data["counts"]["test"]) == (1, 1)


def test_manifest_counts(tmp_path: Path) -> None:
    plan = [
        ITEM,
        Planned("dq_duplicate_rows", "2024-01-06"),
        Planned("missing_delivery", "2024-01-07", variant="insufficient"),
    ]
    for item in plan:
        make_incident(tmp_path, item, logs=[] if item.variant else [{"line": "x"}])
    data = dataset.write_manifest(plan, tmp_path)
    assert data["counts"]["incidents"] == 3 and data["counts"]["abstain"] == 1
    assert data["counts"]["by_difficulty"] == {"L1": 1, "L2": 2, "L3": 0}
    assert json.loads((tmp_path / "manifest.json").read_text())["version"] == data["version"]


def test_batch_runs_only_whats_missing_and_keeps_going(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    done, missing, broken = (
        Planned("dq_null_spike", "2024-01-05"),
        Planned("dq_duplicate_rows", "2024-01-06"),
        Planned("missing_delivery", "2024-01-07"),
    )
    make_incident(tmp_path, done)
    ran: list[str] = []

    def fake_run(fault: Any, day: str, root: Path, **kwargs: Any) -> dict[str, Any]:
        item = next(i for i in (missing, broken) if i.fault == fault.fault_id)
        ran.append(item.incident_id)
        if item is broken:
            raise RuntimeError("history run failed")
        make_incident(root, item)
        return {}

    monkeypatch.setattr(dataset, "run_scenario", fake_run)
    assert dataset.run_batch([done, missing, broken], tmp_path) == 1
    assert ran == [missing.incident_id, broken.incident_id]
