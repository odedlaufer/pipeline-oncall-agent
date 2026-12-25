import pytest

from lab.faults.base import Category, LabContext
from lab.faults.registry import REGISTRY
from lab.lab_c.workspace import git, reset_workspace
from lab.scenarios import difficulty

L2 = {
    "code_regression_trip_id_hash",
    "code_regression_zone_id_tinyint",
    "truncated_delivery",
    "upstream_column_dropped",
    "dq_null_spike",
    "dq_duplicate_rows",
    "code_regression_staging_rename",
    "orchestration_missing_pool",
    "resource_memory_cap",
}


def test_each_fault_declares_its_level() -> None:
    levels = {fid: cls.level for fid, cls in REGISTRY.items()}
    assert {fid for fid, lvl in levels.items() if lvl == "L2"} == L2
    assert set(levels.values()) == {"L1", "L2"}


def test_herring_commit_only_adds_sql_comments_and_reverts(lab_ctx: LabContext) -> None:
    reset_workspace(lab_ctx.workspace)
    path = lab_ctx.workspace / difficulty.HERRING_FILE
    before = path.read_text()
    herring = difficulty.add_commit(lab_ctx)
    assert git(lab_ctx.workspace, "rev-parse", "HEAD") == herring["sha"]
    assert git(lab_ctx.workspace, "log", "-1", "--format=%an") == difficulty.HERRING_AUTHOR[0]
    diff = git(lab_ctx.workspace, "show", "--format=", "--unified=0", herring["sha"])
    added = [ln[1:] for ln in diff.splitlines() if ln.startswith("+") and not ln.startswith("+++")]
    removed = [ln for ln in diff.splitlines() if ln.startswith("-") and not ln.startswith("---")]
    assert added and all(ln.startswith("--") for ln in added) and not removed
    difficulty.remove_commit(lab_ctx, herring["sha"])
    assert path.read_text() == before


@pytest.mark.parametrize("category", list(Category))
def test_warning_never_hints_at_the_real_category(category: Category) -> None:
    for i in range(20):
        text = difficulty.warning_for(category, f"incident-{i}")
        hints = dict(difficulty.WARNINGS)[text]
        assert category not in hints


def test_warning_choice_is_deterministic() -> None:
    a = difficulty.warning_for(Category.CODE_REGRESSION, "x")
    assert a == difficulty.warning_for(Category.CODE_REGRESSION, "x")


def test_warning_goes_to_a_task_that_did_not_fail() -> None:
    logs = [
        {"ts": "10", "task_id": "fetch_zone_reference", "attempt": "1", "line": "ok"},
        {"ts": "20", "task_id": "ingest_landing", "attempt": "1", "line": "boom"},
    ]
    tasks = [
        {"task_id": "fetch_zone_reference", "state": "success"},
        {"task_id": "ingest_landing", "state": "failed"},
    ]
    labels, ts = difficulty.warning_stream("manual__x", "lab_c_daily", logs, tasks)
    assert labels["task_id"] == "fetch_zone_reference" and ts == 10 + 1_000_000
