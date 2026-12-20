from lab.faults.base import Category, LabContext
from lab.faults.orchestration import DAG_FILE, MissingPool
from lab.faults.resources import MemoryCap
from lab.lab_c.workspace import git, reset_workspace

DAY = "2024-01-02"


def test_memory_cap_commits_ulimit_and_reverts(lab_ctx: LabContext) -> None:
    reset_workspace(lab_ctx.workspace)
    fault = MemoryCap(day=DAY)
    assert fault.inject(lab_ctx).category is Category.RESOURCE_EXHAUSTION
    assert "ulimit -v 600000 && cd {DBT_DIR}" in (lab_ctx.workspace / DAG_FILE).read_text()
    assert git(lab_ctx.workspace, "log", "-1", "--format=%an") == "Platform Ops"
    fault.revert(lab_ctx)
    assert "ulimit" not in (lab_ctx.workspace / DAG_FILE).read_text()


def test_missing_pool_commits_pool_and_reverts(lab_ctx: LabContext) -> None:
    reset_workspace(lab_ctx.workspace)
    fault = MissingPool(day=DAY)
    truth = fault.inject(lab_ctx)
    assert truth.category is Category.ORCHESTRATION_MISCONFIG
    assert 'pool="dbt_heavy"' in (lab_ctx.workspace / DAG_FILE).read_text()
    fault.revert(lab_ctx)
    assert "pool=" not in (lab_ctx.workspace / DAG_FILE).read_text()


def test_dag_markers_identify_dag_changes() -> None:
    assert MemoryCap(day=DAY).dag_marker() == "ulimit -v 600000"
    assert MissingPool(day=DAY).dag_marker() == "dbt_heavy"


def test_dagrun_timeout_alert_lists_skipped_tasks() -> None:
    from lab.scenarios.runner import build_alert

    alert = build_alert(
        {"run_id": "manual__2024-01-06", "state": "failed"},
        [
            {"task_id": "ingest_landing", "state": "success"},
            {"task_id": "dbt_build", "state": "skipped"},
        ],
    )
    assert alert["failed_tasks"] == []
    assert alert["skipped_tasks"] == ["dbt_build"]
