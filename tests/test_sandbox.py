"""Undoing a commit, on recorded incidents. Docker is replaced; the commands it runs are real."""

import json
import shutil
import subprocess
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from agent.schemas import Finding
from evals.replay.world import World, open_world
from lab.faults.base import Category
from sandbox import runner
from sandbox.fix import Fix, culprit, failed_tasks, propose
from sandbox.runner import HOME, Job, Pipeline, SandboxError

DATASET = Path("evals/datasets/lab_c")


def finding(location: str, category: Category = Category.CODE_REGRESSION) -> Finding:
    return Finding(abstain=False, category=category, location=location, confidence=0.9, summary="s")


def dbt(command: list[str], _: float) -> str:
    """Does what the container would for a DAG whose code loads: dbt build on the mounted copy."""
    home = next(c for c in command if c.endswith(f":{HOME}:rw")).split("=", 1)[1].split(":")[0]
    done = subprocess.run(  # noqa: S603 - the pipeline's own dbt
        [str(shutil.which("dbt")), "build", "--profiles-dir", "."],
        cwd=f"{home}/workspace/dbt",
        env={"PATH": "/usr/bin:/bin", "HOME": home, "LAB_C_WAREHOUSE": f"{home}/warehouse.duckdb"},
        capture_output=True,
        text=True,
    )
    step = {"name": "run dbt_build", "ok": done.returncode == 0, "output": done.stdout[-800:]}
    return "airflow says hello\n" + json.dumps({"steps": [step]})


@pytest.fixture
def world() -> Iterator[World]:
    with open_world(DATASET / "lab_c__code_regression_trip_id_hash__2024-01-11") as opened:
        yield opened


def try_fix(world: World, found: Finding, tmp_path: Path, execute: Any = dbt) -> Fix:
    assert world.workspace and world.warehouse
    (tmp_path / "landing").mkdir(exist_ok=True)
    pipeline = Pipeline(world.workspace, world.warehouse, tmp_path / "landing")
    job = Job("lab_c_daily", ["dbt_build"], "2024-01-11", "manual__2024-01-11")
    return propose(found, pipeline, job, tmp_path / "runs", execute)


def test_undoing_the_commit_is_proven(world: World, tmp_path: Path) -> None:
    truth = json.loads((world.incident / "ground_truth.json").read_text())
    fix = try_fix(world, finding(truth["location"]), tmp_path)
    assert fix.status == "verified" and fix.commit == truth["details"]["commit"]
    assert fix.patch and "dbt/models/staging/stg_green_trips.sql" in fix.patch
    assert fix.before and "run dbt_build failed" in fix.before and fix.after == "run dbt_build: ok"
    assert list((tmp_path / "runs").iterdir()) == []
    assert world.workspace and runner.git(world.workspace, "status", "--short").stdout == ""


def test_blaming_the_wrong_commit_is_not_a_fix(world: World, tmp_path: Path) -> None:
    assert world.workspace
    (world.workspace / "dbt" / "note.md").write_text("harmless\n")
    author = ("-c", "user.name=t", "-c", "user.email=t@t")
    runner.git(world.workspace, "add", "-A")
    runner.git(world.workspace, *author, "commit", "-q", "-m", "docs: a note")
    sha = runner.git(world.workspace, "rev-parse", "HEAD").stdout.strip()
    fix = try_fix(world, finding(f"dbt/note.md@{sha[:10]}"), tmp_path)
    assert fix.status == "not_fixed" and fix.after and "failed" in fix.after


def test_commits_that_cannot_be_undone(world: World, tmp_path: Path) -> None:
    assert world.workspace
    first = runner.git(world.workspace, "rev-list", "--max-parents=0", "HEAD").stdout.strip()

    def never(*_: Any) -> str:
        raise AssertionError("nothing to check")

    assert try_fix(world, finding(f"a.sql@{first[:10]}"), tmp_path, never).status == "conflict"
    assert "not one of" in try_fix(world, finding("a.sql@deadbeef"), tmp_path, never).reason
    assert try_fix(world, finding("raw.green_trips"), tmp_path, never).status == "no_code_fix"


def test_tasks_that_work_anyway_prove_nothing(world: World, tmp_path: Path) -> None:
    truth = json.loads((world.incident / "ground_truth.json").read_text())
    ok = '{"steps": [{"name": "run dbt_build", "ok": true, "output": ""}]}'
    fix = try_fix(world, finding(truth["location"]), tmp_path, lambda *_: ok)
    assert fix.status == "not_reproduced"


def test_only_causes_in_the_code_have_a_commit() -> None:
    assert (
        culprit(finding("dags/a.py@7a2c5d9c61", Category.ORCHESTRATION_MISCONFIG)) == "7a2c5d9c61"
    )
    assert culprit(finding("raw.green_trips@7a2c5d9c61", Category.DATA_QUALITY_DRIFT)) is None
    assert culprit(Finding(abstain=True, confidence=0, summary="s")) is None
    assert failed_tasks(["a"], ["b"]) == ["a"] and failed_tasks([], ["b"]) == ["b"]


def test_the_container_is_locked_down(world: World, tmp_path: Path) -> None:
    seen: list[list[str]] = []

    def execute(command: list[str], _: float) -> str:
        seen.append(command)
        return "no result"

    truth = json.loads((world.incident / "ground_truth.json").read_text())
    with pytest.raises(SandboxError, match="gave no result"):
        try_fix(world, finding(truth["location"]), tmp_path, execute)
    command = seen[0]
    for flag in ("--network=none", "--read-only", "--cap-drop=ALL", "--memory=900m"):
        assert flag in command
    writable = [c for c in command if c.startswith("--volume=") and not c.endswith(":ro")]
    assert len(writable) == 1 and str(tmp_path) in writable[0]
    assert not any("PASSWORD" in c or "TOKEN" in c or "docker.sock" in c for c in command)
    assert list((tmp_path / "runs").iterdir()) == []


def test_docker_that_fails_or_hangs(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    fake = tmp_path / "docker"
    monkeypatch.setenv("PATH", f"{tmp_path}:/usr/bin:/bin")
    fake.write_text(
        f'#!/bin/sh\n[ "$1" = rm ] && touch {tmp_path}/removed && exit 0\nexec sleep 5\n'
    )
    fake.chmod(0o755)
    with pytest.raises(SandboxError, match="longer than"):
        runner.docker(["x"], 0.3)
    assert (tmp_path / "removed").exists()
    fake.write_text("#!/bin/sh\necho no such image >&2\nexit 125\n")
    with pytest.raises(SandboxError, match="no such image"):
        runner.docker(["x"], 5)
